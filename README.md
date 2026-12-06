# pgqueue

[![CI](https://github.com/MaciejZiel/pgqueue/actions/workflows/ci.yml/badge.svg)](https://github.com/MaciejZiel/pgqueue/actions/workflows/ci.yml)
[![Licence: MIT](https://img.shields.io/badge/licence-MIT-green)](LICENSE)

If an application commits an order and then publishes "send the confirmation e-mail" to Redis,
a crash between the two leaves an order without an e-mail, or an e-mail for an order that was
rolled back. pgqueue keeps the job queue in the PostgreSQL database the order already lives in,
so the job is inserted in the same transaction and exists exactly when the order does.

It is a small asyncio library built around `SELECT … FOR UPDATE SKIP LOCKED`: typed tasks,
retries with backoff, a dead-letter state, delayed and cron jobs, leases with crash recovery,
LISTEN/NOTIFY wake-ups, an admin dashboard and Prometheus metrics. I wrote it to find out what
it takes to make a Postgres queue hold up when workers crash, stall or lose the database. Each
of those cases has a test against a real PostgreSQL.

```python
from pydantic import BaseModel
from pgqueue import PgQueue, PermanentError

app = PgQueue("postgresql://localhost/shop")


class Charge(BaseModel):
    invoice_id: int
    amount_cents: int


@app.task(queue="billing", max_attempts=5, priority=10)
async def charge(payload: Charge) -> dict[str, str]:
    if payload.amount_cents <= 0:
        raise PermanentError("nothing to charge")  # -> failed, no retries
    return {"charge_id": await provider.charge(payload.invoice_id)}


@app.periodic("0 3 * * *")  # every day at 03:00 UTC
@app.task()
async def nightly_report() -> None: ...


async with app:
    async with app.pool.acquire() as conn, conn.transaction():
        await conn.execute("UPDATE invoices SET status = 'charging' WHERE id = $1", 42)
        await charge.enqueue(Charge(invoice_id=42, amount_cents=1999), connection=conn)
        # the job exists if and only if this transaction commits
```

```console
$ pgqueue migrate
$ pgqueue worker shop.jobs:app --queues billing,default --concurrency 32
$ pgqueue admin --port 8080          # dashboard, JSON API and /metrics
```

Handlers declare a pydantic model; payloads are validated on enqueue and again when a worker
runs them. mypy rejects a call that passes the wrong model or forgets the payload, and a plain
dict is validated at runtime. `enqueue_many` inserts a list of jobs in one statement and takes
`connection=` too.

![The admin dashboard with the demo workload: waiting jobs per queue, three workers with a strip and a draining lease bar for each running job, a tape of finished jobs with latency percentiles, and the problems table](docs/dashboard.png)

## Try it

```console
$ docker compose up
```

This starts Postgres and `python -m demo`: the dashboard on <http://localhost:8080>, three
worker processes and a generator that enqueues e-mails, image resizes, payments, webhooks and
report exports. Some of them fail on purpose, and every couple of minutes a worker is killed
with `SIGKILL` so that lease recovery shows up on the page. `docker compose down -v` removes
everything.

To use it in a project (pgqueue is not on PyPI; the name there belongs to another project):

```console
$ pip install "pgqueue[admin] @ git+https://github.com/MaciejZiel/pgqueue"
$ export PGQUEUE_DSN=postgresql://user:pass@localhost/app
$ pgqueue migrate
$ pgqueue worker app.jobs:app -q webhooks,default -c 50 --metrics-port 9100
$ pgqueue prune --older-than-days 14      # e.g. from a nightly cron
```

## Guarantees

Delivery is at-least-once. Every attempt normally runs exactly once, but after a crash a
handler can run again after its side effects already happened, so handlers should be
idempotent; `JobContext.job_id` works as an idempotency key for external systems. Tested
against a real Postgres:

1. **No two workers hold the same job at the same time.** Claims lock rows with
   `FOR UPDATE SKIP LOCKED` and flip them to `running` in the same statement.
   [`tests/test_stress.py`](tests/test_stress.py) runs seeded random scenarios and four real
   worker processes, logs every handler execution into a table without constraints and checks
   that each job ran once per attempt number.
2. **A stale worker cannot overwrite a newer result.** Completions only match the current
   lease holder and attempt number; a late result is dropped and logged.
3. **Crashed workers do not lose jobs.** Leases default to 30 s and are extended three times
   per period over a connection the handlers do not share. If a worker is killed, stalls or is
   cut off from the database, its leases expire and any other worker's reaper puts the jobs
   back, with the attempt counted. One test SIGKILLs worker processes mid-job; another cuts a
   worker's connections and checks that all of its jobs still succeed.
4. **Periodic jobs fire once per tick**, however many workers run the scheduler and without
   leader election.
5. **Enqueue is atomic with your data** when you pass your connection, and idempotency keys
   make retried producers safe.

[docs/design.md](docs/design.md) has the architecture, the claim query, what each failure
turns into and the reasoning behind the design.

## Benchmarks

`make bench` drains a 20,000-job backlog with a no-op handler and 32 job slots per worker
process, next to Celery on Valkey with the same payload. Six runs per cell on one laptop
(i5-13500H, Postgres 17 with default settings, everything on the same machine). Median, with
the slowest and fastest run in brackets:

| Worker processes | pgqueue, jobs/s | Celery (threads, early ack), jobs/s |
|---:|---:|---:|
| 1 | 1,323 (1,182-1,347) | 441 (400-445) |
| 2 | 2,788 (2,431-2,907) | 840 (725-1,000) |
| 4 | 5,267 (3,870-5,577) | 2,950 (1,279-3,003) |
| 8 | 10,103 (6,927-10,424) | 6,650 (2,292-6,693) |

This is not a like-for-like race: pgqueue commits every claim and completion, while this
Celery setup acknowledges on receipt and Valkey runs without persistence. Celery was faster
on single-job enqueue (0.8 ms against 4.4 ms) and on pickup latency.
[docs/benchmarks.md](docs/benchmarks.md) has the method, every table and the caveats;
the raw numbers are in [`bench/results.json`](bench/results.json).

## Limitations

- Throughput is bounded by Postgres writes: two transactions per job. On the laptop above that
  was about 1,300 jobs/s per worker process and 10,000 with eight. Not a fit for event
  streaming.
- Single-job enqueue waits for a commit (4.4 ms median); bulk producers should use
  `enqueue_many`.
- At-least-once, not exactly-once. A handler that blocks the event loop longer than its lease
  is treated as dead and runs again elsewhere.
- A timeout cannot stop a sync handler: its thread keeps the slot until it returns.
- Cron is UTC-only and supports the standard five fields.
- Finished jobs stay in the table until `pgqueue prune` removes them, and idempotency keys are
  only unique among rows that still exist.
- The dashboard counts jobs with `GROUP BY`. Fine for millions of rows, slow for hundreds of
  millions. Its auth is optional HTTP basic auth.
- No workflows (chains, groups, dependencies) and no per-queue rate limits.
- A worker uses its concurrency + 3 pooled connections, one for the heartbeat and one for
  LISTEN. Four workers at `-c 32` need about 150, more than the default `max_connections`.
  Transaction-mode PgBouncer does not work for the LISTEN connection.
- If Postgres is down, so is the queue.

## Other Postgres queues

This is a project for learning and testing failure semantics. For production, use a
maintained library; these are the ones closest to it:

| Project | Language | How it differs |
|---|---|---|
| [Procrastinate](https://procrastinate.readthedocs.io/) | Python | The closest match: a Python task queue on PostgreSQL with sync and async APIs, LISTEN/NOTIFY with polling as the fallback, retries, periodic tasks, task locks and a Django integration. Uses psycopg. |
| [pgmq](https://github.com/pgmq/pgmq) | SQL (extension or plain SQL), clients in many languages | A message queue in the style of SQS: messages become invisible for a timeout when read and come back unless deleted or archived. No worker, retry policy or scheduler; the consumer is yours to write. |
| [River](https://github.com/riverqueue/river) | Go | Transactional job queue with unique jobs, periodic jobs, automatic retries and a separate web UI. |
| [Oban](https://oban.hexdocs.pm/) | Elixir | Job framework on PostgreSQL (also MySQL and SQLite) that inserts jobs inside Ecto transactions, with unique jobs, cron and pruning; paid Pro extensions add workflows and batches. |

Celery, RQ and Dramatiq are the usual Python choices when a separate broker is fine.

## Development

```console
$ docker compose up -d postgres         # Postgres 17 on localhost:55432
$ uv sync --all-extras
$ uv run pytest                          # against the real database
$ uv run ruff check . && uv run ruff format --check . && uv run mypy
```

pgqueue needs Python 3.12 or newer. The tests create their own databases (`pgqueue_test*`), so
the role needs `CREATEDB`; `PGQUEUE_TEST_DSN` points them elsewhere and
`PGQUEUE_STRESS_SEEDS=1,2,…` runs more stress scenarios. CI runs lint, strict mypy and the
suite on Postgres 16, 17 and 18, runs it again with the lowest dependency versions
`pyproject.toml` allows, and builds the demo image.

Layout: `src/pgqueue` (library, CLI, admin), `tests`, `demo` (the demo workload, workers and
dashboard), `bench` (benchmarks), `docs`. Changes are listed in [CHANGELOG.md](CHANGELOG.md).

## Licence

[MIT](LICENSE) © 2026 Maciej Zieliński ([maciejzielinski.dev](https://maciejzielinski.dev)).
Third-party components and their licences are listed in
[`3rdparty_licenses.md`](3rdparty_licenses.md).
