# Design notes

How pgqueue is put together, what each failure turns into, and why it is built this way.
The README has the short version.

## Architecture

```mermaid
flowchart LR
    subgraph producers["Producers"]
        web["web app<br/>enqueue() in its own transaction"]
        cron["periodic scheduler<br/>(inside every worker)"]
    end

    subgraph pg["PostgreSQL"]
        jobs[("pgqueue_jobs<br/>partial index on ready jobs")]
        trig{{"NOTIFY trigger"}}
        sched[("pgqueue_periodic")]
        reg[("pgqueue_workers")]
    end

    subgraph worker["Worker process (asyncio, N slots)"]
        loop["claim loop<br/>SKIP LOCKED batch claim"]
        run["handlers<br/>async on loop, sync on thread pool"]
        hb["heartbeat<br/>extends leases"]
        reaper["reaper<br/>recovers expired leases"]
        listen["LISTEN connection"]
    end

    admin["admin: FastAPI<br/>dashboard · JSON API · /metrics"]
    prom["Prometheus"]

    web -- INSERT --> jobs
    cron -- "lock tick, INSERT, advance" --> sched
    cron --> jobs
    jobs --> trig -- "pg_notify(queue)" --> listen
    listen -- wake --> loop
    loop -- "UPDATE … SKIP LOCKED RETURNING" --> jobs
    loop --> run
    run -- "fenced complete / fail" --> jobs
    hb -- "locked_until = now() + lease" --> jobs
    hb --> reg
    reaper -- "expired → retrying / dead" --> jobs
    admin -- "SQLAlchemy Core" --> jobs
    admin --> reg
    admin --> sched
    prom -- scrape --> admin
    prom -- scrape --> worker
```

The lease of a running job lives in its row (`locked_by`, `locked_until`, `attempts`), not in
the worker. `pgqueue_workers` only feeds the dashboard. A job's life:

```mermaid
stateDiagram-v2
    [*] --> queued: enqueue (optionally delayed)
    queued --> running: claimed (lease starts, attempts + 1)
    running --> succeeded: handler returned
    running --> retrying: exception, attempts left (backoff)
    running --> retrying: lease expired (worker crashed), reaper
    running --> failed: PermanentError / invalid payload
    running --> dead: exception, no attempts left
    running --> queued: graceful shutdown timeout (attempt not charged)
    retrying --> running: backoff elapsed, claimed again
    failed --> queued: requeue (dashboard / API)
    dead --> queued: requeue (dashboard / API)
    succeeded --> [*]: pruned after retention period
```

| Module | Responsibility |
|---|---|
| [`schema.py`](../src/pgqueue/schema.py), [`migrations/`](../src/pgqueue/migrations/versions) | Tables (SQLAlchemy Core) and the Alembic migrations, including the NOTIFY triggers |
| [`store.py`](../src/pgqueue/store.py) | Every hot-path SQL statement, with the reasoning next to it |
| [`app.py`](../src/pgqueue/app.py) | `PgQueue`, the `@task` decorator, typed `enqueue` |
| [`worker.py`](../src/pgqueue/worker.py) | Claim loop, concurrency, heartbeats, reaper, shutdown |
| [`notify.py`](../src/pgqueue/notify.py) | LISTEN connection that reconnects with backoff |
| [`periodic.py`](../src/pgqueue/periodic.py), [`cron.py`](../src/pgqueue/cron.py) | Cron parser and the once-per-tick scheduler |
| [`outcomes.py`](../src/pgqueue/outcomes.py), [`backoff.py`](../src/pgqueue/backoff.py) | What a failure turns into |
| [`admin/`](../src/pgqueue/admin) | FastAPI admin, dashboard, `/metrics` |

## Claiming

One statement claims a batch. For each requested queue a `LATERAL` subquery walks the partial
ready index in claim order and locks rows with `SKIP LOCKED`; the best candidates across
queues are then flipped to `running` with a lease:

```sql
WITH candidates AS (
    SELECT c.id, c.priority, c.run_at
    FROM unnest($1::text[]) AS q(name)
    CROSS JOIN LATERAL (
        SELECT id, priority, run_at
        FROM pgqueue_jobs
        WHERE queue = q.name
          AND status IN ('queued', 'retrying')
          AND run_at <= now()
        ORDER BY priority DESC, run_at, id
        LIMIT $2
        FOR UPDATE SKIP LOCKED
    ) AS c
),
next AS (
    SELECT id FROM candidates ORDER BY priority DESC, run_at, id LIMIT $2
)
UPDATE pgqueue_jobs AS j
SET status = 'running',
    attempts = j.attempts + 1,
    locked_by = $3,
    locked_until = now() + make_interval(secs => $4),
    heartbeat_at = now(),
    started_at = now()
FROM next
WHERE j.id = next.id
RETURNING j.*
```

The first version filtered with `queue = ANY($1)`. That cannot use the index for ordering, so
every claim sorted the whole backlog: 22 ms per claim with 50k queued jobs. The per-queue walk
takes about 0.1 ms and doubled the benchmark throughput.

## What happens when…

| Event | Outcome |
|---|---|
| handler raises | `retrying` with backoff, or `dead` after `max_attempts`; traceback kept in `last_error` |
| handler raises `PermanentError`, or the stored payload no longer validates | `failed` immediately |
| a pydantic `ValidationError` from the handler's own code (say, parsing an API response) | retried like any other exception |
| async handler exceeds `timeout` | cancelled, counted as a failed attempt (`TimeoutError`) |
| sync handler exceeds `timeout` | a thread cannot be cancelled, so the `TimeoutError` is recorded when the thread returns. The lease is no longer extended: if the thread hangs past it, the reaper retries the job elsewhere and the late outcome is discarded, but the slot stays taken until the process restarts |
| task not registered in this worker (rolling deploy) | retried, so a newer worker can take it |
| SIGTERM | stop claiming, finish in-flight jobs (up to `--shutdown-timeout`), then release unfinished async jobs as `queued` without charging the attempt. Sync handlers keep their lease until their thread returns |
| second SIGTERM | stop now; a running sync handler is left to its lease, so the reaper retries it and the attempt counts |
| SIGKILL / OOM / power loss | leases expire, the reaper re-queues the jobs (attempt charged) |
| worker loses its database connection | same as a crash for its in-flight jobs; the worker keeps retrying the claim and recovers |
| LISTEN connection drops | polling continues; the listener reconnects with backoff and triggers a claim |
| Postgres restarts | workers log errors and resume when it is back; committed jobs are durable |

## Decisions and trade-offs

**Postgres as the broker.** Transactional enqueue, one system to back up and monitor, and SQL
as the debugging tool (`SELECT * FROM pgqueue_jobs WHERE status = 'dead'`). The price: every
job is a few row writes and WAL, so the ceiling is thousands, not hundreds of thousands, of
jobs per second, and the queue shares I/O with the application.

**asyncio workers.** Typical background jobs wait on HTTP, SMTP or the database. One event loop
keeps hundreds of those in flight for the cost of one connection pool, and the heartbeat and
reaper run on the same loop without locks. Sync handlers run on a thread pool sized to the
worker's concurrency, so they cannot block the loop that keeps their leases alive. The worker
opens the app's pool with concurrency + 3 connections unless `PgQueue(pool_max_size=...)`
says otherwise, and warns if the pool is smaller. The heartbeat has a connection of its own,
so handlers that hold every pooled connection cannot starve it. CPU-bound work scales by
running more worker processes; they coordinate only through the database.

**Leases and fencing instead of an open transaction.** Some Postgres queues keep the row
locked for the whole job. That pins a connection per running job, holds back vacuum and hides
"is this job running?" from the dashboard. pgqueue commits the claim, keeps ownership in
columns and makes `complete`, `fail` and `release` match
`id AND status = 'running' AND locked_by = me AND attempts = my_attempt`. A worker that comes
back after its lease expired matches zero rows, and its result is dropped and logged. Crash
recovery is an ordinary `UPDATE` by the reaper.

**Attempts are charged on claim.** If a worker dies mid-job nobody knows whether the side
effect happened, so the attempt counts, and a poison job that crashes its worker ends up
`dead` instead of crash-looping the fleet. The exception is a graceful shutdown that cancels
an async handler: the worker knows the job did not finish and hands it back uncharged.

**LISTEN/NOTIFY as a hint.** Notifications are not durable and are not sent for jobs that
become due later, so workers still poll. Inserts notify through a statement-level trigger (one
notification per queue per bulk insert); updates use a row-level trigger with a `WHEN` clause
that Postgres evaluates without entering PL/pgSQL, so claims, completions and heartbeats do
not notify.

**No leader for cron.** Every worker ticks the scheduler. The schedule row is locked with
`SKIP LOCKED`, the job is inserted with the idempotency key `periodic:<name>:<tick>` and
`next_run_at` advances in the same transaction, so a tick fires once however many workers
run. Missed ticks after downtime are not replayed; there is one catch-up run.

**Hand-written SQL on the hot path, SQLAlchemy Core elsewhere.** The statements whose exact
shape is the correctness argument (`SKIP LOCKED`, fencing, reaping) live in `store.py` as SQL
on asyncpg. The table definitions, and so the Alembic migrations, and the admin's
filter-heavy queries use SQLAlchemy Core. A test fails if the migrations and the schema module
drift apart.

## The dashboard

`pgqueue admin` serves one page, a JSON API and `/metrics`. The page gets a snapshot once a
second over server-sent events (`/api/stream`) and falls back to polling `/api/live`. The
admin computes one snapshot per second however many tabs are open, and nothing while none
are.

Counting jobs per status is a `GROUP BY` over the table, and finished jobs are almost all of
it. The live view counts them in full once a minute and in between adds the jobs that
finished since, which the `(status, finished_at)` index finds. On a table of a million
finished jobs a snapshot then takes a median of 23 ms instead of 123 ms
([`bench/snapshot.py`](../bench/snapshot.py), result in
[`bench/snapshot-results.json`](../bench/snapshot-results.json)).

The finished-jobs tape and each queue's waiting history (`backlog` in the snapshot) are
computed from the jobs' own timestamps, so they are complete as soon as the page opens. A
queue's waiting history counts the jobs that were due and not yet claimed at each second; a
retried job counts only for its latest wait.

The page moves the server's clock on between snapshots, so a lease bar drains in real time and
fills again when the next snapshot shows a heartbeat. A worker that has missed two heartbeats
is drawn as silent before the server marks it lost (one lease period without a heartbeat): its
leases are visibly running out, and the reaper on another worker takes the jobs back.

`create_app(dsn, read_only=True)` (or `PGQUEUE_ADMIN_READ_ONLY=1`) leaves out the requeue
endpoints and hides the buttons. With a `dsn` whose role can only `SELECT`, nobody can change
jobs from it. It still shows payloads and full error text, so give access to it as you would to
the logs. Authentication is optional HTTP basic
auth (`PGQUEUE_ADMIN_USERNAME`, `PGQUEUE_ADMIN_PASSWORD`); state-changing requests also need
an `X-PgQueue-Action` header, which a cross-site form cannot send.
