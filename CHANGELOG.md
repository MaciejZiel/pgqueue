# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- `make bench`: a reproducible benchmark with a 1/2/4/8 worker sweep, enqueue and pickup latency
  percentiles, payload sizes, repeated runs and a Celery + Valkey comparison; results, charts
  and caveats in `docs/benchmarks.md`. It replaces the earlier single-run numbers.
- `bench/snapshot.py` times the dashboard's live snapshot on a table of a million finished jobs.
- `Task.enqueue_many(..., connection=conn)` joins the caller's transaction, like `enqueue`.
- `Task.enqueue` has overloads per payload model: mypy rejects a missing payload, a payload for
  a task without one, and an instance of the wrong model.
- Dashboard rebuilt as a strip board: live updates over server-sent events (polling fallback),
  a status sentence first, then one board where jobs move from their queue (waiting jobs drawn
  as marks, oldest wait) to a worker's bay (each running job a strip whose lease bar drains and
  refills on heartbeats; a finished job stays a moment saying how it ended) to how they
  finished (jobs per second with a two-minute line, retrying, dead or failed), with pickup and
  run latency percentiles at the lanes they measure. A worker that stops sending heartbeats
  goes dark, its leases run down, and the jobs the reaper takes back are marked as recovered
  on the worker that picks them up. The page updates in place at most every 1.5 s and keeps
  every region's size, so nothing jumps; a hovered bay holds still. A live job feed and the
  schedules follow. Fonts
  (Saira, Atkinson Hyperlegible Next and Mono, SIL OFL) are served by the admin itself. When updates stop, the page says so and why, and the
  last figures lose their colours. Works on phones and respects `prefers-reduced-motion`.
  Favicon set and `theme-color` tags; the admin answers `/favicon.ico`.
- Admin `read_only` mode (`create_app(read_only=True)` or `PGQUEUE_ADMIN_READ_ONLY=1`):
  endpoints that change state are not mounted and the dashboard hides the buttons.
- `GET /api/live` and `GET /api/stream`: one shared snapshot per second, independent of
  the number of viewers; `WorkerOut.lease_seconds`.
- `demo/`: a synthetic workload (bursts, failures, retries, cron, simulated worker crashes)
  with bounded retention and a worker supervisor, run with `python -m demo`.
- CI runs the test suite on PostgreSQL 16, 17 and 18.
- `docs/design.md`: architecture, the claim query, failure semantics and design decisions.

### Fixed

- `enqueue(..., max_attempts=0)` used the task's default without a word, and a negative value
  failed on a database constraint. Both raise `ValueError` now.
- `/api/live` answers 503 with the cause when the database cannot be reached, instead of 500.
- Job ids outside the bigint range (`/api/jobs/{id}`, `before_id`) now answer 422 instead of 500.
- Workers no longer log "lost the lease" for a job that finished while its heartbeat was
  in flight.
- The live dashboard no longer counts every finished job each second, and one stalled
  viewer can no longer hold up the stream for the others.
- Demo retention never deletes a finished job that is being requeued.
- A pydantic `ValidationError` raised inside a handler (for example while parsing an API
  response) is retried like any other error. Only a stored payload that no longer matches its
  model fails at once, as `PayloadError`.
- A sync handler that is still running when the shutdown timeout or its task timeout passes keeps
  its job. Before, the job was released or retried while the thread kept going, so a second
  worker could run it at the same time. Shutdown now waits for such threads; a forced stop leaves
  the job to its lease. After a task timeout the lease is no longer extended, so a thread that
  hangs does not keep its job `running` forever.
- A worker that fails during startup closes its heartbeat connection.
- Shutdown no longer cancels a job whose handler has returned while its result is being saved;
  before, the reaper ran such a job a second time.
- A second SIGTERM ends `pgqueue worker` even while a sync handler is still running (the
  interpreter used to wait for the thread).
- The heartbeat has its own database connection and extends leases before updating the worker
  registry, so handlers holding every pooled connection can no longer make leases expire.
- The worker sizes its connection pool for its concurrency (`concurrency + 3`) and warns when the
  pool is smaller than that (an explicit `pool_max_size`, or a pool opened earlier).

### Changed

- The library's dependencies are ranges (`asyncpg>=0.30`, `pydantic>=2.10,<3`, …) instead of
  narrow pins; `uv.lock` keeps the exact versions, and CI also runs the suite with the lowest
  allowed versions. The `admin` extra needs FastAPI 0.135 or newer.
- `/api/stream` uses FastAPI's `EventSourceResponse` instead of a hand-written event stream.
- The dashboard sets no `style` attributes, so a Content-Security-Policy without
  `'unsafe-inline'` works.
- `docker compose up` runs `python -m demo`; the duplicate tasks and producer in `examples/` are
  gone.
- The partition chaos test cuts the heartbeat connection as well as the app's pool.

## [0.1.0] - 2026-10-13

First release.

### Added

- Jobs table and Alembic migrations that ship in the package (own version table).
- Task registry with typed pydantic payloads, validated on enqueue and on execution.
- Claiming with `FOR UPDATE SKIP LOCKED` through a partial ready index per queue, with
  fenced completions so a stale worker cannot overwrite a newer attempt.
- Retries with capped exponential backoff and jitter, `Retry` and `PermanentError`,
  and a dead-letter state.
- Delayed and scheduled jobs, and cron-like periodic jobs.
- Worker with concurrent execution, graceful shutdown, registration in the database,
  heartbeat leases and recovery of jobs from crashed workers.
- LISTEN/NOTIFY wake-ups with polling as the fallback.
- Enqueueing inside the caller's own transaction.
- `pgqueue` command line: `migrate`, `worker` and `admin`.
- Admin API (overview, job inspection, requeueing), a server-rendered dashboard,
  Prometheus metrics from the admin and from workers, and retention of finished jobs.
- Stress tests proving no job attempt is executed twice, a benchmark script and a Docker
  Compose demo (dashboard, two workers and a producer).
