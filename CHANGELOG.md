# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Security

- `create_app(..., public=True)` (or `PGQUEUE_ADMIN_PUBLIC=1`) for instances shown to the public:
  `/metrics` and the API docs (`/docs`, `/redoc`, `/openapi.json`) are not served. The live demo
  uses it.
- The demo's nginx config now answers 404 for those paths and sends a Content-Security-Policy,
  `X-Content-Type-Options`, `X-Frame-Options`, `Referrer-Policy` and `Permissions-Policy`
  (`deploy/termux/nginx-headers.conf`).
- The dashboard no longer writes `style` attributes (bar widths are set through the DOM), so a
  policy without `'unsafe-inline'` works.
- The read-only dashboard shows only the last line of job errors with absolute paths removed, and
  workers under a stable short label instead of host name and pid (API, live snapshot, metrics).
  `WorkerOut.hostname` and `pid` are `None` there.
- `read_only_dsn` / `PGQUEUE_READONLY_DSN`: the public dashboard can use a SELECT-only database role.
  `deploy/termux/setup-db.sh` creates it, limits connections and revokes `CONNECT` from `PUBLIC`.

### Added

- `make bench`: a reproducible benchmark with a 1/2/4/8 worker sweep, enqueue and pickup latency
  percentiles, payload sizes, repeated runs and a Celery + Valkey comparison; results, charts
  and caveats in `docs/benchmarks.md`. It replaces the earlier single-run numbers.
- Dashboard favicon set (SVG, ICO, 32 px PNG, Apple touch icon) and `theme-color` tags; the admin app
  answers `/favicon.ico`.
- Dashboard rebuilt: live updates over server-sent events (polling fallback), throughput
  per second, pickup and run latency percentiles, queue depth history, workers with
  heartbeats and leases, running jobs with lease countdowns, a live job feed and a
  "How it works" explainer. Mobile friendly.
- Admin `read_only` mode (`create_app(read_only=True)` or `PGQUEUE_ADMIN_READ_ONLY=1`):
  endpoints that change state are not mounted and the dashboard hides the buttons.
- `GET /api/live` and `GET /api/stream`: one shared snapshot per second, independent of
  the number of viewers; `WorkerOut.lease_seconds`.
- `demo/`: public live demo with a synthetic workload (bursts, failures, retries, cron,
  simulated worker crashes), bounded retention and a worker supervisor; Termux
  self-hosting scripts in `deploy/termux/`.
- CI runs the test suite on PostgreSQL 16, 17 and 18.

### Fixed

- Job ids outside the bigint range (`/api/jobs/{id}`, `before_id`) now answer 422 instead of 500.
- The Termux boot script rotates its log (`logcap.sh`) instead of appending forever.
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
- Dashboard: calmer palette with readable status labels in light and dark mode, no gradients or
  blur, keyboard support for the problem tabs, and the job details open in a modal dialog that
  keeps focus. The "How it works" section is shown only by the demo
  (`create_app(..., explainer=True)`). When the connection drops, the figures are dimmed and
  the status line says when they were last updated; if the first connection fails, the tables
  say why instead of "Loading…". Problems sit right under the queues, and narrow screens hide
  the sparklines and show a shade where a table scrolls.
- The Termux self-hosting notes moved from the README to `docs/self-hosting-termux.md`.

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
