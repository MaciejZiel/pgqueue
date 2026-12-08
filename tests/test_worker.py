from __future__ import annotations

import asyncio
import contextlib
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import asyncpg
import pytest
from pydantic import BaseModel

from pgqueue import JobContext, JobStatus, PermanentError, PgQueue, Retry, RetryPolicy
from pgqueue import worker as worker_module
from pgqueue.worker import POOL_HEADROOM, Worker

from .helpers import all_in, count, running, wait_until

FAST_RETRY = RetryPolicy(base=0, jitter=0)


class Item(BaseModel):
    n: int


def make_worker(app: PgQueue, **kwargs: object) -> Worker:
    options: dict[str, object] = {"poll_interval": 0.05, "concurrency": 4}
    options.update(kwargs)
    return Worker(app, **options)  # type: ignore[arg-type]


async def test_processes_async_and_sync_handlers(app: PgQueue) -> None:
    @app.task()
    async def double(payload: Item) -> int:
        return payload.n * 2

    @app.task()
    def triple(payload: Item) -> dict[str, int]:
        return {"value": payload.n * 3}

    a = await double.enqueue(Item(n=2))
    b = await triple.enqueue(Item(n=2))

    async with running(make_worker(app)):
        await wait_until(all_in(app, "succeeded", 2))

    job_a, job_b = await app.get_job(a), await app.get_job(b)
    assert job_a is not None
    assert job_b is not None
    assert job_a.result == 4
    assert job_b.result == {"value": 6}
    assert job_a.attempts == 1


async def test_handler_receives_job_context(app: PgQueue) -> None:
    seen: list[tuple[int, int, str]] = []

    @app.task()
    async def inspect(payload: Item, ctx: JobContext) -> None:
        seen.append((ctx.job_id, ctx.attempt, ctx.worker_id))

    job_id = await inspect.enqueue(Item(n=1))
    worker = make_worker(app, worker_id="w-ctx")
    async with running(worker):
        await wait_until(all_in(app, "succeeded", 1))

    assert seen == [(job_id, 1, "w-ctx")]


async def test_failing_job_is_retried_until_dead(app: PgQueue) -> None:
    calls = 0

    @app.task(max_attempts=3, retry=FAST_RETRY)
    async def broken(payload: Item) -> None:
        nonlocal calls
        calls += 1
        raise RuntimeError(f"boom {calls}")

    job_id = await broken.enqueue(Item(n=1))
    async with running(make_worker(app)):
        await wait_until(all_in(app, "dead", 1))

    job = await app.get_job(job_id)
    assert job is not None
    assert calls == 3
    assert job.attempts == 3
    assert job.last_error is not None
    assert "RuntimeError: boom 3" in job.last_error
    assert "Traceback" in job.last_error


async def test_job_that_recovers_succeeds(app: PgQueue) -> None:
    attempts: list[int] = []

    @app.task(max_attempts=5, retry=FAST_RETRY)
    async def flaky(payload: Item, ctx: JobContext) -> str:
        attempts.append(ctx.attempt)
        if ctx.attempt < 3:
            raise ConnectionError("downstream unavailable")
        return "ok"

    job_id = await flaky.enqueue(Item(n=1))
    async with running(make_worker(app)):
        await wait_until(all_in(app, "succeeded", 1))

    job = await app.get_job(job_id)
    assert job is not None
    assert attempts == [1, 2, 3]
    assert job.result == "ok"
    assert job.last_error is not None  # the last failure is kept for debugging


async def test_permanent_error_fails_without_retrying(app: PgQueue) -> None:
    @app.task(max_attempts=5)
    async def charge(payload: Item) -> None:
        raise PermanentError("card declined")

    job_id = await charge.enqueue(Item(n=1))
    async with running(make_worker(app)):
        await wait_until(all_in(app, "failed", 1))

    job = await app.get_job(job_id)
    assert job is not None
    assert job.attempts == 1
    assert job.last_error is not None
    assert "card declined" in job.last_error


async def test_explicit_retry_uses_its_own_delay(app: PgQueue) -> None:
    @app.task(retry=RetryPolicy(base=3600, jitter=0))
    async def rate_limited(payload: Item, ctx: JobContext) -> None:
        if ctx.attempt == 1:
            raise Retry("429", delay=0)

    await rate_limited.enqueue(Item(n=1))
    async with running(make_worker(app)):
        await wait_until(all_in(app, "succeeded", 1))


async def test_payload_that_no_longer_validates_fails_permanently(app: PgQueue) -> None:
    await app.enqueue("schema-drift", {"n": "not a number"})

    @app.task(name="schema-drift")
    async def drift(payload: Item) -> None: ...

    async with running(make_worker(app)):
        await wait_until(all_in(app, "failed", 1))


async def test_validation_error_inside_a_handler_is_retried(app: PgQueue) -> None:
    # A handler that validates an upstream response with pydantic can hit a
    # transient bad answer; only the job's own payload is a permanent problem.
    @app.task(max_attempts=3)
    async def parse_upstream(payload: Item) -> None:
        Item.model_validate({"n": "upstream sent garbage"})

    job_id = await parse_upstream.enqueue(Item(n=1))
    async with running(make_worker(app)):
        await wait_until(all_in(app, "retrying", 1))

    job = await app.get_job(job_id)
    assert job is not None
    assert job.attempts == 1


async def test_unknown_task_is_retried_for_another_worker(app: PgQueue) -> None:
    job_id = await app.enqueue("not-deployed-here", {}, max_attempts=2)
    async with running(make_worker(app)):
        await wait_until(all_in(app, "retrying", 1))

    job = await app.get_job(job_id)
    assert job is not None
    assert job.last_error is not None
    assert "UnknownTaskError" in job.last_error


async def test_timeout_counts_as_a_failed_attempt(app: PgQueue) -> None:
    @app.task(timeout=0.05, max_attempts=1)
    async def slow(payload: Item) -> None:
        await asyncio.sleep(5)

    job_id = await slow.enqueue(Item(n=1))
    async with running(make_worker(app)):
        await wait_until(all_in(app, "dead", 1))

    job = await app.get_job(job_id)
    assert job is not None
    assert job.last_error is not None
    assert "TimeoutError" in job.last_error


async def test_concurrency_limit_is_respected(app: PgQueue) -> None:
    active = 0
    peak = 0

    @app.task()
    async def sleepy(payload: Item) -> None:
        nonlocal active, peak
        active += 1
        peak = max(peak, active)
        await asyncio.sleep(0.1)
        active -= 1

    await sleepy.enqueue_many([Item(n=i) for i in range(20)])
    started = time.monotonic()
    async with running(make_worker(app, concurrency=5)):
        await wait_until(all_in(app, "succeeded", 20))
    elapsed = time.monotonic() - started

    assert peak == 5
    assert elapsed < 1.8  # 20 jobs x 100 ms / 5 slots = ~0.4 s; sequentially 2 s


async def test_sync_handlers_run_off_the_event_loop(app: PgQueue) -> None:
    threads: set[str] = set()
    lock = threading.Lock()
    active = 0
    peak = 0

    @app.task()
    def blocking(payload: Item) -> None:
        nonlocal active, peak
        with lock:
            threads.add(threading.current_thread().name)
            active += 1
            peak = max(peak, active)
        time.sleep(0.3)
        with lock:
            active -= 1

    await blocking.enqueue_many([Item(n=i) for i in range(4)])
    async with running(make_worker(app, concurrency=4)):
        await wait_until(all_in(app, "succeeded", 4))

    assert peak == 4  # four blocking calls overlapped
    assert all(name.startswith("pgqueue-sync") for name in threads)


async def test_stop_drains_in_flight_jobs(app: PgQueue) -> None:
    finished = 0

    @app.task()
    async def slow(payload: Item) -> None:
        nonlocal finished
        await asyncio.sleep(0.3)
        finished += 1

    await slow.enqueue_many([Item(n=i) for i in range(3)])
    await slow.enqueue_many([Item(n=i) for i in range(3)], delay=3600)
    worker = make_worker(app, concurrency=3, shutdown_timeout=10)
    task = asyncio.create_task(worker.run())
    await wait_until(all_in(app, "running", 3))

    worker.stop()
    await asyncio.wait_for(task, 5)

    assert finished == 3
    assert await count(app, "succeeded") == 3
    assert await count(app, "queued") == 3  # never claimed after stop()


async def test_shutdown_timeout_releases_unfinished_jobs(app: PgQueue) -> None:
    @app.task()
    async def stuck(payload: Item) -> None:
        await asyncio.sleep(60)

    job_id = await stuck.enqueue(Item(n=1))
    worker = make_worker(app, shutdown_timeout=0.2)
    task = asyncio.create_task(worker.run())
    await wait_until(all_in(app, "running", 1))

    worker.stop()
    await asyncio.wait_for(task, 5)

    job = await app.get_job(job_id)
    assert job is not None
    assert job.status is JobStatus.QUEUED
    assert job.attempts == 0  # an interrupted attempt is not charged
    assert job.last_error is not None
    assert "shut down" in job.last_error


async def test_shutdown_timeout_waits_for_a_sync_handler_instead_of_releasing_it(
    app: PgQueue,
) -> None:
    # A thread cannot be cancelled. Releasing its job would let another worker
    # start the same attempt while this thread is still running it.
    gate = threading.Event()
    runs = 0

    @app.task()
    def blocking(payload: Item) -> None:
        nonlocal runs
        runs += 1
        gate.wait(10)

    job_id = await blocking.enqueue(Item(n=1))
    worker = make_worker(app, shutdown_timeout=0.2, lease_seconds=0.6)
    task = asyncio.create_task(worker.run())
    try:
        await wait_until(all_in(app, "running", 1))
        worker.stop()
        await asyncio.sleep(1.0)  # past the shutdown timeout and the first lease

        assert not task.done()
        job = await app.get_job(job_id)
        assert job is not None
        assert job.status is JobStatus.RUNNING
        assert job.locked_by == worker.id
    finally:
        gate.set()
    await asyncio.wait_for(task, 5)

    job = await app.get_job(job_id)
    assert job is not None
    assert job.status is JobStatus.SUCCEEDED
    assert job.attempts == 1
    assert runs == 1


async def test_forced_stop_leaves_a_running_sync_handler_to_its_lease(app: PgQueue) -> None:
    gate = threading.Event()

    @app.task()
    def blocking(payload: Item) -> None:
        gate.wait(10)

    job_id = await blocking.enqueue(Item(n=1))
    worker = make_worker(app, shutdown_timeout=60)
    task = asyncio.create_task(worker.run())
    try:
        await wait_until(all_in(app, "running", 1))
        worker.stop()
        await asyncio.sleep(0.2)
        worker.shutdown_timeout = 0  # what a second SIGTERM does
        await asyncio.wait_for(task, 5)

        # Not handed back as an uncharged attempt: the thread may still finish
        # its side effects. The reaper takes over once the lease runs out.
        job = await app.get_job(job_id)
        assert job is not None
        assert job.status is JobStatus.RUNNING
        assert job.attempts == 1
    finally:
        gate.set()


async def test_sync_handler_keeps_its_job_until_the_timed_out_thread_returns(
    app: PgQueue,
) -> None:
    gate = threading.Event()

    @app.task(timeout=0.1, max_attempts=2, retry=FAST_RETRY)
    def blocking(payload: Item) -> None:
        gate.wait(10)

    job_id = await blocking.enqueue(Item(n=1))
    async with running(make_worker(app)) as worker:
        try:
            await wait_until(all_in(app, "running", 1))
            await asyncio.sleep(0.5)  # well past the timeout

            # With the job retried now, attempt 2 would start next to the
            # thread that is still running attempt 1.
            job = await app.get_job(job_id)
            assert job is not None
            assert job.status is JobStatus.RUNNING
            assert job.attempts == 1
            assert worker.in_flight == 1
        finally:
            gate.set()
        # Attempt 1 is recorded as timed out; attempt 2 finds the gate open.
        await wait_until(all_in(app, "succeeded", 1))

    job = await app.get_job(job_id)
    assert job is not None
    assert job.attempts == 2
    assert job.last_error is not None
    assert "TimeoutError" in job.last_error


async def test_timed_out_sync_handler_stops_holding_its_lease(app: PgQueue) -> None:
    # A thread that never returns must not keep its job "running" forever: once the
    # task's timeout has passed, the lease is no longer extended and the reaper
    # recovers the job like one of a stalled worker.
    gate = threading.Event()

    @app.task(timeout=0.1, max_attempts=1)
    def hangs(payload: Item) -> None:
        gate.wait(10)

    await hangs.enqueue(Item(n=1))
    try:
        async with running(make_worker(app, lease_seconds=0.6, reap_interval=0.1)) as worker:
            await wait_until(all_in(app, "dead", 1), within=5)
            assert worker.in_flight == 1  # the thread still holds its slot
            gate.set()
    finally:
        gate.set()


async def test_a_reclaimed_job_does_not_lose_track_of_its_new_thread(app: PgQueue) -> None:
    # After a lost lease the same worker can claim the job again while the old
    # thread still runs. When the old thread returns, the new attempt must still
    # count as a running thread, so a forced stop abandons it instead of
    # releasing it next to that thread.
    gates = [threading.Event(), threading.Event()]
    calls = iter(gates)

    @app.task()
    def blocking(payload: Item) -> None:
        next(calls).wait(10)

    job_id = await blocking.enqueue(Item(n=1))
    job = await app.get_job(job_id)
    assert job is not None
    worker = make_worker(app)
    outcomes: list[str] = []
    worker.on_job_done.append(lambda _job, outcome, _seconds: outcomes.append(outcome))
    worker._executor = ThreadPoolExecutor(max_workers=2)
    try:
        first = asyncio.create_task(worker._execute(job))
        await asyncio.sleep(0.1)
        second = asyncio.create_task(worker._execute(job))
        await asyncio.sleep(0.1)
        gates[0].set()
        await asyncio.wait_for(first, 5)

        second.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await second
        assert outcomes[-1] == "abandoned"
    finally:
        for gate in gates:
            gate.set()
        worker._executor.shutdown(wait=True)


async def test_a_failed_start_closes_the_heartbeat_connection(
    app: PgQueue, monkeypatch: pytest.MonkeyPatch
) -> None:
    pools: list[asyncpg.Pool] = []

    async def create_and_remember(*args: Any, **kwargs: Any) -> asyncpg.Pool:
        pool = await asyncpg.create_pool(*args, **kwargs)
        pools.append(pool)
        return pool

    async def refuse(*args: Any, **kwargs: Any) -> None:
        raise OSError("database went away")

    monkeypatch.setattr(worker_module, "create_pool", create_and_remember)
    monkeypatch.setattr(app.store, "register_worker", refuse)
    with pytest.raises(OSError, match="database went away"):
        await make_worker(app).run()
    assert pools
    assert all(pool.is_closing() for pool in pools)


async def test_worker_warns_when_an_open_pool_is_smaller_than_its_concurrency(
    clean_db: str, caplog: pytest.LogCaptureFixture
) -> None:
    # connect() does nothing once the pool exists, so a worker started after
    # "async with app:" cannot resize it. It should at least say so. The default
    # pool of 10 is one short of what concurrency 8 plus the headroom needs.
    async with PgQueue(clean_db) as app, running(make_worker(app, concurrency=8)):
        await asyncio.sleep(0.1)
    assert "max_size=10" in caplog.text
    assert "concurrency=8" in caplog.text


async def test_shutdown_stops_waiting_for_a_thread_that_times_out_meanwhile(
    app: PgQueue,
) -> None:
    # The thread passes its task timeout while shutdown waits for it. From then on
    # its lease is not extended and the reaper may hand the job to another worker,
    # so there is nothing left to wait for.
    gate = threading.Event()

    @app.task(timeout=0.5, max_attempts=3)
    def hangs(payload: Item) -> None:
        gate.wait(10)

    await hangs.enqueue(Item(n=1))
    worker = make_worker(app, shutdown_timeout=0.2, lease_seconds=0.6, reap_interval=0.1)
    task = asyncio.create_task(worker.run())
    try:
        await wait_until(all_in(app, "running", 1))
        worker.stop()
        await asyncio.wait_for(task, 3)
    finally:
        gate.set()


async def test_shutdown_does_not_cancel_a_job_while_its_result_is_saved(
    app: PgQueue, monkeypatch: pytest.MonkeyPatch
) -> None:
    # The handler has already returned; cancelling the write of its result would
    # leave the job to the reaper, which would run it a second time.
    saving = asyncio.Event()
    complete = app.store.complete

    async def slow_complete(*args: Any, **kwargs: Any) -> bool:
        saving.set()
        await asyncio.sleep(0.5)
        return await complete(*args, **kwargs)

    monkeypatch.setattr(app.store, "complete", slow_complete)

    @app.task()
    def quick(payload: Item) -> None:
        return None

    job_id = await quick.enqueue(Item(n=1))
    worker = make_worker(app, shutdown_timeout=0.1)
    task = asyncio.create_task(worker.run())
    await asyncio.wait_for(saving.wait(), 5)
    worker.stop()
    await asyncio.wait_for(task, 5)

    job = await app.get_job(job_id)
    assert job is not None
    assert job.status is JobStatus.SUCCEEDED


def test_worker_validates_arguments() -> None:
    app = PgQueue("postgresql://localhost/unused")
    with pytest.raises(ValueError, match="concurrency"):
        Worker(app, concurrency=0)
    with pytest.raises(ValueError, match="queue"):
        Worker(app, queues=[])


async def test_forced_stop_does_not_wait_for_the_shutdown_timeout(app: PgQueue) -> None:
    @app.task()
    async def stuck(payload: Item) -> None:
        await asyncio.sleep(60)

    await stuck.enqueue(Item(n=1))
    worker = make_worker(app, shutdown_timeout=60)
    task = asyncio.create_task(worker.run())
    await wait_until(all_in(app, "running", 1))

    worker.stop()
    await asyncio.sleep(0.2)
    worker.shutdown_timeout = 0  # what a second SIGTERM does
    started = time.monotonic()
    await asyncio.wait_for(task, 5)

    assert time.monotonic() - started < 5  # instead of the 60 s shutdown timeout
    assert await count(app, "queued") == 1


async def test_heartbeat_does_not_warn_about_jobs_that_finished_meanwhile(
    app: PgQueue, caplog: pytest.LogCaptureFixture
) -> None:
    @app.task()
    async def slow(payload: Item) -> None:
        await asyncio.sleep(10)

    await slow.enqueue(Item(n=1))
    worker = make_worker(app)
    worker._heartbeat_store = app.store  # what run() sets up, minus the extra pool
    [job] = await app.store.claim(["default"], limit=1, worker_id=worker.id, lease_seconds=30)
    task = asyncio.create_task(asyncio.sleep(10))
    worker._running[task] = job
    original = app.store.heartbeat

    async def finishing(*args: object, **kwargs: object) -> set[int]:
        worker._running.clear()  # the job completes while the heartbeat is in flight
        return await original(*args, **kwargs)  # type: ignore[arg-type]

    app.store.heartbeat = finishing  # type: ignore[method-assign]
    await app.store.register_worker(worker.id, queues=["default"], concurrency=4, lease_seconds=30)
    await app.store.fail(job, worker.id, status=JobStatus.RETRYING, error="x")  # lease is gone

    with caplog.at_level("WARNING", logger="pgqueue.worker"):
        await worker._heartbeat()
    task.cancel()

    assert "lost the lease" not in caplog.text


async def test_heartbeat_still_warns_when_a_running_job_lost_its_lease(
    app: PgQueue, caplog: pytest.LogCaptureFixture
) -> None:
    @app.task()
    async def slow(payload: Item) -> None:
        await asyncio.sleep(10)

    await slow.enqueue(Item(n=1))
    worker = make_worker(app)
    worker._heartbeat_store = app.store  # what run() sets up, minus the extra pool
    [job] = await app.store.claim(["default"], limit=1, worker_id=worker.id, lease_seconds=30)
    task = asyncio.create_task(asyncio.sleep(10))
    worker._running[task] = job
    await app.store.register_worker(worker.id, queues=["default"], concurrency=4, lease_seconds=30)
    await app.store.fail(job, worker.id, status=JobStatus.RETRYING, error="x")  # reaped elsewhere

    with caplog.at_level("WARNING", logger="pgqueue.worker"):
        await worker._heartbeat()
    task.cancel()

    assert f"lost the lease on job {job.id}" in caplog.text


async def test_worker_sizes_the_pool_for_its_concurrency(clean_db: str) -> None:
    sized_by_worker = PgQueue(clean_db)
    worker = make_worker(sized_by_worker, concurrency=32)
    async with running(worker):
        await wait_until(lambda: _connected(sized_by_worker))
        assert sized_by_worker.pool.get_max_size() == 32 + POOL_HEADROOM
    await sized_by_worker.close()

    explicit = PgQueue(clean_db, pool_max_size=4)
    async with running(make_worker(explicit, concurrency=32)):
        await wait_until(lambda: _connected(explicit))
        assert explicit.pool.get_max_size() == 4
    await explicit.close()


async def _connected(app: PgQueue) -> bool:
    return app._pool is not None
