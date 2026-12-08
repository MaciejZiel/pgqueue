from __future__ import annotations

import hashlib
from collections.abc import AsyncIterator

import pytest
import pytest_asyncio
from fastapi import FastAPI
from pydantic import BaseModel

from pgqueue import JobStatus, PgQueue, __version__
from pgqueue.admin import create_app

from .asgi import Client

ACTION = {"X-PgQueue-Action": "1"}


class Item(BaseModel):
    n: int


@pytest_asyncio.fixture
async def admin(app: PgQueue) -> AsyncIterator[FastAPI]:
    admin_app = create_app(app.dsn)
    yield admin_app
    await admin_app.state.engine.dispose()


@pytest_asyncio.fixture
async def client(admin: FastAPI) -> Client:
    return Client(admin)


async def _finish(app: PgQueue, status: JobStatus, *, queue: str = "default") -> int:
    """Create a job and drive it to ``status`` through the real store API."""
    job_id = await app.enqueue("demo.task", {"n": 1}, queue=queue, max_attempts=1)
    if status is JobStatus.QUEUED:
        return job_id
    [job] = await app.store.claim([queue], limit=1, worker_id="w", lease_seconds=30)
    if status is JobStatus.SUCCEEDED:
        await app.store.complete(job, "w", {"ok": True})
    elif status in (JobStatus.FAILED, JobStatus.DEAD, JobStatus.RETRYING):
        await app.store.fail(job, "w", status=status, error="Traceback...\nValueError: x")
    return job_id


async def test_overview_counts_jobs_per_queue_and_status(app: PgQueue, client: Client) -> None:
    await _finish(app, JobStatus.SUCCEEDED, queue="emails")
    await _finish(app, JobStatus.SUCCEEDED, queue="emails")
    await _finish(app, JobStatus.DEAD, queue="emails")
    await _finish(app, JobStatus.QUEUED, queue="reports")
    await app.store.register_worker("w1", queues=["emails"], concurrency=4, lease_seconds=30)

    response = await client.get("/api/overview", {"minutes": 5})

    assert response.status == 200
    data = response.json()
    queues = {q["queue"]: q for q in data["queues"]}
    assert queues["emails"]["counts"]["succeeded"] == 2
    assert queues["emails"]["counts"]["dead"] == 1
    assert queues["reports"]["counts"]["queued"] == 1
    assert queues["reports"]["lag_seconds"] >= 0
    assert data["totals"]["succeeded"] == 2
    assert len(data["throughput"]) == 5
    assert data["throughput"][-1] == {
        "minute": data["throughput"][-1]["minute"],
        "succeeded": 2,
        "failed": 1,
    }
    [worker] = data["workers"]
    assert (worker["id"], worker["alive"], worker["concurrency"]) == ("w1", True, 4)


async def test_list_jobs_filters_and_paginates(app: PgQueue, client: Client) -> None:
    ids = [await _finish(app, JobStatus.DEAD) for _ in range(5)]
    await _finish(app, JobStatus.SUCCEEDED)

    first = (await client.get("/api/jobs", {"status": "dead,failed", "limit": 3})).json()
    assert [j["id"] for j in first["jobs"]] == ids[::-1][:3]
    second = (
        await client.get(
            "/api/jobs", {"status": "dead", "limit": 3, "before_id": first["next_before_id"]}
        )
    ).json()
    assert [j["id"] for j in second["jobs"]] == ids[::-1][3:]
    assert second["next_before_id"] is None

    assert (await client.get("/api/jobs", {"status": "bogus"})).status == 422


async def test_get_job(app: PgQueue, client: Client) -> None:
    job_id = await _finish(app, JobStatus.FAILED)

    response = await client.get(f"/api/jobs/{job_id}")
    assert response.status == 200
    assert response.json()["last_error"].endswith("ValueError: x")
    assert (await client.get("/api/jobs/999999")).status == 404


async def test_requeue_dead_job_resets_attempts(app: PgQueue, client: Client) -> None:
    job_id = await _finish(app, JobStatus.DEAD)

    response = await client.post(f"/api/jobs/{job_id}/requeue", headers=ACTION)

    assert response.status == 200
    assert response.json()["status"] == "queued"
    job = await app.get_job(job_id)
    assert job is not None
    assert (job.status, job.attempts, job.finished_at) == (JobStatus.QUEUED, 0, None)
    assert job.last_error is not None  # history is kept


async def test_requeue_rejects_jobs_in_other_states(app: PgQueue, client: Client) -> None:
    done = await _finish(app, JobStatus.SUCCEEDED)

    assert (await client.post(f"/api/jobs/{done}/requeue", headers=ACTION)).status == 409
    assert (await client.post("/api/jobs/424242/requeue", headers=ACTION)).status == 404


async def test_state_changes_require_the_action_header(app: PgQueue, client: Client) -> None:
    job_id = await _finish(app, JobStatus.DEAD)
    assert (await client.post(f"/api/jobs/{job_id}/requeue")).status == 403


async def test_bulk_requeue_of_a_queue(app: PgQueue, client: Client) -> None:
    for _ in range(3):
        await _finish(app, JobStatus.DEAD, queue="emails")
    await _finish(app, JobStatus.DEAD, queue="other")

    response = await client.post("/api/queues/emails/requeue", {"status": "dead"}, headers=ACTION)
    assert response.json() == {"requeued": 3}
    assert (
        await client.post("/api/queues/emails/requeue", {"status": "succeeded"}, headers=ACTION)
    ).status == 409


async def test_basic_auth(app: PgQueue) -> None:
    admin_app = create_app(app.dsn, username="admin", password="s3cret")
    try:
        anonymous = Client(admin_app)
        assert (await anonymous.get("/api/overview")).status == 401
        assert (await anonymous.get("/healthz")).status == 200
        wrong = anonymous.with_basic_auth("admin", "nope")
        assert (await wrong.get("/api/overview")).status == 401
        right = anonymous.with_basic_auth("admin", "s3cret")
        assert (await right.get("/api/overview")).status == 200
    finally:
        await admin_app.state.engine.dispose()


async def test_dashboard_page_and_assets_are_served(client: Client) -> None:
    page = await client.get("/")
    assert page.status == 200
    assert page.headers["content-type"].startswith("text/html")
    assert "pgqueue" in page.text
    assert "static/dashboard.js" in page.text

    # Until the first snapshot arrives the page knows nothing about jobs or workers, so it must not
    # claim there are none: if the API is down, "No worker has checked in" would be a lie.
    assert "No worker has checked in" not in page.text
    assert "No jobs yet" not in page.text
    assert "Loading…" in page.text

    # One h1, controls that are not a navigation landmark, the board (queues, workers, how jobs
    # finished) first with the problems right under it, and the latency definitions visible
    # rather than hidden in tooltips.
    assert page.text.count("<h1") == 1
    assert "<nav" not in page.text
    assert page.text.index('id="h-queues"') < page.text.index('id="h-workers"')
    assert page.text.index('id="h-workers"') < page.text.index('id="h-finished"')
    assert page.text.index('id="h-finished"') < page.text.index('id="h-problems"')
    assert "due to claimed" in page.text
    assert "in the handler" in page.text

    # The fonts come from the admin itself: no request leaves for a font service.
    assert "fonts.googleapis" not in page.text
    for name in (
        "saira-latin",
        "atkinson-hyperlegible-next-latin",
        "atkinson-hyperlegible-mono-latin",
    ):
        font = await client.get(f"/static/fonts/{name}.woff2")
        assert font.status == 200, name
        assert font.body[:4] == b"wOF2"

    script = await client.get("/static/dashboard.js")
    assert script.status == 200
    assert "X-PgQueue-Action" in script.text  # the dashboard sends the CSRF header
    # Live updates must never move the page: focus is restored without scrolling, and
    # nothing scrolls an element into view on its own.
    assert "preventScroll: true" in script.text
    assert "scrollIntoView" not in script.text


async def test_stylesheet_and_script_urls_change_with_their_content(client: Client) -> None:
    # A browser that cached the last dashboard must fetch the new files after an upgrade, even
    # when the package version did not change: the query string is a hash of the content.
    page = await client.get("/")
    for name in ("dashboard.css", "dashboard.js"):
        served = await client.get(f"/static/{name}")
        digest = hashlib.sha256(served.body).hexdigest()[:12]
        assert f"static/{name}?v={digest}" in page.text, name
    assert f"?v={__version__}" not in page.text


async def test_icons_are_served_with_image_types(client: Client) -> None:
    page = await client.get("/")
    for name in ("favicon.ico", "favicon.svg", "favicon-32x32.png", "apple-touch-icon.png"):
        assert f"static/{name}" in page.text
    for path, ctype in (
        ("/favicon.ico", "image/x-icon"),
        ("/static/favicon.svg", "image/svg+xml"),
        ("/static/favicon-32x32.png", "image/png"),
        ("/static/apple-touch-icon.png", "image/png"),
    ):
        icon = await client.get(path)
        assert icon.status == 200, path
        assert icon.headers["content-type"].split(";")[0] == ctype
        assert icon.body
    assert (await client.get("/favicon.ico")).headers["cache-control"] == "public, max-age=86400"


@pytest.mark.parametrize("value", ["99999999999999999999", "0", "-1", str(2**63)])
async def test_ids_outside_the_bigint_range_are_rejected_not_a_server_error(
    client: Client, value: str
) -> None:
    assert (await client.get("/api/jobs", {"before_id": value})).status == 422
    assert (await client.get(f"/api/jobs/{value}")).status == 422
    assert (
        await client.request("POST", f"/api/jobs/{value}/requeue", headers=ACTION)
    ).status == 422


async def test_the_largest_valid_id_is_simply_not_found(client: Client) -> None:
    assert (await client.get(f"/api/jobs/{2**63 - 1}")).status == 404
    page = await client.get("/api/jobs", {"before_id": 2**63 - 1})
    assert page.status == 200
    assert page.json()["jobs"] == []
