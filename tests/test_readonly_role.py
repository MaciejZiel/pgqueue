from __future__ import annotations

from collections.abc import AsyncIterator
from urllib.parse import urlsplit, urlunsplit

import asyncpg
import pytest
import pytest_asyncio

from pgqueue import PgQueue
from pgqueue.admin import create_app

from .asgi import Client

ROLE = "pgqueue_test_ro"


def _as_role(dsn: str, user: str, password: str, database: str | None = None) -> str:
    parts = urlsplit(dsn)
    host = f"{parts.hostname}:{parts.port}" if parts.port else str(parts.hostname)
    path = f"/{database}" if database else parts.path
    return urlunsplit(parts._replace(netloc=f"{user}:{password}@{host}", path=path))


@pytest_asyncio.fixture
async def readonly_dsn(app: PgQueue) -> AsyncIterator[str]:
    """A login role that can only SELECT from the test database."""
    database = urlsplit(app.dsn).path.lstrip("/")
    conn = await asyncpg.connect(app.dsn)
    try:
        await conn.execute(f"DROP ROLE IF EXISTS {ROLE}")
        await conn.execute(f"CREATE ROLE {ROLE} LOGIN PASSWORD 'ro'")
        await conn.execute(f'GRANT CONNECT ON DATABASE "{database}" TO {ROLE}')
        await conn.execute(f"GRANT USAGE ON SCHEMA public TO {ROLE}")
        await conn.execute(f"GRANT SELECT ON ALL TABLES IN SCHEMA public TO {ROLE}")
        yield _as_role(app.dsn, ROLE, "ro")
    finally:
        await conn.execute(f"DROP OWNED BY {ROLE}")
        await conn.execute(f"DROP ROLE IF EXISTS {ROLE}")
        await conn.close()


async def test_a_read_only_app_works_with_a_role_that_can_only_select(
    app: PgQueue, readonly_dsn: str
) -> None:
    await app.enqueue("demo.task", {"n": 1})
    admin = create_app(readonly_dsn, read_only=True)
    try:
        client = Client(admin)
        assert (await client.get("/api/live")).status == 200
        assert (await client.get("/api/jobs")).json()["jobs"][0]["task"] == "demo.task"
        assert (await client.get("/metrics")).status == 200
    finally:
        await admin.state.feed.close()
        await admin.state.engine.dispose()

    conn = await asyncpg.connect(readonly_dsn)
    try:
        with pytest.raises(asyncpg.InsufficientPrivilegeError):
            await conn.execute("UPDATE pgqueue_jobs SET status = 'failed'")
    finally:
        await conn.close()
