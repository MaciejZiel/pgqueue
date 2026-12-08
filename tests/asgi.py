"""A minimal in-process ASGI client for the admin tests.

Besides plain requests it can read the first event of a server-sent event
stream and hang up, which a client that buffers the whole response cannot.
"""

from __future__ import annotations

import asyncio
import base64
import json
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import urlencode

from starlette.types import ASGIApp, Message


@dataclass
class Response:
    status: int
    headers: dict[str, str]
    body: bytes = b""

    @property
    def text(self) -> str:
        return self.body.decode()

    def json(self) -> Any:
        return json.loads(self.body)


@dataclass
class Client:
    app: ASGIApp
    headers: dict[str, str] = field(default_factory=dict)

    def with_basic_auth(self, username: str, password: str) -> Client:
        token = base64.b64encode(f"{username}:{password}".encode()).decode()
        return Client(self.app, {**self.headers, "authorization": f"Basic {token}"})

    async def get(self, path: str, params: Mapping[str, object] | None = None) -> Response:
        return await self.request("GET", path, params=params)

    async def post(
        self,
        path: str,
        params: Mapping[str, object] | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> Response:
        return await self.request("POST", path, params=params, headers=headers)

    async def request(
        self,
        method: str,
        path: str,
        *,
        params: Mapping[str, object] | None = None,
        headers: Mapping[str, str] | None = None,
        body: bytes = b"",
    ) -> Response:
        all_headers = {"host": "testserver", **self.headers, **(headers or {})}
        scope = {
            "type": "http",
            "asgi": {"version": "3.0"},
            "http_version": "1.1",
            "method": method,
            "scheme": "http",
            "path": path,
            "raw_path": path.encode(),
            "root_path": "",
            "query_string": urlencode(params or {}).encode(),
            "headers": [(k.lower().encode(), v.encode()) for k, v in all_headers.items()],
            "client": ("127.0.0.1", 50000),
            "server": ("testserver", 80),
        }
        sent = False
        response = Response(status=0, headers={})
        finished = asyncio.Event()

        async def receive() -> Message:
            nonlocal sent
            if not sent:
                sent = True
                return {"type": "http.request", "body": body, "more_body": False}
            # Like a real client, stay connected until the response is complete: older Starlette
            # watches for a disconnect while it streams a file and stops sending when it sees one.
            await finished.wait()
            return {"type": "http.disconnect"}

        async def send(message: Message) -> None:
            if message["type"] == "http.response.start":
                response.status = message["status"]
                response.headers = {k.decode(): v.decode() for k, v in message["headers"]}
            elif message["type"] == "http.response.body":
                response.body += message.get("body", b"")

        try:
            await self.app(scope, receive, send)
        finally:
            finished.set()
        return response


async def first_event(app: ASGIApp, path: str, within: float = 5.0) -> Response:
    """GET an event stream, keep the first complete event and hang up."""
    response = Response(status=0, headers={})
    done = asyncio.Event()
    scope = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": "GET",
        "scheme": "http",
        "path": path,
        "raw_path": path.encode(),
        "root_path": "",
        "query_string": b"",
        "headers": [(b"host", b"testserver")],
        "client": ("127.0.0.1", 50000),
        "server": ("testserver", 80),
    }
    requested = False

    async def receive() -> Message:
        nonlocal requested
        if not requested:
            requested = True
            return {"type": "http.request", "body": b"", "more_body": False}
        await done.wait()
        return {"type": "http.disconnect"}

    async def send(message: Message) -> None:
        if message["type"] == "http.response.start":
            response.status = message["status"]
            response.headers = {k.decode(): v.decode() for k, v in message["headers"]}
        elif message["type"] == "http.response.body":
            response.body += message.get("body", b"")
            if b"\n\n" in response.body or not message.get("more_body", False):
                done.set()

    async def serve() -> None:
        await app(scope, receive, send)

    task = asyncio.create_task(serve())
    try:
        await asyncio.wait_for(done.wait(), within)
    finally:
        done.set()
        await asyncio.wait_for(task, within)
    return response
