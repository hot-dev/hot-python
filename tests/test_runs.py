from __future__ import annotations

import asyncio
import json

import httpx
import pytest

from hot import AsyncHotClient, HotApiError, HotClient, HotRunError


def run_response(status: str, result=None) -> httpx.Response:
    run = {
        "run_id": "r1",
        "env_id": "env1",
        "stream_id": "s1",
        "build_id": "b1",
        "run_type": "event",
        "status": status,
        "start_time": "2026-01-01T00:00:00Z",
        "stop_time": None if status == "running" else "2026-01-01T00:00:01Z",
        "origin_run_id": None,
        "event_id": "e1",
        "result": result,
        "project_id": "p1",
        "project_name": "fixture",
        "retry_attempt": 0,
    }
    event = {"type": "run:update", "run": run}
    return httpx.Response(
        200,
        content=f"data: {json.dumps(event)}\n\n",
        headers={"content-type": "text/event-stream"},
    )


def test_run_wait_reconnects_and_returns_succeeded_snapshot():
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return run_response("running" if calls == 1 else "succeeded", {"answer": 42})

    with HotClient(
        token="token",
        base_url="https://api.example.test",
        client=httpx.Client(transport=httpx.MockTransport(handler)),
    ) as hot:
        run = hot.runs.wait("r1")

    assert run["result"] == {"answer": 42}
    assert calls == 2


def test_run_wait_raises_structured_failure():
    with HotClient(
        token="token",
        base_url="https://api.example.test",
        client=httpx.Client(
            transport=httpx.MockTransport(lambda request: run_response("failed", {"error": "boom"}))
        ),
    ) as hot:
        with pytest.raises(HotRunError, match="boom") as error:
            hot.runs.wait("r1")
    assert error.value.run["status"] == "failed"


def test_async_run_wait_returns_succeeded_snapshot():
    async def run():
        async with AsyncHotClient(
            token="token",
            base_url="https://api.example.test",
            client=httpx.AsyncClient(
                transport=httpx.MockTransport(lambda request: run_response("succeeded", "done"))
            ),
        ) as hot:
            return await hot.runs.wait("r1")

    assert asyncio.run(run())["result"] == "done"


def _cancel_handler(seen):
    def handler(request: httpx.Request) -> httpx.Response:
        seen.append((request.method, request.url.path, json.loads(request.content)))
        if request.url.path.endswith("/ended/cancel"):
            error = {"code": "run_not_active", "message": "The run has already ended: succeeded"}
            return httpx.Response(409, json={"error": error})
        return httpx.Response(202, json={"data": {"run_id": "r1", "status": "running"}, "meta": {}})

    return handler


CANCEL_REQUESTS = [
    ("POST", "/v1/runs/r1/cancel", {}),
    ("POST", "/v1/runs/r1/cancel", {"reason": "Started by mistake"}),
    ("POST", "/v1/runs/ended/cancel", {}),
]


def test_cancel_returns_the_run_and_raises_when_it_has_ended():
    seen: list[tuple[str, str, object]] = []
    transport = httpx.MockTransport(_cancel_handler(seen))
    with HotClient(token="token", client=httpx.Client(transport=transport)) as hot:
        assert hot.runs.cancel("r1") == {"run_id": "r1", "status": "running"}
        hot.runs.cancel("r1", reason="Started by mistake")
        with pytest.raises(HotApiError) as raised:
            hot.runs.cancel("ended")
    assert (raised.value.status_code, raised.value.code) == (409, "run_not_active")
    assert seen == CANCEL_REQUESTS


def test_async_cancel_returns_the_run_and_raises_when_it_has_ended():
    seen: list[tuple[str, str, object]] = []

    async def scenario() -> None:
        transport = httpx.MockTransport(_cancel_handler(seen))
        client = httpx.AsyncClient(transport=transport)
        async with AsyncHotClient(token="token", client=client) as hot:
            assert await hot.runs.cancel("r1") == {"run_id": "r1", "status": "running"}
            await hot.runs.cancel("r1", reason="Started by mistake")
            with pytest.raises(HotApiError) as raised:
                await hot.runs.cancel("ended")
        assert (raised.value.status_code, raised.value.code) == (409, "run_not_active")

    asyncio.run(scenario())
    assert seen == CANCEL_REQUESTS
