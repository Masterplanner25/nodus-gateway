"""The idempotency key: retries after a failure run again (#9), and concurrent
requests with one key run the handler once (#10)."""
import asyncio
import json

import pytest

from nodus_gateway import GatewayServer


def _resp(**fields):
    """The reply as sent: a ResponseEnvelope's JSON, plus any _cached flag."""
    reply = {"_type": "response", "id": None, "ok": None, "result": None, "error": None,
             "error_code": None, "trace_id": None, "duration_ms": None}
    reply.update(fields)
    return reply


def _req(method, key, rid):
    return json.dumps({
        "_type": "request", "id": rid, "method": method, "params": {},
        "idempotency_key": key, "protocol_version": "1.0",
    })


# ── #9: failures are not cached ───────────────────────────────────────────────

@pytest.mark.asyncio
async def test_a_retry_after_an_unknown_method_reaches_a_handler_registered_since():
    server = GatewayServer()
    first = await server._handle_message(_req("echo", "k1", "r1"))
    assert first == _resp(id="r1", ok=False, error="Unknown method: 'echo'", error_code="method_not_found")

    async def echo(params, ctx):
        return "pong"
    server.register_handler("echo", echo)

    retry = await server._handle_message(_req("echo", "k1", "r2"))
    assert retry == _resp(id="r2", ok=True, result="pong")


@pytest.mark.asyncio
async def test_a_retry_after_a_handler_error_runs_the_handler_again():
    server = GatewayServer()
    calls = []

    async def flaky(params, ctx):
        calls.append(1)
        if len(calls) == 1:
            raise RuntimeError("transient failure")
        return "ok"
    server.register_handler("flaky", flaky)

    first = await server._handle_message(_req("flaky", "k2", "r3"))
    assert first == _resp(id="r3", ok=False, error="transient failure", error_code="handler_error")
    retry = await server._handle_message(_req("flaky", "k2", "r4"))
    assert retry == _resp(id="r4", ok=True, result="ok")
    assert len(calls) == 2


@pytest.mark.asyncio
async def test_a_success_is_still_cached():
    server = GatewayServer()
    calls = []

    async def once(params, ctx):
        calls.append(1)
        return {"n": len(calls)}
    server.register_handler("once", once)

    await server._handle_message(_req("once", "k", "r1"))
    again = await server._handle_message(_req("once", "k", "r2"))
    assert again == _resp(id="r2", ok=True, result={"n": 1}, **{"_cached": True})
    assert len(calls) == 1
    assert len(server.cache) == 1


# ── #10: one run per key while it is in flight ────────────────────────────────

@pytest.mark.asyncio
async def test_concurrent_requests_with_one_key_run_the_handler_once():
    server = GatewayServer()
    calls = []

    async def slow(params, ctx):
        calls.append(1)
        await asyncio.sleep(0.05)
        return "done"
    server.register_handler("slow", slow)

    a, b, c = await asyncio.gather(
        server._handle_message(_req("slow", "same", "ra")),
        server._handle_message(_req("slow", "same", "rb")),
        server._handle_message(_req("slow", "same", "rc")),
    )
    assert len(calls) == 1
    assert a == _resp(id="ra", ok=True, result="done")
    assert b == _resp(id="rb", ok=True, result="done", **{"_cached": True})
    assert c == _resp(id="rc", ok=True, result="done", **{"_cached": True})
    assert server._in_flight == {}


@pytest.mark.asyncio
async def test_different_keys_still_run_concurrently():
    server = GatewayServer()
    calls = []

    async def slow(params, ctx):
        calls.append(1)
        await asyncio.sleep(0.05)
        return len(calls)
    server.register_handler("slow", slow)

    await asyncio.gather(
        server._handle_message(_req("slow", "k1", "r1")),
        server._handle_message(_req("slow", "k2", "r2")),
    )
    assert len(calls) == 2


@pytest.mark.asyncio
async def test_a_request_waiting_on_a_failing_run_gets_its_error_text():
    server = GatewayServer()

    async def boom(params, ctx):
        await asyncio.sleep(0.05)
        raise RuntimeError("it broke")
    server.register_handler("boom", boom)

    a, b = await asyncio.gather(
        server._handle_message(_req("boom", "k", "ra")),
        server._handle_message(_req("boom", "k", "rb")),
    )
    assert a == _resp(id="ra", ok=False, error="it broke", error_code="handler_error")
    assert b == _resp(id="rb", ok=False, error="it broke", **{"_cached": True}, error_code="handler_error")
    # Not cached: the next request runs the handler again.
    assert len(server.cache) == 0


@pytest.mark.asyncio
async def test_when_the_running_request_is_cancelled_a_waiter_runs_the_handler():
    server = GatewayServer()
    calls = []
    started = asyncio.Event()

    async def handler(params, ctx):
        calls.append(1)
        started.set()
        await asyncio.sleep(0.05)
        return "done"
    server.register_handler("h", handler)

    first = asyncio.create_task(server._handle_message(_req("h", "k", "r1")))
    await started.wait()
    waiter = asyncio.create_task(server._handle_message(_req("h", "k", "r2")))
    await asyncio.sleep(0)       # let the waiter start waiting on the first run
    first.cancel()

    reply = await waiter
    assert reply == _resp(id="r2", ok=True, result="done")
    assert len(calls) == 2
    assert first.cancelled()
    assert server._in_flight == {}


@pytest.mark.asyncio
async def test_cancelling_a_waiter_leaves_the_running_request_alone():
    server = GatewayServer()

    async def slow(params, ctx):
        await asyncio.sleep(0.05)
        return "done"
    server.register_handler("slow", slow)

    first = asyncio.create_task(server._handle_message(_req("slow", "k", "r1")))
    await asyncio.sleep(0)
    waiter = asyncio.create_task(server._handle_message(_req("slow", "k", "r2")))
    await asyncio.sleep(0)
    waiter.cancel()

    assert await first == _resp(id="r1", ok=True, result="done")
    assert waiter.cancelled()
