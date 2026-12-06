"""#18: `GatewayServer.stop()` returns even while a handler is running: running
requests get a grace period, then are cancelled."""
import asyncio
import time

import pytest

from nodus_gateway import GatewayClient, GatewayServer


async def _serve(server):
    await server.start()
    return f"ws://127.0.0.1:{server._server.sockets[0].getsockname()[1]}"


async def _until(condition, timeout=5.0):
    async def wait():
        while not condition():
            await asyncio.sleep(0.01)
    await asyncio.wait_for(wait(), timeout)


@pytest.mark.asyncio
async def test_stop_cancels_a_handler_that_does_not_finish():
    started = asyncio.Event()
    seen = []

    async def stuck(params, ctx):
        started.set()
        try:
            await asyncio.sleep(3600)
        except asyncio.CancelledError:
            seen.append("cancelled")
            raise

    server = GatewayServer(port=0)
    server.register_handler("stuck", stuck)
    url = await _serve(server)
    client = GatewayClient(url)
    await client.connect()
    try:
        pending = asyncio.create_task(client.send("stuck", {}))
        await asyncio.wait_for(started.wait(), 5)
        t0 = time.monotonic()
        # Through 0.1.2 this never returned.
        await asyncio.wait_for(server.stop(timeout=0.2), 5)
        assert time.monotonic() - t0 < 2
        assert seen == ["cancelled"]
        with pytest.raises(ConnectionError):
            await asyncio.wait_for(pending, 5)
        assert server._requests == set()
    finally:
        await client.disconnect()


@pytest.mark.asyncio
async def test_a_request_that_finishes_within_the_grace_period_gets_its_reply():
    started = asyncio.Event()

    async def slow(params, ctx):
        started.set()
        await asyncio.sleep(0.2)
        return "done"

    server = GatewayServer(port=0)
    server.register_handler("slow", slow)
    url = await _serve(server)
    async with GatewayClient(url) as client:
        pending = asyncio.create_task(client.send("slow", {}))
        await asyncio.wait_for(started.wait(), 5)
        await asyncio.wait_for(server.stop(timeout=5), 5)
        reply = await asyncio.wait_for(pending, 5)
    assert (reply["ok"], reply["result"]) == (True, "done")


@pytest.mark.asyncio
async def test_timeout_none_waits_for_the_handler():
    started = asyncio.Event()

    async def slow(params, ctx):
        started.set()
        await asyncio.sleep(0.3)
        return "done"

    server = GatewayServer(port=0)
    server.register_handler("slow", slow)
    url = await _serve(server)
    async with GatewayClient(url) as client:
        pending = asyncio.create_task(client.send("slow", {}))
        await asyncio.wait_for(started.wait(), 5)
        await asyncio.wait_for(server.stop(timeout=None), 5)
        assert (await asyncio.wait_for(pending, 5))["result"] == "done"


@pytest.mark.asyncio
async def test_a_request_arriving_while_stopping_is_answered_unavailable():
    started, release = asyncio.Event(), asyncio.Event()

    async def slow(params, ctx):
        started.set()
        await release.wait()
        return "done"

    async def echo(params, ctx):
        return "echo"

    server = GatewayServer(port=0)
    server.register_handler("slow", slow)
    server.register_handler("echo", echo)
    url = await _serve(server)
    async with GatewayClient(url) as busy, GatewayClient(url) as late:
        first = asyncio.create_task(busy.send("slow", {}))
        await asyncio.wait_for(started.wait(), 5)
        stopping = asyncio.create_task(server.stop(timeout=5))
        await _until(lambda: server._stopping)
        reply = await asyncio.wait_for(late.send("echo", {}), 5)
        assert (reply["ok"], reply["error_code"]) == (False, "unavailable")
        release.set()
        await asyncio.wait_for(stopping, 5)
        assert (await asyncio.wait_for(first, 5))["result"] == "done"


@pytest.mark.asyncio
async def test_a_request_waiting_on_another_with_its_key_is_not_rerun_at_stop():
    calls = []
    started = asyncio.Event()

    async def stuck(params, ctx):
        calls.append(1)
        started.set()
        await asyncio.sleep(3600)

    server = GatewayServer(port=0)
    server.register_handler("stuck", stuck)
    url = await _serve(server)
    a, b = GatewayClient(url), GatewayClient(url)
    await a.connect()
    await b.connect()
    try:
        first = asyncio.create_task(a.send("stuck", {}, idempotency_key="k"))
        await asyncio.wait_for(started.wait(), 5)
        second = asyncio.create_task(b.send("stuck", {}, idempotency_key="k"))
        await _until(lambda: len(server._requests) == 2)
        await asyncio.wait_for(server.stop(timeout=0.1), 5)
        # Both cancelled together: the waiter must not take over the run (#10).
        assert len(calls) == 1
        for task in (first, second):
            with pytest.raises(ConnectionError):
                await asyncio.wait_for(task, 5)
    finally:
        await a.disconnect()
        await b.disconnect()


@pytest.mark.asyncio
async def test_a_handler_can_schedule_stop():
    server = GatewayServer(port=0)
    stopped = []

    async def shutdown(params, ctx):
        task = asyncio.create_task(ctx["server"].stop(timeout=5))
        task.add_done_callback(lambda t: stopped.append(t.exception()))
        return "stopping"

    server.register_handler("shutdown", shutdown)
    url = await _serve(server)
    async with GatewayClient(url) as client:
        reply = await asyncio.wait_for(client.send("shutdown", {}), 5)
        assert reply["result"] == "stopping"
        await _until(lambda: stopped)
    assert stopped == [None]
    assert server._server is None


@pytest.mark.asyncio
async def test_stop_is_harmless_when_not_started_or_already_stopped():
    server = GatewayServer(port=0)
    await server.stop()
    await _serve(server)
    await server.stop()
    await server.stop()
