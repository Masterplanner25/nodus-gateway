"""#12: an event with no run_id reaches each global subscriber once.
#13: a pending `send()` fails as soon as the connection closes, however it closes."""
import asyncio
import json
import time

import pytest

from nodus_gateway import EventBroadcaster, GatewayClient, GatewayServer


# ── #12 ───────────────────────────────────────────────────────────────────────

def test_an_event_with_no_run_reaches_each_global_subscriber_once():
    b = EventBroadcaster()
    seen = []
    b.subscribe(seen.append)
    assert b.broadcast("evt", None, {}) == 1
    assert len(seen) == 1


def test_an_event_for_a_run_reaches_its_subscribers_and_the_global_ones_once_each():
    b = EventBroadcaster()
    run_seen, global_seen, other_seen = [], [], []
    b.subscribe(run_seen.append, run_id="run-1")
    b.subscribe(global_seen.append)
    b.subscribe(other_seen.append, run_id="run-2")
    assert b.broadcast("evt", "run-1", {"n": 1}) == 2
    assert (len(run_seen), len(global_seen), len(other_seen)) == (1, 1, 0)
    assert json.loads(run_seen[0])["correlation_id"] == "run-1"


def test_a_run_subscriber_does_not_receive_events_with_no_run():
    b = EventBroadcaster()
    run_seen = []
    b.subscribe(run_seen.append, run_id="run-1")
    assert b.broadcast("evt", None, {}) == 0
    assert run_seen == []


# ── #13 ───────────────────────────────────────────────────────────────────────

async def _start(server):
    await server.start()
    return f"ws://127.0.0.1:{server._server.sockets[0].getsockname()[1]}"


@pytest.mark.asyncio
async def test_a_pending_send_fails_promptly_when_the_server_closes_normally():
    started, release = asyncio.Event(), asyncio.Event()

    async def blocked(params, ctx):
        started.set()
        await release.wait()

    server = GatewayServer(port=0)
    server.register_handler("blocked", blocked)
    url = await _start(server)
    client = GatewayClient(url)
    await client.connect()
    try:
        task = asyncio.create_task(client.send("blocked", {}))
        await asyncio.wait_for(started.wait(), 5)
        t0 = time.monotonic()
        server._server.close()          # close code 1001: a normal close
        with pytest.raises(ConnectionError, match="Connection closed"):
            # Through 0.1.2 this waited out the 30 s timeout.
            await asyncio.wait_for(task, 5)
        assert time.monotonic() - t0 < 5
        assert client._pending == {}
    finally:
        # stop() waits for running handlers, so let this one finish first.
        release.set()
        await client.disconnect()
        await asyncio.wait_for(server.stop(), 5)


@pytest.mark.asyncio
async def test_send_on_a_connection_that_has_closed_fails_at_once():
    server = GatewayServer(port=0)
    url = await _start(server)
    client = GatewayClient(url)
    await client.connect()
    try:
        await server.stop()
        await asyncio.wait_for(client._receiver, 5)
        t0 = time.monotonic()
        with pytest.raises(ConnectionError):
            await client.send("anything", {})
        assert time.monotonic() - t0 < 1
    finally:
        await client.disconnect()


@pytest.mark.asyncio
async def test_a_non_object_frame_does_not_stop_the_client():
    import websockets.asyncio.server

    async def handler(ws):
        async for raw in ws:
            req = json.loads(raw)
            await ws.send("[1]")        # valid JSON, not an object
            await ws.send(json.dumps({"id": req["id"], "ok": True, "result": "after"}))

    srv = await websockets.asyncio.server.serve(handler, "127.0.0.1", 0)
    port = srv.sockets[0].getsockname()[1]
    try:
        async with GatewayClient(f"ws://127.0.0.1:{port}") as client:
            reply = await asyncio.wait_for(client.send("m", {}), 5)
            assert reply["result"] == "after"
    finally:
        srv.close()
        await srv.wait_closed()


@pytest.mark.asyncio
async def test_a_reconnected_client_is_not_failed_by_the_old_connection_closing():
    async def echo(params, ctx):
        await asyncio.sleep(0.05)
        return "pong"

    server = GatewayServer(port=0)
    server.register_handler("echo", echo)
    url = await _start(server)
    client = GatewayClient(url)
    try:
        await client.connect()
        old_receiver = client._receiver
        await client.disconnect()
        await client.connect()
        reply_task = asyncio.create_task(client.send("echo", {}))
        await asyncio.wait_for(old_receiver, 5)   # the old loop's cleanup runs
        assert (await reply_task)["result"] == "pong"
    finally:
        await client.disconnect()
        await server.stop()
