"""#14: everything the gateway sends is a nodus-protocol envelope.
#11: a client that subscribes receives broadcast events over its connection."""
import asyncio
import json
import threading

import pytest
from nodus_protocol import (
    PROTOCOL_VERSION, EventEnvelope, RequestEnvelope, ResponseEnvelope, decode,
)

from nodus_gateway import EventBroadcaster, GatewayClient, GatewayServer


def _req(method="echo", rid="r1", **fields):
    data = {"_type": "request", "id": rid, "method": method, "params": {}}
    data.update(fields)
    return json.dumps(data)


async def _echo(params, ctx):
    return {"echo": params}


def _decoded(reply: dict) -> ResponseEnvelope:
    envelope = decode(json.dumps(reply))
    assert isinstance(envelope, ResponseEnvelope)
    return envelope


async def _until(condition, timeout=5.0):
    async def wait():
        while not condition():
            await asyncio.sleep(0.01)
    await asyncio.wait_for(wait(), timeout)


# ── #14: replies ──────────────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_every_kind_of_reply_decodes_as_a_response_envelope():
    server = GatewayServer()
    server.register_handler("echo", _echo)

    async def boom(params, ctx):
        raise RuntimeError("it broke")
    server.register_handler("boom", boom)

    replies = {
        "success": await server._handle_message(_req(idempotency_key="k")),
        "cached": await server._handle_message(_req(rid="r2", idempotency_key="k")),
        "unknown method": await server._handle_message(_req("nope")),
        "handler error": await server._handle_message(_req("boom")),
        "parse error": await server._handle_message("{not json"),
    }
    codes = {name: _decoded(reply).error_code for name, reply in replies.items()}
    assert codes == {
        "success": None, "cached": None, "unknown method": "method_not_found",
        "handler error": "handler_error", "parse error": "parse_error",
    }
    assert replies["cached"]["_cached"] is True      # extra key; decode drops it


@pytest.mark.asyncio
async def test_a_refused_request_is_answered_with_its_own_id():
    server = GatewayServer()
    reply = await server._handle_message(_req(rid="r3", protocol_version="2.0"))
    assert (reply["id"], reply["ok"], reply["error_code"]) == ("r3", False, "parse_error")
    assert "Unsupported protocol_version" in reply["error"]
    # Missing a required field (nodus-protocol 0.2.1 names it); the id is still readable.
    reply = await server._handle_message(json.dumps({"_type": "request", "id": "r4"}))
    assert (reply["id"], reply["error_code"]) == ("r4", "parse_error")


@pytest.mark.asyncio
@pytest.mark.parametrize("raw", ["{not json", "[1]", '{"_type": "request", "id": 5}'])
async def test_a_request_with_no_readable_id_is_answered_as_unknown(raw):
    reply = await GatewayServer()._handle_message(raw)
    assert (reply["id"], reply["error_code"]) == ("unknown", "parse_error")


@pytest.mark.asyncio
async def test_a_response_or_event_sent_to_the_server_is_an_invalid_request():
    server = GatewayServer()
    for raw in ['{"_type": "response", "id": "x", "ok": true}',
                '{"_type": "event", "event_type": "e", "payload": {}}']:
        reply = await server._handle_message(raw)
        assert reply["ok"] is False and reply["error_code"] == "invalid_request"
    assert (await server._handle_message('{"_type": "response", "id": "x", "ok": true}'))["id"] == "x"


@pytest.mark.asyncio
async def test_the_request_trace_id_is_returned():
    server = GatewayServer()
    server.register_handler("echo", _echo)
    assert (await server._handle_message(_req(trace_id="t-1")))["trace_id"] == "t-1"
    assert (await server._handle_message(_req("nope", trace_id="t-2")))["trace_id"] == "t-2"


@pytest.mark.asyncio
async def test_a_result_that_is_not_json_is_a_handler_error_and_not_cached():
    server = GatewayServer()

    async def bad(params, ctx):
        return {"x": object()}
    server.register_handler("bad", bad)
    reply = await server._handle_message(_req("bad", idempotency_key="k"))
    assert (reply["ok"], reply["error_code"]) == (False, "handler_error")
    assert len(server.cache) == 0


@pytest.mark.asyncio
async def test_the_client_sends_a_request_envelope_at_the_current_protocol_version():
    import websockets.asyncio.server

    seen = []

    async def handler(ws):
        async for raw in ws:
            seen.append(decode(raw))
            await ws.send(json.dumps({"_type": "response", "id": seen[-1].id, "ok": True}))

    srv = await websockets.asyncio.server.serve(handler, "127.0.0.1", 0)
    port = srv.sockets[0].getsockname()[1]
    try:
        async with GatewayClient(f"ws://127.0.0.1:{port}") as client:
            await asyncio.wait_for(client.send("m", {"a": 1}, idempotency_key="k"), 5)
    finally:
        srv.close()
        await srv.wait_closed()
    (request,) = seen
    assert isinstance(request, RequestEnvelope)
    assert (request.method, request.params, request.idempotency_key, request.protocol_version) == (
        "m", {"a": 1}, "k", PROTOCOL_VERSION)


# ── #14: events ───────────────────────────────────────────────────────────────

def test_a_broadcast_event_is_an_event_envelope_with_the_run_as_correlation_id():
    b = EventBroadcaster()
    received = []
    b.subscribe(received.append)
    b.broadcast("flow.completed", "run-1", {"id": "f1"})
    event = decode(received[0])
    assert isinstance(event, EventEnvelope)
    assert (event.event_type, event.payload, event.correlation_id) == (
        "flow.completed", {"id": "f1"}, "run-1")


def test_a_subscriber_registered_for_the_run_and_globally_is_called_once():
    b = EventBroadcaster()
    received = []
    b.subscribe(received.append, run_id="run-1")
    b.subscribe(received.append)
    assert b.broadcast("e", "run-1", {}) == 1
    assert len(received) == 1


# ── #11: events reach subscribed clients ──────────────────────────────────────

async def _serve():
    server = GatewayServer(port=0)
    await server.start()
    return server, f"ws://127.0.0.1:{server._server.sockets[0].getsockname()[1]}"


@pytest.mark.asyncio
async def test_a_client_subscribed_to_everything_receives_events():
    server, url = await _serve()
    got = []
    try:
        async with GatewayClient(url) as client:
            client.subscribe_events(got.append)
            reply = await client.subscribe()
            assert (reply["ok"], reply["result"]) == (True, {"run_id": None})
            assert server.broadcaster.broadcast("flow.completed", "run-1", {"id": "f1"}) == 1
            await _until(lambda: got)
        (event,) = got
        assert (event["_type"], event["event_type"], event["correlation_id"], event["payload"]) == (
            "event", "flow.completed", "run-1", {"id": "f1"})
        assert isinstance(decode(json.dumps(event)), EventEnvelope)
    finally:
        await server.stop()


@pytest.mark.asyncio
async def test_a_client_subscribed_to_a_run_receives_only_that_run():
    server, url = await _serve()
    got = []
    try:
        async with GatewayClient(url) as client:
            client.subscribe_events(got.append)
            await client.subscribe("run-1")
            server.broadcaster.broadcast("e", "run-2", {"n": 0})
            server.broadcaster.broadcast("e", None, {"n": 0})
            server.broadcaster.broadcast("e", "run-1", {"n": 1})
            await _until(lambda: got)
            await asyncio.sleep(0.05)
        assert [e["payload"]["n"] for e in got] == [1]
    finally:
        await server.stop()


@pytest.mark.asyncio
async def test_a_client_that_has_not_subscribed_receives_nothing():
    server, url = await _serve()
    got, other = [], []
    try:
        async with GatewayClient(url) as listener, GatewayClient(url) as bystander:
            listener.subscribe_events(got.append)
            bystander.subscribe_events(other.append)
            await listener.subscribe()
            assert server.broadcaster.broadcast("e", "run-1", {}) == 1
            await _until(lambda: got)
            await asyncio.sleep(0.05)
        assert other == []
    finally:
        await server.stop()


@pytest.mark.asyncio
async def test_unsubscribe_stops_events_and_a_double_subscribe_delivers_once():
    server, url = await _serve()
    got = []
    try:
        async with GatewayClient(url) as client:
            client.subscribe_events(got.append)
            await client.subscribe()
            await client.subscribe()                  # harmless
            await client.subscribe("run-1")           # also global: still once
            server.broadcaster.broadcast("e", "run-1", {"n": 1})
            await _until(lambda: got)
            await client.unsubscribe()
            await client.unsubscribe("run-1")
            assert server.broadcaster.broadcast("e", "run-1", {"n": 2}) == 0
            await asyncio.sleep(0.05)
        assert [e["payload"]["n"] for e in got] == [1]
    finally:
        await server.stop()


@pytest.mark.asyncio
async def test_a_closed_connection_is_unsubscribed():
    server, url = await _serve()
    try:
        async with GatewayClient(url) as client:
            await client.subscribe()
            await client.subscribe("run-1")
            assert server.broadcaster.subscriber_count() == 1
        await _until(lambda: server.client_count == 0)
        assert server.broadcaster.subscriber_count() == 0
        assert server.broadcaster.subscriber_count("run-1") == 0
    finally:
        await server.stop()


@pytest.mark.asyncio
async def test_an_event_broadcast_from_another_thread_is_delivered():
    server, url = await _serve()
    got = []
    try:
        async with GatewayClient(url) as client:
            client.subscribe_events(got.append)
            await client.subscribe()
            t = threading.Thread(target=server.broadcaster.broadcast, args=("e", "run-1", {}))
            t.start()
            t.join()
            await _until(lambda: got)
    finally:
        await server.stop()


@pytest.mark.asyncio
async def test_subscription_requests_are_validated():
    server = GatewayServer()
    reply = await server._handle_message(_req("events.subscribe"))
    assert reply["error_code"] == "unsupported"      # not over a connection

    server, url = await _serve()
    try:
        async with GatewayClient(url) as client:
            reply = await client.send("events.subscribe", {"run_id": 5})
            assert (reply["ok"], reply["error_code"]) == (False, "invalid_params")
    finally:
        await server.stop()


def test_the_subscription_methods_cannot_be_registered():
    server = GatewayServer()
    for method in ("events.subscribe", "events.unsubscribe"):
        with pytest.raises(ValueError, match="built-in"):
            server.register_handler(method, _echo)
