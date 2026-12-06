# nodus-gateway

**WebSocket coordination hub for Nodus AI systems.**

A typed message exchange point where agents, channels, and tools connect to
send `RequestEnvelope` / `ResponseEnvelope` / `EventEnvelope` messages.
Provides handler dispatch, idempotency caching, event broadcasting, and an
async client. One required dependency, `nodus-protocol` (the envelope format
every request is parsed with); the WebSocket transport is optional.

> **Status:** v0.2.0 — published on [PyPI](https://pypi.org/project/nodus-gateway/).

---

## Install

```bash
pip install nodus-gateway

# With WebSocket transport:
pip install "nodus-gateway[websockets]"
```

---

## What it provides

| Component | Purpose |
|---|---|
| `GatewayServer` | WebSocket server; registers handlers, dispatches requests |
| `HandlerRegistry` | Maps method names → async handler functions |
| `JobResultCache` | Result cache with TTL, keyed by idempotency key |
| `EventBroadcaster` | Fan-out of execution events to subscriber callbacks |
| `GatewayClient` | Async client for connecting to a GatewayServer |

---

## Server and client

Handlers are `async def handler(params, ctx)`: `params` is the request's
params dict and `ctx` is `{"server": GatewayServer, "request": RequestEnvelope}`.
The client's `send()` returns the whole response dict, not just the handler's
return value.

```python
import asyncio
from nodus_gateway import GatewayClient, GatewayServer, HandlerRegistry

registry = HandlerRegistry()

@registry.register("agent.run")
async def handle_agent_run(params, ctx):
    return {"status": "ok", "objective": params["objective"]}


async def main():
    server = GatewayServer(host="127.0.0.1", port=18789, handler_registry=registry)
    await server.start()   # returns once the server is listening
    try:
        async with GatewayClient("ws://127.0.0.1:18789") as client:
            response = await client.send("agent.run", {"objective": "hello"})
            print(response["ok"], response["result"])

            missing = await client.send("no.such.method", {})
            print(missing["ok"], missing["error"])
    finally:
        await server.stop()

asyncio.run(main())
```

Output:

```
True {'status': 'ok', 'objective': 'hello'}
False Unknown method: 'no.such.method'
```

`GatewayServer` arguments are keyword-only: `host` (default `"127.0.0.1"`),
`port` (default 18789), `handler_registry`, `cache_ttl` (seconds, default 30)
and `broadcaster`. `server.register_handler(method, fn)` adds a handler
directly. Without `websockets` installed, `start()` raises `ImportError`, and
so does `GatewayClient.connect()`.

Every reply is a nodus-protocol `ResponseEnvelope`, sent as `encode(...)`:
`_type` (`"response"`), `id`, `ok`, `result`, `error`, `error_code`, `trace_id`
(echoed from the request) and `duration_ms` (always `null` for now). Any peer can
read it with `nodus_protocol.decode`. Through 0.1.2 replies were plain
`{"id", "ok", "result"/"error"}` objects with no `_type`, and `decode` rejected
them (#14). On a failure, `error` is the message and `error_code` says which kind:

| `error_code` | When |
|---|---|
| `parse_error` | `decode` refused the message: malformed JSON, a missing field, an unsupported `protocol_version` |
| `invalid_request` | The message was a response or event envelope, not a request |
| `method_not_found` | No handler is registered for the method |
| `handler_error` | The handler raised, or returned something that isn't JSON-serialisable |
| `invalid_params` | `events.subscribe` / `events.unsubscribe` got a bad `run_id` |
| `unsupported` | `events.subscribe` / `events.unsubscribe` outside a WebSocket connection |
| `unavailable` | The server is stopping |

The reply carries the request's `id` whenever the message has a readable string
`id`, even if it failed to parse. Only a message with no usable `id` is answered
with `"id": "unknown"`. Through 0.1.2, every parse error said `"unknown"`, so the
client's pending `send()` never saw it. One connection's requests are handled one
at a time, in order.

### Stopping

`await server.stop(timeout=5.0)` shuts the server down in three steps:

1. **Grace period.** Requests already running get `timeout` seconds to finish
   and send their replies. A request that arrives meanwhile is answered
   `unavailable`.
2. **Cancel.** Requests still running after that are cancelled: their handler gets
   `CancelledError`, so put cleanup in `finally`.
3. **Close.** Connections are closed with code 1001, and a client's pending
   `send()` raises `ConnectionError`.

`timeout=None` waits for running handlers however long they take, and
`timeout=0` cancels them at once. A handler that catches `CancelledError` and
keeps going still holds `stop()` up. Through 0.1.2, `stop()` didn't return until
every running handler finished on its own, which for a stuck handler was never
(#18).

To stop the server from inside a handler, schedule it with
`asyncio.create_task(ctx["server"].stop())`. Don't `await` it: closing the
handler's own connection waits for the handler.

### Idempotency

Every request carries an `idempotency_key` (`client.send(..., idempotency_key=...)`;
by default the request id, so every request is distinct). The handler runs at
most once per key at a time:

- **Successes** are stored in the server's `JobResultCache` for `cache_ttl`
  seconds. A later request with the same key gets the stored result, marked
  `"_cached": True`, and the handler doesn't run again. `_cached` is an extra key
on the reply, not an envelope field, so `decode` drops it.
- **Failures are not stored.** That covers an unknown method and a handler that
  raised. A retry with the same key runs the handler again, so it can succeed
  after a transient error, or once the method has been registered. In 0.1.2 and
  earlier, failures were cached and replayed without their error text (#9).
- **A request whose key is already running waits for that run**, on any
  connection, and gets its outcome marked `"_cached": True`. A failure includes
  its `"error"` text. If the running request is cancelled, for example because its
  connection drops, a waiting request runs the handler itself. In 0.1.2 and
  earlier, concurrent requests with one key all ran the handler (#10).

---

## HandlerRegistry

```python
from nodus_gateway import HandlerRegistry

registry = HandlerRegistry()

# Decorator form
@registry.register("memory.read")
async def handle_memory_read(params, ctx):
    return {"value": "..."}

# Imperative form
async def handle_write(params, ctx):
    return {"written": True}

registry.add("memory.write", handle_write)

print(registry.get("memory.read") is handle_memory_read)  # callable | None
print(registry.methods())                                 # list[str]
print("memory.write" in registry)
```

Output:

```
True
['memory.read', 'memory.write']
True
```

There is no `unregister`; registering a method again replaces its handler.

---

## JobResultCache

```python
from nodus_gateway import JobResultCache

cache = JobResultCache(ttl_seconds=300, max_size=10_000)

cache.set("job-abc", {"result": "done"})        # ok=True by default
entry = cache.get("job-abc")                    # CacheEntry | None (None once expired)
print(entry.result, entry.ok)
print(cache.get("unknown"))
print(cache.evict_expired())                    # number of expired entries removed
print(len(cache))
```

Output:

```
{'result': 'done'} True
None
0
1
```

`get()` returns a `CacheEntry` (`result`, `ok`, `created_at`), not the bare
result. When `max_size` is reached, `set()` evicts the oldest entry.
`GatewayServer` uses one of these for idempotency (see above).

---

## EventBroadcaster

Subscribers are plain callables that receive each event as a **JSON string**:
an encoded nodus-protocol `EventEnvelope`, the same message a subscribed
WebSocket client gets. The run id is its `correlation_id`.
Subscribe to one run's events with `run_id=`, or to every event with the
default `run_id=None`. An event broadcast with `run_id=None` belongs to no run
and reaches only the global subscribers, each once. Through 0.1.2 each global
subscriber received it twice (#12). A subscriber registered for a run *and*
globally is called once per event.

```python
import json
from nodus_gateway import EventBroadcaster

broadcaster = EventBroadcaster()

def on_event(message: str) -> None:
    event = json.loads(message)
    print(event["event_type"], event["correlation_id"], event["payload"])

broadcaster.subscribe(on_event, run_id="run-1")       # returns None
notified = broadcaster.broadcast("flow.completed", "run-1", {"id": "f1"})
print(notified)                                       # subscribers notified
print(broadcaster.subscriber_count("run-1"))
broadcaster.unsubscribe(on_event, run_id="run-1")
print(broadcaster.broadcast("flow.completed", "run-1", {"id": "f1"}))
```

Output:

```
flow.completed run-1 {'id': 'f1'}
1
1
0
```

The JSON also carries `_type` (`"event"`), `source`, `trace_id` (both `null`)
and a `timestamp` (UTC, ISO 8601). Through 0.1.2 it was
`{"event_type", "run_id", "payload", "timestamp"}`, with `run_id` where
`correlation_id` is now. Exceptions raised by a subscriber are logged at debug
level and not counted.

### Events over the WebSocket

A connected client receives events only after it asks for them. The server
answers two built-in methods itself: `events.subscribe` and `events.unsubscribe`,
with params `{"run_id": "<id>"}` for one run, or `{}` for every event.
`GatewayClient.subscribe(run_id=None)` and `unsubscribe(run_id=None)` send them.
Each connection receives only the events it subscribed to, each event once.
Its subscriptions end when it disconnects. Through 0.1.2, the server's
broadcaster reached no client at all (#11).

```python
import asyncio
from nodus_gateway import GatewayClient, GatewayServer


async def main():
    server = GatewayServer(port=18790)
    await server.start()
    try:
        async with GatewayClient("ws://127.0.0.1:18790") as client:
            client.subscribe_events(lambda event: print(event["event_type"], event["correlation_id"]))
            await client.subscribe("run-1")
            server.broadcaster.broadcast("flow.completed", "run-2", {})   # not subscribed
            server.broadcaster.broadcast("flow.completed", "run-1", {"id": "f1"})
            await asyncio.sleep(0.1)
    finally:
        await server.stop()

asyncio.run(main())
```

Output:

```
flow.completed run-1
```

`broadcast()` can be called from any thread. Each connection queues up to 1000
events; past that, new events for that connection are dropped and a warning is
logged. `events.subscribe` and `events.unsubscribe` aren't cached, and
`register_handler` refuses those two names.

---

## GatewayClient

```python
from nodus_gateway import GatewayClient

client = GatewayClient("ws://127.0.0.1:18789")     # the default URL
client.subscribe_events(lambda message: print(message))
```

- `async with GatewayClient(url) as client` connects and disconnects; or call
  `await client.connect()` / `await client.disconnect()`.
- `await client.send(method, params, *, idempotency_key=None)` returns the
  response dict, waiting up to 30 seconds (then `TimeoutError`). If the
  connection closes first, however it closes, or is already closed, it raises
  `ConnectionError("Connection closed")` at once. Through 0.1.2 a normal close
  left it waiting out the 30 seconds (#13).
- `send()` sends `encode(RequestEnvelope(...))` at nodus-protocol's
  `PROTOCOL_VERSION`. It returns the reply as a dict, the `ResponseEnvelope`
  JSON plus `_cached` when present. Replies from a 0.1.x server, which have no
  `_type`, still resolve.
- `await client.subscribe(run_id=None)` / `await client.unsubscribe(run_id=None)`
  ask for, or stop, one run's events or all events (see
  [Events over the WebSocket](#events-over-the-websocket)). They return the reply dict.
- `subscribe_events(handler)` (or `GatewayClient(url, event_handler=...)`)
  receives each event (`_type` `"event"`) as a dict. One handler at a time; a
  new call replaces it. Other messages that match no pending request are
  dropped. Through 0.1.2, the handler received those too.

---

## Upgrading from 0.1.x

0.2.0 changed what the gateway sends and how a few calls behave. Check these:

| If your code… | In 0.2.0 | Change it to |
|---|---|---|
| reads `event["run_id"]` in an `EventBroadcaster` subscriber or client event handler | Events are `EventEnvelope`s; the run id is `correlation_id` | `event["correlation_id"]` |
| relies on `subscribe_events` getting every message that isn't a reply | It gets only `_type: "event"` messages, and only after `await client.subscribe(...)` | Call `subscribe(run_id)` or `subscribe()`; send other data as events |
| expects replies to be exactly `{"id", "ok", "result"/"error"}` | Replies are `ResponseEnvelope`s with `_type`, `error_code`, `trace_id`, `duration_ms` too | Ignore unknown keys, or read the reply with `nodus_protocol.decode`; branch on `error_code`, not the `error` text |
| relies on a failure being replayed for a retried `idempotency_key` | Only successes are cached; a retry runs the handler again | Nothing, unless you depended on the replay |
| calls `await server.stop()` while handlers may still be running | Running requests get 5 s, then are cancelled | `stop(timeout=None)` to wait as before, or handle `CancelledError` in handlers |
| registers a handler named `events.subscribe` or `events.unsubscribe` | `register_handler` raises `ValueError`; the server answers them itself | Rename the method |
| pins `nodus-protocol<0.2.1` | 0.2.0 requires `nodus-protocol>=0.2.1` | Allow `>=0.2.1` |

`GatewayClient` 0.2.0 still reads replies from a 0.1.x server, because those
still match by `id`. A 0.1.x client talking to a 0.2.0 server gets the extra
reply keys, but it receives no events unless it sends `events.subscribe` itself.

---

## Design

- **One required dependency, `nodus-protocol`.** It defines every message the
  gateway sends and receives. `HandlerRegistry` and `JobResultCache` are pure
  stdlib. The WebSocket transport is the opt-in `[websockets]` extra
  (`websockets>=14.0,<17`).
- **Thread-safe.** `JobResultCache` and `EventBroadcaster` use `threading.Lock`.
- **Idempotent dispatch.** One handler run per idempotency key at a time. A
  success is replayed for `cache_ttl` seconds; a failure is not.

---

## Development

```bash
pip install -e ".[dev]"
pytest tests/ -q
```

---

## License

MIT — see [LICENSE](LICENSE).
