# Changelog

Format: [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).
Versioning: [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

---

## [Unreleased]

---

## [0.2.1] — 2026-12-06

### Added

- **`py.typed`.** The package already had type hints, but without this marker mypy
  and other type checkers ignored them in an installed copy.
- **PyPI metadata.** Adds classifiers (Python 3.11–3.13, `Framework :: AsyncIO`,
  `Typing :: Typed`), keywords, and Changelog and Issues links. `license` is now the
  SPDX expression `"MIT"` rather than the deprecated `{ text = ... }` table.
- **README: "Upgrading from 0.1.x".** Lists each 0.2.0 change that existing code
  may need to adapt to, and what to change.

---

## [0.2.0] — 2026-12-06

### Changed

- **Every message the gateway sends is a nodus-protocol envelope (#14).** This is a
  wire change for clients that read the JSON.
  - **Replies** are `encode(ResponseEnvelope(...))`. They gain `_type`,
    `error_code`, `trace_id` (echoed from the request) and `duration_ms` (`null`).
    `_cached` stays, as an extra key that `decode` drops.
  - **Error codes:** `parse_error`, `invalid_request`, `method_not_found`,
    `handler_error`, `invalid_params`, `unsupported`.
  - **Events** are `encode(EventEnvelope(...))`, for both `EventBroadcaster`
    subscribers and WebSocket clients. **Breaking for broadcaster subscribers:**
    the run id is now `correlation_id`, not `run_id`, and the JSON gains `_type`,
    `source` and `trace_id`.
- **`GatewayClient.send()` sends `encode(RequestEnvelope(...))`** at nodus-protocol's
  `PROTOCOL_VERSION`, instead of a hand-built object with `"1.0"`. It still returns
  a dict, and replies without `_type` (0.1.x servers) still resolve. The event
  handler now receives only `_type: "event"` messages; other unmatched messages are
  dropped.
- **A subscriber registered both for a run and globally is called once per event**,
  not once per registration.
- **Requires `nodus-protocol>=0.2.1`**, up from `>=0.1.0`.

### Added

- **Events reach WebSocket clients (#11).** Two built-in methods, `events.subscribe`
  and `events.unsubscribe`, take `{"run_id": ...}` or `{}` for every event.
  `GatewayClient.subscribe(run_id=None)` / `unsubscribe(run_id=None)` send them.
  - **Delivery:** a connection receives only what it subscribed to, each event
    once. Its subscriptions end when it disconnects. `broadcast()` may be called
    from any thread. Each connection queues up to 1000 events and drops new ones
    past that.
  - **Reserved names:** `register_handler` refuses the two method names.

### Fixed

- **#14: parse errors were answered with `"id": "unknown"`** even when the
  request's `id` was readable, for example a refused `protocol_version`. The client
  could not match the error to its request and waited out its timeout. The reply now
  carries the request's `id` whenever one can be read.
- **A response or event envelope sent to the server dropped the connection** with
  no reply. The server read `request.method` from a non-request and raised. It now
  replies `invalid_request`.
- **#18: `GatewayServer.stop()` never returned while a handler was running.**
  websockets' `wait_closed()` waits for every connection handler, and nothing
  cancelled a running gateway handler. `stop(timeout=5.0)` now works in three
  steps:
  - running requests get `timeout` seconds to finish and send their replies;
  - requests arriving meanwhile get `error_code` `unavailable`;
  - requests still running after that are cancelled, then the connections are
    closed.

  `timeout=None` keeps the old wait-for-everything behaviour. Each request now runs
  as a task the server tracks. A request waiting on another with the same
  idempotency key (#10) no longer takes over the run when both are cancelled
  together, so `stop()` doesn't start a handler a second time.
- **A handler result that isn't JSON-serialisable dropped the connection** with no
  reply. Encoding failed outside the handler's error handling. It's now a
  `handler_error` reply, and it isn't cached.

- **#9: failures were stored in the idempotency cache.** An unknown method or a
  handler that raised was cached for `cache_ttl` seconds. A retry with the same
  `idempotency_key` got `{"ok": false, "result": null, "_cached": true}`, with no
  error text, and never reached the handler, even once the method was registered or
  the error had passed. Only successes are cached now.
- **#10: concurrent requests with one idempotency key all ran the handler.** The
  cache was written only after the handler finished, so a second request arriving
  in the meantime, for example a retry on a new connection, ran it again. Now a
  request whose key is in flight waits for that run and shares its outcome, marked
  `"_cached": true`, with the error text if the run failed. If the running request
  is cancelled, a waiting request runs the handler itself.
- **#12: `EventBroadcaster.broadcast(..., run_id=None, ...)` reached each global
  subscriber twice**, and returned double the count. Global subscribers are stored
  under `None`, so the run's list and the global list were the same list. An event
  with no run now reaches each global subscriber once.
- **#13: a pending `GatewayClient.send()` waited out its 30-second timeout when the
  server closed the connection normally.** Pending requests were failed only when
  the receive loop raised, and on a normal close (1000/1001) it just ends. Now they
  fail with `ConnectionError("Connection closed")` however the loop ends, and
  `send()` on a closed connection raises at once. Three more fixes in the same code:
  - a request that times out, or whose send fails, is removed from the pending map;
  - a JSON frame that isn't an object (`[1]`) no longer ends the receive loop;
  - the receive task is kept referenced, so it can't be garbage-collected.

---

## [0.1.2] — 2026-12-05

### Fixed

- **#5: nodus-protocol was required at runtime but not declared.** The server
  imported `nodus_protocol.decode` inside the request parser's `try`, so on a
  plain `pip install nodus-gateway` every request was answered
  `{"ok": false, "error": "Parse error: No module named 'nodus_protocol'"}`,
  blaming the client, and the server logged nothing. `nodus-protocol>=0.1.0`
  is now a dependency, and it is imported when `nodus_gateway` is, so a
  missing install fails there instead of per request.

---

## [0.1.1] — 2026-07-12

### Fixed

- **Migrated to the `websockets.asyncio` API.** `GatewayClient` and
  `GatewayServer` used the deprecated top-level `websockets.connect` /
  `websockets.server.serve` entry points, which were removed in `websockets`
  14+. They now use `websockets.asyncio.client.connect` and
  `websockets.asyncio.server.serve`, so the package works against current
  `websockets` releases.

### Changed

- **`websockets` extra pinned to `>=14.0,<17`** (was `>=12.0`) — 14.0 is the
  first release with the `asyncio` API; upper bound guards against a future
  breaking major.
- Install hints now point at the `nodus-gateway[websockets]` extra rather than
  bare `nodus-gateway`.

---

## [0.1.0] — 2026-05-31

Initial release.

### Added

> Corrected 2026-12-05: the entry as first written described an API that did
> not ship (`list_methods`, `unregister`, two-argument `register`,
> `broadcast(event)`, `client.subscribe`). The list below is checked against
> the 0.1.0 release commit (`4159f7e`); the public API has not changed since.

- **`HandlerRegistry`** — maps method names to async handlers
  `async def h(params, ctx)`. `register(method)` (decorator only),
  `add(method, fn)` (imperative), `get(method)`, `methods()`, `in`.

- **`JobResultCache(ttl_seconds=30.0, max_size=10_000)`** — result cache with
  TTL. `set(key, result, *, ok=True)`, `get(key)` (returns a `CacheEntry` with
  `result`, `ok`, `created_at`, or `None` once expired), `evict_expired()`,
  `len`. Thread-safe via `threading.Lock`.

- **`EventBroadcaster`** — fan-out event distribution to callables that
  receive a JSON string. `subscribe(fn, run_id=None)`,
  `unsubscribe(fn, run_id=None)`, `broadcast(event_type, run_id, payload)`
  (returns the number notified), `subscriber_count(run_id=None)`. Thread-safe.

- **`GatewayServer(*, host, port, handler_registry, cache_ttl, broadcaster)`**
  — WebSocket coordination hub. `start()` / `stop()`,
  `register_handler(method, fn)`. Uses `HandlerRegistry` for dispatch and
  `JobResultCache` for idempotency keys. Requires `websockets>=12.0`
  (`[websockets]` extra); `start()` raises `ImportError` when it is not
  installed (`_WS_AVAILABLE` guard).

- **`GatewayClient(url, *, event_handler=None)`** — async WebSocket client.
  Context manager (`async with GatewayClient(url) as client`).
  `send(method, params, *, idempotency_key=None)` → response dict.
  `subscribe_events(handler)` for server-pushed messages.

- **19 tests** in `tests/test_gateway.py`.

- **No declared dependencies.** Optional `[websockets]` extra adds
  `websockets>=12.0` for the transport layer. (The server imported
  `nodus-protocol` without declaring it; fixed in 0.1.2.)

[0.2.1]: https://github.com/Masterplanner25/nodus-gateway/releases/tag/v0.2.1
[0.2.0]: https://github.com/Masterplanner25/nodus-gateway/releases/tag/v0.2.0
[0.1.2]: https://github.com/Masterplanner25/nodus-gateway/releases/tag/v0.1.2
[0.1.1]: https://pypi.org/project/nodus-gateway/0.1.1/
[0.1.0]: https://pypi.org/project/nodus-gateway/0.1.0/
