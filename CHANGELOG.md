# Changelog

Format: [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).
Versioning: [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

---

## [Unreleased]

### Fixed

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

[0.1.2]: https://github.com/Masterplanner25/nodus-gateway/releases/tag/v0.1.2
[0.1.1]: https://pypi.org/project/nodus-gateway/0.1.1/
[0.1.0]: https://pypi.org/project/nodus-gateway/0.1.0/
