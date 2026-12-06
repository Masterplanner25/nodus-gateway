# nodus-gateway — Claude instructions

## What this is, and where it sits

A WebSocket coordination hub: `GatewayServer` (handler dispatch plus an idempotency
cache, `server.py`), `GatewayClient` (`client.py`), `HandlerRegistry` (`handlers.py`),
`JobResultCache` (`cache.py`) and `EventBroadcaster` (`broadcast.py`). Published to
**PyPI** as `nodus-gateway` (0.1.0, 0.1.1, 0.1.2, 0.2.0, which made every message a nodus-protocol envelope and added event subscriptions, and 0.2.1 the same day, which shipped `py.typed` and PyPI metadata). The WebSocket transport is the optional
`[websockets]` extra, `websockets>=14.0,<17`.

It is a standalone package in the Nodus ecosystem (Tier 3 in the language repo's
`docs/ecosystem/README.md`):

- It does **not** depend on `nodus-lang`, and it is **not** a registered dependent: the
  language repo's release gate (`C:\dev\Coding Language\tools\nodus_lang_dependents.json`)
  does not run this suite.
- **It requires `nodus-protocol`**, the wire format the server parses every request with
  (`decode`, imported at the top of `server.py`). Through 0.1.1 it was undeclared and
  imported inside the parser's `try`, so without it every request was answered
  `"Parse error: No module named 'nodus_protocol'"` and nothing said a package was
  missing (#5). Keep it a module-level import: a failure inside the request path is
  reported to the client as the client's fault. `C:\dev\nodus-protocol` is that repo.
- `C:\dev\claw` (repo `infinityclaw`) lists it as a dependency but does not import it.

## Running and testing

```powershell
cd C:\dev\nodus-gateway
& "C:/dev/Coding Language/.venv/Scripts/python.exe" -m pytest -q
```

Unlike its siblings, this package is **not installed** in the language repo's `.venv`;
the tests import `nodus_gateway` from this checkout because pytest puts the repo root on
`sys.path` (`tests/__init__.py`). They need `websockets` and `pytest-asyncio` (the `dev`
extra) and `nodus-protocol` (a dependency), all of which that venv has. The venv's
nodus-protocol is the editable checkout at `C:\dev\nodus-protocol`, so a local run
tests against nodus-protocol's `main`, while CI tests against the release on PyPI.

**CI** (`.github/workflows/ci.yml`, since 2026-12-05) runs one job, `test`, on every push
and PR. It installs the `dev` extra and runs pytest on Python 3.11, 3.12 and 3.13, the
versions the classifiers in `pyproject.toml` list, so a new classifier needs a matching
version in the job. It builds the wheel and sdist on 3.11 and runs `twine check`. Then it installs the wheel *without* the `[websockets]`
extra and checks four things: that `nodus_gateway` imports, that `websockets` is
absent, that `GatewayServer.start()` raises an `ImportError` naming the extra, and
that the wheel ships `py.typed`.
`test` is meant to be the required status check on `main`, with branches up to date. If
the job is renamed, the protection rule has to change with it.

`test_client_server_roundtrip` starts a real server on the **fixed port 19999**. If
something else holds that port, it fails for that reason, not for yours.

Ruff is not configured here and `ruff check .` is not clean (unused imports in
`server.py` and the tests). It is not a gate in this repo; do not read its output as a
regression you caused.

## Rules

- **Use `websockets.asyncio.client` / `websockets.asyncio.server`, not the top-level
  `websockets.connect` / `websockets.server.serve`.** That was the 0.1.1 fix (#1, PR #2):
  the legacy entry points are deprecated and break on removal. The extra is capped
  `<17` for the same reason; raising the cap means running the suite against the new
  major.
- **`websockets` stays optional.** Core components must not import it at module level:
  `server.py` uses a `try`/`except ImportError` guard (`_WS_AVAILABLE`) and `client.py`
  imports inside `connect()` (`CONTRIBUTING.md`). Install hints name the extra,
  `nodus-gateway[websockets]`.
- **The code is the API.** Until 2026-12-05 most README examples and the 0.1.0
  CHANGELOG entry described an API that never shipped; both were rewritten against the
  code that day, with every README block run. The real API:
  `GatewayServer(host=, port=, handler_registry=, cache_ttl=, broadcaster=)`, all
  keyword-only, with `register_handler(method, fn)`; handlers are
  `async def h(params, ctx)`; `HandlerRegistry.register(method)` is decorator-only,
  `add(method, fn)` is the imperative form, `methods()` lists them, and there is no
  `unregister`; `JobResultCache.get()` returns a `CacheEntry`, not the result;
  `EventBroadcaster.subscribe(fn, run_id=None)` returns nothing and
  `broadcast(event_type, run_id, payload)` takes three arguments;
  `GatewayClient.subscribe_events(handler)` sets the event handler, and
  `subscribe(run_id=None)` / `unsubscribe(run_id=None)` ask the server for events.
  Run any README block you change.
- **Everything on the wire is a nodus-protocol envelope** (#14). Replies are built by
  `GatewayServer._reply` (`encode(ResponseEnvelope)`, plus the extra `_cached` key),
  events by `EventBroadcaster.broadcast` (`encode(EventEnvelope)`, run id in
  `correlation_id`), and requests by `GatewayClient.send`. Don't hand-build JSON for
  any of them. Every failure reply sets an `error_code`; the README lists them.
- **`events.subscribe` / `events.unsubscribe` are answered by the server itself**
  (`_handle_subscription`), ahead of the handler registry and the idempotency
  cache. `register_handler` refuses those names. Subscriptions are per connection
  (`_EventStream`) and end when it closes.
- Async tests use `asyncio.run()` or `pytest-asyncio`, never
  `asyncio.get_event_loop()` (`CONTRIBUTING.md`). Shared state is guarded with
  `threading.Lock`.

## Version

One place: `pyproject.toml` (`version =`). There is no `__version__` and no test that pins
it. The README's status line names a version too (it went stale at 0.1.1); update it at each release.

## Release

1. `CHANGELOG.md` `[Unreleased]` → `[X.Y.Z] - date`; bump `pyproject.toml`, and add
   the new version's link line at the bottom of the CHANGELOG.
2. Run the suite. PR to `main` and merge it (`main` requires a PR).
3. Clear `dist/` (it holds the 0.1.1 build), then from a clean tree:
   `python -m build` → `python -m twine check dist/*`.
4. `python -m twine upload dist/nodus_gateway-X.Y.Z*` (account-scoped token in
   `~/.pypirc`). **Never write a token into any file in any repo.**
5. Tag `vX.Y.Z` and create the GitHub release **only after** the upload succeeds. No tag
   or GitHub release exists for 0.1.0 or 0.1.1 (their CHANGELOG links point at PyPI);
   v0.1.2 has both.
6. `pip install nodus-gateway==X.Y.Z` in a fresh venv to confirm. PyPI's JSON API and
   simple index lag for minutes after an upload; that is not a failed upload.

## Repo mechanics

- **Default branch is `main`**, and merging requires a PR. Branch, PR, the user merges.
  `fix/websockets-asyncio-api` (local only; origin has no copy) is the 0.1.1 branch, squash-merged as #3; do not
  branch from it.
- Commit with the `Co-Authored-By: Claude <model you are running> <noreply@anthropic.com>`
  trailer.
- A commit or PR body with `fix`/`close`/`resolve` before `#N` closes issue N on merge,
  even after "not". Only use them for issues the change resolves.
- `CHANGELOG.md` entries go in `[Unreleased]` in the same PR as the change.
- `Session Handoff Summary.md` at the root is gitignored: local notes on where work
  stopped, never committed.
- Write files containing backslashes with the editor tools, not shell heredocs.
