# nodus-gateway — Claude instructions

## What this is, and where it sits

A WebSocket coordination hub: `GatewayServer` (handler dispatch plus an idempotency
cache, `server.py`), `GatewayClient` (`client.py`), `HandlerRegistry` (`handlers.py`),
`JobResultCache` (`cache.py`) and `EventBroadcaster` (`broadcast.py`). Published to
**PyPI** as `nodus-gateway` (0.1.0 and 0.1.1). The WebSocket transport is the optional
`[websockets]` extra, `websockets>=14.0,<17`.

It is a standalone package in the Nodus ecosystem (Tier 3 in the language repo's
`docs/ecosystem/README.md`):

- It does **not** depend on `nodus-lang`, and it is **not** a registered dependent: the
  language repo's release gate (`C:\dev\Coding Language\tools\nodus_lang_dependents.json`)
  does not run this suite.
- **It needs `nodus-protocol` at runtime but does not declare it.** `GatewayServer.
  _handle_message` does `from nodus_protocol import decode` inside a `try` whose
  `except Exception` turns any failure into a `"Parse error: ..."` response. Without
  nodus-protocol installed, every message gets `{"ok": False, "error": "Parse error:
  ..."}` and nothing says why (checked 2026-12-05 by hiding the module). The published
  0.1.1 metadata has no `nodus-protocol` requirement. The language repo's
  `docs/ecosystem/PACKAGE_QUICK_REF.md` and this repo's `llms.txt` do say it is
  required. `C:\dev\nodus-protocol` is the wire format this server parses.
- `C:\dev\claw` (repo `infinityclaw`) lists it as a dependency but does not import it.

## Running and testing

```powershell
cd C:\dev\nodus-gateway
& "C:/dev/Coding Language/.venv/Scripts/python.exe" -m pytest -q
```

Unlike its siblings, this package is **not installed** in the language repo's `.venv`;
the tests import `nodus_gateway` from this checkout because pytest puts the repo root on
`sys.path` (`tests/__init__.py`). They need `websockets` and `pytest-asyncio` (the `dev`
extra) and `nodus-protocol`, all of which that venv has. **There is no CI in this repo**
(no `.github/workflows/`): a local run is the only check before merge.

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
- **The code is the API; the README and the 0.1.0 CHANGELOG entry are not.** Checked
  2026-12-05, most README examples fail against the code. The real API:
  `GatewayServer(host=, port=, handler_registry=, cache_ttl=, broadcaster=)`, all
  keyword-only, with `register_handler(method, fn)`; handlers are
  `async def h(params, ctx)`; `HandlerRegistry.register(method)` is decorator-only,
  `add(method, fn)` is the imperative form, `methods()` lists them, and there is no
  `unregister`; `JobResultCache.get()` returns a `CacheEntry`, not the result;
  `EventBroadcaster.subscribe(fn, run_id=None)` returns nothing and
  `broadcast(event_type, run_id, payload)` takes three arguments;
  `GatewayClient.subscribe_events()`, not `subscribe()`. The README status line also
  still says v0.1.0.
- Async tests use `asyncio.run()` or `pytest-asyncio`, never
  `asyncio.get_event_loop()` (`CONTRIBUTING.md`). Shared state is guarded with
  `threading.Lock`.
- `llms.txt` still says "v0.1.0 — prepared, not yet published". 0.1.0 and 0.1.1 are
  published.

## Version

One place: `pyproject.toml` (`version =`). There is no `__version__` and no test that pins
it. The README's status line names a version too, and it went stale at 0.1.1.

## Release

1. `CHANGELOG.md` `[Unreleased]` → `[X.Y.Z] - date`; bump `pyproject.toml`. The
   CHANGELOG has no link line for `[0.1.1]`; add the new version's.
2. Run the suite. PR to `main` and merge it (`main` requires a PR).
3. Clear `dist/` (it holds the 0.1.1 build), then from a clean tree:
   `python -m build` → `python -m twine check dist/*`.
4. `python -m twine upload dist/nodus_gateway-X.Y.Z*` (account-scoped token in
   `~/.pypirc`). **Never write a token into any file in any repo.**
5. Tag `vX.Y.Z` and create the GitHub release **only after** the upload succeeds. No tag
   or GitHub release exists for 0.1.0 or 0.1.1, although the CHANGELOG links to one.
6. `pip install nodus-gateway==X.Y.Z` in a fresh venv to confirm. PyPI's JSON API and
   simple index lag for minutes after an upload; that is not a failed upload.

## Repo mechanics

- **Default branch is `main`**, and merging requires a PR. Branch, PR, the user merges.
  `fix/websockets-asyncio-api` (local and on origin) is the merged 0.1.1 branch; do not
  branch from it.
- Commit with the `Co-Authored-By: Claude <model you are running> <noreply@anthropic.com>`
  trailer.
- A commit or PR body with `fix`/`close`/`resolve` before `#N` closes issue N on merge,
  even after "not". Only use them for issues the change resolves.
- `CHANGELOG.md` entries go in `[Unreleased]` in the same PR as the change.
- `Session Handoff Summary.md` at the root is gitignored: local notes on where work
  stopped, never committed.
- Write files containing backslashes with the editor tools, not shell heredocs.
