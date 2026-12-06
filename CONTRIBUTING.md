# Contributing to nodus-gateway

## Setup

```bash
git clone https://github.com/Masterplanner25/nodus-gateway.git
cd nodus-gateway
pip install -e ".[dev]"
```

The `dev` extra includes `websockets` so transport tests can run.

## Running tests

```bash
pytest tests/ -q
```

## Code style

- Python 3.11+
- `websockets` is an optional dep — core components must not import it at
  module level (use the `try/except` guard pattern in `server.py`)
- `asyncio.run()` for sync test wrappers (not deprecated `get_event_loop()`)
- Thread-safe: use `threading.Lock` for any shared state

## Wire changes

Every message the gateway sends or reads is a
[nodus-protocol](https://github.com/Masterplanner25/nodus-protocol) envelope.
Clients depend on these, so changing any of them is a wire change:

- reply fields and `error_code` values;
- the event format, including the run id in `correlation_id`;
- the built-in `events.subscribe` / `events.unsubscribe` methods and their params.

Build messages with nodus-protocol's `encode`, never by hand. In the PR, say
what a client on the previous release will see. If the change needs a new
envelope field, it belongs in nodus-protocol first; read its README's
"Compatibility" section.

## Submitting changes

`main` is protected. Every change goes through a pull request, including the
maintainer's.

1. Fork the repo, or create a branch from `main`.
2. Add tests for any new behaviour.
3. Add an entry under `## [Unreleased]` in `CHANGELOG.md`, in the same PR.
4. Open a pull request saying what changes and why.
5. CI (`.github/workflows/ci.yml`) runs the `test` job:
   - pytest on Python 3.11, 3.12 and 3.13;
   - builds the wheel and sdist and checks them with `twine check`;
   - installs the wheel without the `[websockets]` extra to check that it stays
     optional.

   The PR can merge only when `test` passes and the branch is up to date with
   `main`. Use "Update branch" on the PR if it falls behind.
