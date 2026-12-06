"""nodus-protocol is a declared dependency, and its absence is not a client error (#5).

The server imported `nodus_protocol.decode` inside the request parser's
`try`, and the package was not declared. On a plain install every request
was answered "Parse error: No module named 'nodus_protocol'", and nothing
said a dependency was missing.
"""
import json
import pathlib
import re
import subprocess
import sys
import textwrap

import pytest

from nodus_gateway import GatewayServer

ROOT = pathlib.Path(__file__).resolve().parent.parent


# closes: #5
def test_nodus_protocol_is_a_declared_dependency():
    text = (ROOT / "pyproject.toml").read_text(encoding="utf-8")
    block = re.search(r"^dependencies = \[(.*?)\]", text, re.MULTILINE | re.DOTALL)
    assert block, "pyproject.toml has no top-level dependencies list"
    assert any(d.startswith("nodus-protocol") for d in re.findall(r'"([^"]+)"', block.group(1)))


# closes: #5
def test_without_nodus_protocol_the_import_fails_instead_of_every_request():
    """Hide nodus_protocol and import the package in a fresh interpreter.

    Unfixed, the import succeeded and a well-formed request came back as a
    parse error.
    """
    script = textwrap.dedent(
        """
        import asyncio, json, sys

        class _Hide:
            def find_spec(self, name, path=None, target=None):
                if name == "nodus_protocol" or name.startswith("nodus_protocol."):
                    raise ModuleNotFoundError(f"No module named {name!r}", name=name)
                return None

        sys.meta_path.insert(0, _Hide())
        try:
            import nodus_gateway
        except ImportError as exc:
            print("REFUSED", exc.name)
        else:
            server = nodus_gateway.GatewayServer()
            async def echo(params, ctx):
                return params
            server.register_handler("echo", echo)
            raw = json.dumps({"_type": "request", "id": "r1", "method": "echo",
                              "params": {}, "idempotency_key": "k1",
                              "protocol_version": "1.0"})
            print("IMPORTED;", asyncio.run(server._handle_message(raw)))
        """
    )
    out = subprocess.run(
        [sys.executable, "-c", script], cwd=ROOT, capture_output=True, text=True, timeout=60,
    )
    assert out.stdout.strip() == "REFUSED nodus_protocol", out.stdout + out.stderr


@pytest.mark.asyncio
async def test_a_malformed_request_is_still_a_parse_error():
    response = await GatewayServer()._handle_message("{not json")
    assert response["ok"] is False
    assert response["error"].startswith("Parse error:")


@pytest.mark.asyncio
async def test_a_wellformed_request_parses():
    server = GatewayServer()

    async def echo(params, ctx):
        return params

    server.register_handler("echo", echo)
    raw = json.dumps({"_type": "request", "id": "r1", "method": "echo", "params": {"a": 1},
                      "idempotency_key": "k1", "protocol_version": "1.0"})
    reply = await server._handle_message(raw)
    assert (reply["_type"], reply["id"], reply["ok"], reply["result"]) == ("response", "r1", True, {"a": 1})
