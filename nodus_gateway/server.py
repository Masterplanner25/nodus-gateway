"""GatewayServer — WebSocket coordination hub."""
from __future__ import annotations

import asyncio
import json
import logging
from typing import Any, Optional

# Required (#5). This was imported inside the request parser's `try`, whose
# `except Exception` answered every request with "Parse error: No module named
# 'nodus_protocol'" when the package was absent, and it was not declared as a
# dependency. A missing dependency now fails at import, where it belongs.
from nodus_protocol import decode

from .broadcast import EventBroadcaster
from .cache import JobResultCache
from .handlers import HandlerRegistry

try:
    import websockets  # noqa: F401
    _WS_AVAILABLE = True
except ImportError:
    _WS_AVAILABLE = False

logger = logging.getLogger(__name__)


class GatewayServer:
    """WebSocket coordination hub for Nodus components.

    All agents, channels, and tools connect here to exchange typed
    ``RequestEnvelope`` / ``ResponseEnvelope`` / ``EventEnvelope`` messages.

    Args:
        host:            Bind host (default: ``"127.0.0.1"``).
        port:            Bind port (default: 18789).
        handler_registry: Pre-configured handler registry.
        cache_ttl:       Job result cache TTL in seconds.
        broadcaster:     Optional EventBroadcaster for live event streaming.
    """

    def __init__(
        self,
        *,
        host: str = "127.0.0.1",
        port: int = 18789,
        handler_registry: Optional[HandlerRegistry] = None,
        cache_ttl: float = 30.0,
        broadcaster: Optional[EventBroadcaster] = None,
    ) -> None:
        self._host = host
        self._port = port
        self._handlers = handler_registry or HandlerRegistry()
        self._cache = JobResultCache(ttl_seconds=cache_ttl)
        self._broadcaster = broadcaster or EventBroadcaster()
        self._server = None
        self._clients: set = set()
        # idempotency key -> outcome of the handler run now executing for it,
        # as (ok, result-or-error-text). Touched only on the server's event loop.
        self._in_flight: dict[str, asyncio.Future] = {}

    def register_handler(self, method: str, fn) -> None:
        """Register an async handler for *method*."""
        self._handlers.add(method, fn)

    @property
    def broadcaster(self) -> EventBroadcaster:
        return self._broadcaster

    @property
    def cache(self) -> JobResultCache:
        return self._cache

    async def handle_connection(self, websocket) -> None:
        """Handle one WebSocket connection."""
        self._clients.add(websocket)
        try:
            async for raw_message in websocket:
                response = await self._handle_message(raw_message)
                await websocket.send(json.dumps(response))
        except Exception as exc:
            logger.debug("[GatewayServer] connection error: %s", exc)
        finally:
            self._clients.discard(websocket)

    async def _handle_message(self, raw: str) -> dict[str, Any]:
        try:
            request = decode(raw)
        except Exception as exc:
            return {"id": "unknown", "ok": False, "error": f"Parse error: {exc}"}

        idem_key = getattr(request, "idempotency_key", None) or request.id

        while True:
            # Only successes are cached (#9): a retry after a failure is the
            # normal reason to reuse a key, so it must reach the handler again.
            cached = self._cache.get(idem_key)
            if cached is not None:
                return {
                    "id": request.id,
                    "ok": cached.ok,
                    "result": cached.result,
                    "_cached": True,
                }

            # A request whose key is already running waits for that run and
            # shares its outcome instead of running the handler again (#10).
            running = self._in_flight.get(idem_key)
            if running is None:
                break
            try:
                ok, value = await asyncio.shield(running)
            except asyncio.CancelledError:
                if running.cancelled():
                    # The run was abandoned, not this request: look again,
                    # and run the handler here if nobody else has.
                    continue
                raise
            reply: dict[str, Any] = {"id": request.id, "ok": ok, "_cached": True}
            reply["result" if ok else "error"] = value
            return reply

        handler = self._handlers.get(request.method)
        if handler is None:
            return {
                "id": request.id,
                "ok": False,
                "error": f"Unknown method: {request.method!r}",
            }

        run: asyncio.Future = asyncio.get_running_loop().create_future()
        self._in_flight[idem_key] = run
        try:
            ctx = {"server": self, "request": request}
            handler_result = await handler(request.params, ctx)
        except Exception as exc:
            logger.warning("[GatewayServer] handler error for %r: %s", request.method, exc)
            run.set_result((False, str(exc)))
            return {"id": request.id, "ok": False, "error": str(exc)}
        else:
            self._cache.set(idem_key, handler_result, ok=True)
            run.set_result((True, handler_result))
            return {"id": request.id, "ok": True, "result": handler_result}
        finally:
            if not run.done():
                # Cancelled (or a BaseException) before an outcome: waiters
                # retry rather than inherit it.
                run.cancel()
            if self._in_flight.get(idem_key) is run:
                del self._in_flight[idem_key]

    async def start(self) -> None:
        """Start the WebSocket server (non-blocking — returns when server is ready)."""
        if not _WS_AVAILABLE:
            raise ImportError(
                "websockets package required. Install with: pip install nodus-gateway[websockets]"
            )
        import websockets.asyncio.server  # noqa: PLC0415
        self._server = await websockets.asyncio.server.serve(
            self.handle_connection,
            self._host,
            self._port,
        )
        logger.info("[GatewayServer] listening on ws://%s:%d", self._host, self._port)

    async def stop(self) -> None:
        """Shut down the WebSocket server gracefully."""
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
            self._server = None
            logger.info("[GatewayServer] stopped")

    @property
    def client_count(self) -> int:
        return len(self._clients)
