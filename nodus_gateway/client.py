"""GatewayClient — connect to a GatewayServer and exchange messages."""
from __future__ import annotations

import asyncio
import json
import logging
import uuid
from typing import Any, Callable, Optional

logger = logging.getLogger(__name__)


class GatewayClient:
    """Async client for the Nodus Gateway WebSocket server.

    Usage::

        async with GatewayClient("ws://127.0.0.1:18789") as client:
            response = await client.send("agent.run", {"objective": "hello"})
    """

    def __init__(
        self,
        url: str = "ws://127.0.0.1:18789",
        *,
        event_handler: Optional[Callable[[dict[str, Any]], None]] = None,
    ) -> None:
        self._url = url
        self._event_handler = event_handler
        self._ws = None
        self._receiver: Optional[asyncio.Task] = None
        self._pending: dict[str, asyncio.Future] = {}

    async def connect(self) -> None:
        try:
            import websockets.asyncio.client  # noqa: PLC0415
        except ImportError as exc:
            raise ImportError("websockets required. pip install nodus-gateway[websockets]") from exc
        self._ws = await websockets.asyncio.client.connect(self._url)
        # One pending map per connection, so a previous connection's receive
        # loop, ending late, fails only its own requests.
        self._pending = {}
        # Start background receiver. Keep the reference: the event loop holds
        # only weak references to tasks, so an unreferenced one can be
        # garbage-collected mid-run.
        self._receiver = asyncio.create_task(self._receive_loop(self._ws, self._pending))
        logger.info("[GatewayClient] connected to %s", self._url)

    async def disconnect(self) -> None:
        if self._ws is not None:
            await self._ws.close()
            self._ws = None

    async def send(
        self,
        method: str,
        params: dict[str, Any],
        *,
        idempotency_key: Optional[str] = None,
    ) -> dict[str, Any]:
        """Send a request and wait for the response.

        Returns the response dict (``{"id", "ok", "result"/"error"}``).

        Raises:
            RuntimeError:     Not connected.
            ConnectionError:  The connection is closed, or closes before the
                              response arrives.
            TimeoutError:     No response within 30 seconds.
        """
        if self._ws is None:
            raise RuntimeError("Not connected. Call connect() first.")
        if self._receiver is not None and self._receiver.done():
            # Nothing would ever resolve the response (#13).
            raise ConnectionError("Connection closed")

        req_id = str(uuid.uuid4())
        idem = idempotency_key or req_id
        message = json.dumps({
            "_type": "request",
            "id": req_id,
            "method": method,
            "params": params,
            "idempotency_key": idem,
            "protocol_version": "1.0",
        })

        future: asyncio.Future = asyncio.get_running_loop().create_future()
        pending = self._pending
        pending[req_id] = future
        try:
            try:
                await self._ws.send(message)
            except Exception as exc:
                raise ConnectionError("Connection closed") from exc
            return await asyncio.wait_for(future, timeout=30.0)
        finally:
            # On a timeout or a failed send nothing else removes it.
            pending.pop(req_id, None)

    def subscribe_events(self, handler: Callable[[dict[str, Any]], None]) -> None:
        """Register *handler* for server-pushed events."""
        self._event_handler = handler

    async def _receive_loop(self, ws, pending: dict[str, asyncio.Future]) -> None:
        try:
            async for raw in ws:
                try:
                    msg = json.loads(raw)
                except json.JSONDecodeError:
                    continue
                if not isinstance(msg, dict):
                    # `msg.get` below would raise and end the loop.
                    continue

                # Route to pending request or event handler
                req_id = msg.get("id")
                if req_id and req_id in pending:
                    future = pending.pop(req_id)
                    if not future.done():
                        future.set_result(msg)
                elif self._event_handler is not None:
                    try:
                        self._event_handler(msg)
                    except Exception:
                        pass
        except Exception as exc:
            logger.debug("[GatewayClient] receive loop ended: %s", exc)
        finally:
            # However the loop ends: an error, or a normal close, where
            # `async for` just stops (#13). Nothing will answer these now.
            for future in pending.values():
                if not future.done():
                    future.set_exception(ConnectionError("Connection closed"))
            pending.clear()

    async def __aenter__(self) -> "GatewayClient":
        await self.connect()
        return self

    async def __aexit__(self, *args: Any) -> None:
        await self.disconnect()
