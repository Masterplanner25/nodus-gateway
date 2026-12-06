"""GatewayClient — connect to a GatewayServer and exchange messages."""
from __future__ import annotations

import asyncio
import json
import logging
import uuid
from typing import Any, Callable, Optional

from nodus_protocol import RequestEnvelope, encode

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

        Returns the response as a dict: the JSON of a nodus-protocol
        ``ResponseEnvelope`` (``_type``, ``id``, ``ok``, ``result``, ``error``,
        ``error_code``, ``trace_id``, ``duration_ms``), plus ``"_cached": True``
        when the server replayed a stored or shared outcome.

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
        # protocol_version defaults to nodus-protocol's PROTOCOL_VERSION, and
        # idempotency_key to the id (#14).
        message = encode(RequestEnvelope(
            id=req_id, method=method, params=params, idempotency_key=idempotency_key,
        ))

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
        """Register *handler* for server-pushed events.

        It receives each event as a dict, the JSON of a nodus-protocol
        ``EventEnvelope``. Events arrive only after :meth:`subscribe`.
        """
        self._event_handler = handler

    async def subscribe(self, run_id: Optional[str] = None) -> dict[str, Any]:
        """Ask the server for one run's events, or for every event if *run_id*
        is None (#11). Returns the server's reply; subscribing twice is
        harmless."""
        return await self.send("events.subscribe", {"run_id": run_id})

    async def unsubscribe(self, run_id: Optional[str] = None) -> dict[str, Any]:
        """Undo :meth:`subscribe` for the same *run_id*."""
        return await self.send("events.unsubscribe", {"run_id": run_id})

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

                # Route on the envelope type (#14): events to the handler,
                # responses to the request waiting for them. A response is
                # matched by id alone, so replies from a gateway older than
                # 0.2.0, which carry no _type, still resolve.
                if msg.get("_type") == "event":
                    if self._event_handler is not None:
                        try:
                            self._event_handler(msg)
                        except Exception as exc:
                            logger.debug("[GatewayClient] event handler error: %s", exc)
                    continue
                req_id = msg.get("id")
                if isinstance(req_id, str) and req_id in pending:
                    future = pending.pop(req_id)
                    if not future.done():
                        future.set_result(msg)
                else:
                    logger.debug("[GatewayClient] unmatched message dropped: %.200s", raw)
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
