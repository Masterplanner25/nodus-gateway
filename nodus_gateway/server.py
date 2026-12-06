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
from nodus_protocol import RequestEnvelope, ResponseEnvelope, decode, encode

from .broadcast import EventBroadcaster
from .cache import JobResultCache
from .handlers import HandlerRegistry

try:
    import websockets  # noqa: F401
    _WS_AVAILABLE = True
except ImportError:
    _WS_AVAILABLE = False

logger = logging.getLogger(__name__)

# Methods the server answers itself, ahead of the handler registry (#11).
SUBSCRIBE_METHOD = "events.subscribe"
UNSUBSCRIBE_METHOD = "events.unsubscribe"
BUILTIN_METHODS = frozenset({SUBSCRIBE_METHOD, UNSUBSCRIBE_METHOD})

# How long stop() lets running requests finish before cancelling them (#18).
STOP_TIMEOUT = 5.0

# Events queued for one slow connection before new ones are dropped.
EVENT_QUEUE_SIZE = 1000


class _EventStream:
    """Forwards broadcaster events to one connection (#11).

    ``subscriber`` is what is registered with the :class:`EventBroadcaster`. It
    may be called from any thread, so it only hands the message to the
    server's event loop; one sender task per connection writes them out in
    order.
    """

    def __init__(self, websocket, loop: asyncio.AbstractEventLoop) -> None:
        self._websocket = websocket
        self._loop = loop
        self._queue: asyncio.Queue[str] = asyncio.Queue(maxsize=EVENT_QUEUE_SIZE)
        self._sender: Optional[asyncio.Task] = None
        self.run_ids: set[Optional[str]] = set()
        # One callable, so the broadcaster can tell it is the same subscriber
        # under several run ids, and unsubscribe can find it.
        self.subscriber = self._forward

    def _forward(self, message: str) -> None:
        try:
            self._loop.call_soon_threadsafe(self._enqueue, message)
        except RuntimeError:
            pass  # the loop has closed: the connection is gone

    def _enqueue(self, message: str) -> None:
        if self._sender is None:
            self._sender = self._loop.create_task(self._send_events())
        try:
            self._queue.put_nowait(message)
        except asyncio.QueueFull:
            logger.warning("[GatewayServer] event queue full for a client; event dropped")

    async def _send_events(self) -> None:
        try:
            while True:
                await self._websocket.send(await self._queue.get())
        except Exception as exc:
            logger.debug("[GatewayServer] event stream ended: %s", exc)

    def close(self) -> None:
        if self._sender is not None:
            self._sender.cancel()


class GatewayServer:
    """WebSocket coordination hub for Nodus components.

    Requests arrive as nodus-protocol ``RequestEnvelope`` messages and are
    answered with ``ResponseEnvelope`` messages; events a client subscribes to
    (``events.subscribe``) arrive as ``EventEnvelope`` messages.

    Args:
        host:            Bind host (default: ``"127.0.0.1"``).
        port:            Bind port (default: 18789).
        handler_registry: Pre-configured handler registry.
        cache_ttl:       Job result cache TTL in seconds.
        broadcaster:     EventBroadcaster whose events subscribed clients receive.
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
        # as (ok, result-or-error-text, error_code). Touched only on the
        # server's event loop.
        self._in_flight: dict[str, asyncio.Future] = {}
        # One task per request being handled and answered, so stop() can wait
        # for them and then cancel the rest (#18).
        self._requests: set[asyncio.Task] = set()
        self._stopping = False

    def register_handler(self, method: str, fn) -> None:
        """Register an async handler for *method*.

        ``events.subscribe`` and ``events.unsubscribe`` are answered by the
        server itself and cannot be registered.
        """
        if method in BUILTIN_METHODS:
            raise ValueError(f"{method!r} is a built-in gateway method")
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
        stream = _EventStream(websocket, asyncio.get_running_loop())
        try:
            async for raw_message in websocket:
                # Still one request at a time per connection, in order. The task
                # exists so stop() can cancel a handler that does not finish.
                task = asyncio.create_task(self._serve(websocket, raw_message, stream))
                self._requests.add(task)
                task.add_done_callback(self._requests.discard)
                try:
                    await task
                except asyncio.CancelledError:
                    if task.cancelled() and not asyncio.current_task().cancelling():
                        break   # stop() cancelled the request; the connection is closing
                    raise
        except Exception as exc:
            logger.debug("[GatewayServer] connection error: %s", exc)
        finally:
            for run_id in stream.run_ids:
                self._broadcaster.unsubscribe(stream.subscriber, run_id=run_id)
            stream.close()
            self._clients.discard(websocket)

    async def _serve(self, websocket, raw: str, stream: _EventStream) -> None:
        response = await self._handle_message(raw, stream)
        await websocket.send(json.dumps(response))

    @staticmethod
    def _reply(
        request_id: str,
        *,
        ok: bool,
        result: Any = None,
        error: Optional[str] = None,
        error_code: Optional[str] = None,
        trace_id: Optional[str] = None,
        cached: bool = False,
    ) -> dict[str, Any]:
        """A ``ResponseEnvelope`` as the JSON object sent on the wire (#14).

        ``_cached`` is not an envelope field; it is added for clients that read
        the JSON, and ``decode`` drops it.
        """
        reply = json.loads(encode(ResponseEnvelope(
            id=request_id, ok=ok, result=result, error=error,
            error_code=error_code, trace_id=trace_id,
        )))
        if cached:
            reply["_cached"] = True
        return reply

    @staticmethod
    def _readable_id(raw: Any) -> str:
        """The request's ``id`` if one can be read from *raw*, so a client can
        match the error to its request; otherwise ``"unknown"``."""
        try:
            data = json.loads(raw)
        except (TypeError, ValueError):
            return "unknown"
        if isinstance(data, dict) and isinstance(data.get("id"), str):
            return data["id"]
        return "unknown"

    async def _handle_message(
        self, raw: str, stream: Optional[_EventStream] = None
    ) -> dict[str, Any]:
        if self._stopping:
            return self._reply(
                self._readable_id(raw), ok=False,
                error="Server is shutting down", error_code="unavailable",
            )
        try:
            request = decode(raw)
        except Exception as exc:
            return self._reply(
                self._readable_id(raw), ok=False,
                error=f"Parse error: {exc}", error_code="parse_error",
            )
        if not isinstance(request, RequestEnvelope):
            return self._reply(
                self._readable_id(raw), ok=False,
                error=f"Expected a request, got a {type(request).__name__}",
                error_code="invalid_request",
            )

        trace_id = request.trace_id

        if request.method in BUILTIN_METHODS:
            return self._handle_subscription(request, stream)

        idem_key = request.idempotency_key or request.id

        while True:
            # Only successes are cached (#9): a retry after a failure is the
            # normal reason to reuse a key, so it must reach the handler again.
            cached = self._cache.get(idem_key)
            if cached is not None:
                return self._reply(
                    request.id, ok=cached.ok, result=cached.result,
                    trace_id=trace_id, cached=True,
                )

            # A request whose key is already running waits for that run and
            # shares its outcome instead of running the handler again (#10).
            running = self._in_flight.get(idem_key)
            if running is None:
                break
            try:
                ok, value, error_code = await asyncio.shield(running)
            except asyncio.CancelledError:
                if running.cancelled() and not asyncio.current_task().cancelling():
                    # The run was abandoned, not this request: look again,
                    # and run the handler here if nobody else has. If this
                    # request is being cancelled too (stop() cancels every
                    # request at once), it must not swallow that.
                    continue
                raise
            if ok:
                return self._reply(request.id, ok=True, result=value,
                                   trace_id=trace_id, cached=True)
            return self._reply(request.id, ok=False, error=value, error_code=error_code,
                               trace_id=trace_id, cached=True)

        handler = self._handlers.get(request.method)
        if handler is None:
            return self._reply(
                request.id, ok=False,
                error=f"Unknown method: {request.method!r}",
                error_code="method_not_found", trace_id=trace_id,
            )

        run: asyncio.Future = asyncio.get_running_loop().create_future()
        self._in_flight[idem_key] = run
        try:
            ctx = {"server": self, "request": request}
            try:
                handler_result = await handler(request.params, ctx)
                reply = self._reply(request.id, ok=True, result=handler_result,
                                    trace_id=trace_id)
            except Exception as exc:
                logger.warning("[GatewayServer] handler error for %r: %s", request.method, exc)
                run.set_result((False, str(exc), "handler_error"))
                return self._reply(request.id, ok=False, error=str(exc),
                                   error_code="handler_error", trace_id=trace_id)
            self._cache.set(idem_key, handler_result, ok=True)
            run.set_result((True, handler_result, None))
            return reply
        finally:
            if not run.done():
                # Cancelled (or a BaseException) before an outcome: waiters
                # retry rather than inherit it.
                run.cancel()
            if self._in_flight.get(idem_key) is run:
                del self._in_flight[idem_key]

    def _handle_subscription(
        self, request: RequestEnvelope, stream: Optional[_EventStream]
    ) -> dict[str, Any]:
        """Answer ``events.subscribe`` / ``events.unsubscribe`` (#11).

        Params: ``{"run_id": "<id>"}`` for one run's events, or no ``run_id``
        (or ``null``) for every event. Neither is cached: a subscription
        belongs to the connection that asked for it.
        """
        def error(text: str, code: str) -> dict[str, Any]:
            return self._reply(request.id, ok=False, error=text, error_code=code,
                               trace_id=request.trace_id)

        if stream is None:
            return error(f"{request.method} needs a WebSocket connection", "unsupported")
        params = request.params if isinstance(request.params, dict) else None
        if params is None:
            return error("params must be an object", "invalid_params")
        run_id = params.get("run_id")
        if run_id is not None and not isinstance(run_id, str):
            return error("run_id must be a string or null", "invalid_params")

        if request.method == SUBSCRIBE_METHOD:
            if run_id not in stream.run_ids:
                self._broadcaster.subscribe(stream.subscriber, run_id=run_id)
                stream.run_ids.add(run_id)
        else:
            if run_id in stream.run_ids:
                self._broadcaster.unsubscribe(stream.subscriber, run_id=run_id)
                stream.run_ids.discard(run_id)
        return self._reply(request.id, ok=True, result={"run_id": run_id},
                           trace_id=request.trace_id)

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

    async def stop(self, timeout: Optional[float] = STOP_TIMEOUT) -> None:
        """Shut down the WebSocket server.

        Requests already running get *timeout* seconds (default 5) to finish
        and send their replies; ``None`` waits for them however long they
        take. Requests arriving meanwhile are answered ``unavailable``. Then
        the rest are cancelled (their handlers get ``CancelledError``), and the
        connections are closed with code 1001.

        Through 0.1.2 this waited for every running handler with no limit, so a
        handler that never finished kept it from returning (#18). A handler
        that catches ``CancelledError`` and carries on still holds it up.

        Don't ``await`` this from inside a handler: closing that handler's
        connection waits for the handler, which is waiting here. Schedule it
        with ``asyncio.create_task`` instead.
        """
        if self._server is None:
            return
        self._stopping = True
        try:
            running = {t for t in self._requests if t is not asyncio.current_task()}
            if running:
                _, unfinished = await asyncio.wait(running, timeout=timeout)
                if unfinished:
                    logger.warning(
                        "[GatewayServer] cancelling %d request(s) still running at stop()",
                        len(unfinished),
                    )
                    for task in unfinished:
                        task.cancel()
                    await asyncio.wait(unfinished)
            self._server.close()
            await self._server.wait_closed()
        finally:
            self._server = None
            self._stopping = False
        logger.info("[GatewayServer] stopped")

    @property
    def client_count(self) -> int:
        return len(self._clients)
