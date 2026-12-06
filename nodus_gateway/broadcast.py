"""Broadcast execution events to subscribed gateway clients."""
from __future__ import annotations

import logging
import threading
from typing import Any, Callable, Optional

from nodus_protocol import EventEnvelope, encode

logger = logging.getLogger(__name__)

# Receives each event as the JSON a WebSocket client gets: an encoded
# nodus-protocol EventEnvelope (#14).
BroadcastSubscriber = Callable[[str], None]


class EventBroadcaster:
    """Distribute execution events to subscribed WebSocket clients.

    Clients subscribe by run_id or globally (run_id=None = all events).
    Thread-safe; designed for use with a WebSocket server.
    """

    def __init__(self) -> None:
        self._subscribers: dict[Optional[str], list[BroadcastSubscriber]] = {}
        self._lock = threading.Lock()

    def subscribe(self, subscriber: BroadcastSubscriber, run_id: Optional[str] = None) -> None:
        """Register *subscriber* for events from *run_id* (or all runs if None)."""
        with self._lock:
            if run_id not in self._subscribers:
                self._subscribers[run_id] = []
            self._subscribers[run_id].append(subscriber)

    def unsubscribe(self, subscriber: BroadcastSubscriber, run_id: Optional[str] = None) -> None:
        with self._lock:
            listeners = self._subscribers.get(run_id, [])
            try:
                listeners.remove(subscriber)
            except ValueError:
                pass

    def broadcast(self, event_type: str, run_id: Optional[str], payload: dict[str, Any]) -> int:
        """Emit an event to all relevant subscribers.

        Sends to:
        - subscribers registered for *run_id* specifically
        - global subscribers (registered with run_id=None)

        An event with ``run_id=None`` belongs to no run and reaches only the
        global subscribers. A subscriber registered both for the run and
        globally is called once.

        Each subscriber receives ``encode(EventEnvelope(...))``: ``_type``
        ``"event"``, *event_type*, *payload*, a UTC ``timestamp``, and the
        run id as ``correlation_id``.

        Returns the number of subscribers notified.
        """
        message = encode(EventEnvelope(
            event_type=event_type,
            payload=payload,
            correlation_id=run_id,
        ))

        with self._lock:
            # Global subscribers live under the key None, so for an event with
            # no run_id the run's list *is* the global list: add it once (#12).
            targets = list(self._subscribers.get(run_id, [])) if run_id is not None else []
            targets += list(self._subscribers.get(None, []))
        # Once per subscriber, even if it is registered under both keys. By
        # equality, so a bound method obtained twice still counts as one.
        unique: list[BroadcastSubscriber] = []
        for sub in targets:
            if sub not in unique:
                unique.append(sub)
        targets = unique

        notified = 0
        for sub in targets:
            try:
                sub(message)
                notified += 1
            except Exception as exc:
                logger.debug("[EventBroadcaster] subscriber error: %s", exc)

        return notified

    def subscriber_count(self, run_id: Optional[str] = None) -> int:
        with self._lock:
            return len(self._subscribers.get(run_id, []))
