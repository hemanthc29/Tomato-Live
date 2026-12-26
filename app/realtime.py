"""In-process async pub/sub hub powering SSE and WebSocket live order tracking."""

from __future__ import annotations

import asyncio
import json
import threading
import time
from collections import deque
from typing import Any


class RealtimeHub:
    """
    Lightweight fan-out hub with an O(1) rider -> active orders reverse index.

    When a rider sends a 5-second location ping, we check `get_orders_for_rider(rider_id)`
    in O(1) memory without querying SQLite when the rider is idle.
    """

    def __init__(self, max_recent_events: int = 120) -> None:
        self._lock = threading.RLock()
        self._order_subscribers: dict[str, set[asyncio.Queue[dict[str, Any]]]] = {}
        self._rider_to_orders: dict[str, set[str]] = {}
        self._recent_events: deque[dict[str, Any]] = deque(maxlen=max_recent_events)
        self._loop: asyncio.AbstractEventLoop | None = None
        self.total_events_published = 0

    def bind_loop(self, loop: asyncio.AbstractEventLoop) -> None:
        self._loop = loop

    def subscribe_order(self, order_id: str) -> asyncio.Queue[dict[str, Any]]:
        queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=100)
        with self._lock:
            self._order_subscribers.setdefault(order_id, set()).add(queue)
        return queue

    def unsubscribe_order(self, order_id: str, queue: asyncio.Queue[dict[str, Any]]) -> None:
        with self._lock:
            subs = self._order_subscribers.get(order_id)
            if subs:
                subs.discard(queue)
                if not subs:
                    del self._order_subscribers[order_id]

    def link_rider_order(self, rider_id: str, order_id: str) -> None:
        with self._lock:
            self._rider_to_orders.setdefault(rider_id, set()).add(order_id)

    def unlink_rider_order(self, rider_id: str, order_id: str) -> None:
        with self._lock:
            orders = self._rider_to_orders.get(rider_id)
            if orders:
                orders.discard(order_id)
                if not orders:
                    del self._rider_to_orders[rider_id]

    def get_orders_for_rider(self, rider_id: str) -> list[str]:
        with self._lock:
            return list(self._rider_to_orders.get(rider_id, ()))

    def _enqueue(self, queue: asyncio.Queue[dict[str, Any]], message: dict[str, Any]) -> None:
        if queue.full():
            try:
                queue.get_nowait()
            except asyncio.QueueEmpty:
                pass
        try:
            queue.put_nowait(message)
        except asyncio.QueueFull:
            pass

    def publish_order_event(self, order_id: str, event_type: str, data: dict[str, Any]) -> dict[str, Any]:
        message = {
            "event": event_type,
            "order_id": order_id,
            "timestamp": time.time(),
            "data": data,
        }
        with self._lock:
            self.total_events_published += 1
            self._recent_events.append(message)
            subscribers = list(self._order_subscribers.get(order_id, ()))
            loop = self._loop

        if subscribers:
            for queue in subscribers:
                if loop is not None and loop.is_running():
                    try:
                        running = asyncio.get_running_loop()
                    except RuntimeError:
                        running = None
                    if running is loop:
                        self._enqueue(queue, message)
                    else:
                        loop.call_soon_threadsafe(self._enqueue, queue, message)
                else:
                    self._enqueue(queue, message)
        return message

    def recent_events(self, limit: int = 30) -> list[dict[str, Any]]:
        with self._lock:
            items = list(self._recent_events)
        return items[-limit:]

    def stats(self) -> dict[str, Any]:
        with self._lock:
            return {
                "tracked_orders": len(self._order_subscribers),
                "active_subscribers": sum(len(q) for q in self._order_subscribers.values()),
                "active_rider_links": sum(len(v) for v in self._rider_to_orders.values()),
                "total_events_published": self.total_events_published,
            }


def format_sse(event: str, data: dict[str, Any], event_id: str | None = None) -> str:
    lines: list[str] = []
    if event_id is not None:
        lines.append(f"id: {event_id}")
    lines.append(f"event: {event}")
    lines.append(f"data: {json.dumps(data, separators=(',', ':'))}")
    return "\n".join(lines) + "\n\n"
