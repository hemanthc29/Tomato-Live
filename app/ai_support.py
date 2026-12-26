"""Grounded tool-calling AI support assistant and ops delay reason classifier (M7)."""

from __future__ import annotations

import json
import re
import time
from typing import Any

from app.config import Settings
from app.db import Database
from app.errors import AppError
from app.geo import RiderGeoIndex, haversine_km


def _format_duration(seconds: float | None) -> str:
    if seconds is None:
        return "unavailable"
    secs = max(0, int(round(seconds)))
    if secs < 60:
        return f"{secs}s"
    mins, rem = divmod(secs, 60)
    if rem == 0:
        return f"{mins}m"
    return f"{mins}m {rem}s"


def classify_delay_reason(
    order: dict[str, Any],
    events: list[dict[str, Any]],
    offers: list[dict[str, Any]],
    rider_location: dict[str, Any] | None,
    now: float | None = None,
) -> tuple[str, str]:
    """Deterministic ops delay classifier grounded purely in real order timestamps & dispatch telemetry."""
    current = time.time() if now is None else now
    status = order["status"]

    if status == "CANCELLED":
        reason = order.get("cancellation_reason") or "cancelled by participant"
        return ("CANCELLED", f"Order was cancelled ({reason}).")

    if status == "DELIVERED":
        placed = float(order["placed_at"])
        delivered = float(order.get("delivered_at") or current)
        total_min = (delivered - placed) / 60.0
        if total_min > 40.0:
            return ("DELIVERED_LATE", f"Delivered in {total_min:.1f} minutes (above the 40-minute SLA).")
        return ("DELIVERED_ON_TIME", f"Delivered on time in {total_min:.1f} minutes.")

    if status == "PLACED":
        if order.get("payment_status") != "SUCCEEDED":
            return ("PAYMENT_PENDING", f"Waiting for confirmed payment (payment_status={order.get('payment_status')}).")
        wait_min = (current - float(order["placed_at"])) / 60.0
        if wait_min > 5.0:
            return ("KITCHEN_DELAY", f"Restaurant has not accepted yet after {wait_min:.1f} minutes.")
        return ("ON_TIME", "Order placed and paid; awaiting restaurant acceptance.")

    if status == "ACCEPTED":
        prep_min = (current - float(order.get("accepted_at") or order["placed_at"])) / 60.0
        if prep_min > 10.0:
            return ("KITCHEN_DELAY", f"Order has been preparing at the restaurant for {prep_min:.1f} minutes.")
        return ("ON_TIME", f"Restaurant is preparing the order ({prep_min:.1f} minutes elapsed).")

    if status == "READY":
        ready_wait_sec = current - float(order.get("ready_at") or order["placed_at"])
        if not order.get("assigned_rider_id"):
            expired = sum(1 for o in offers if o["status"] == "EXPIRED")
            rejected = sum(1 for o in offers if o["status"] == "REJECTED")
            pending = sum(1 for o in offers if o["status"] == "PENDING")
            if expired > 0 or rejected > 0:
                return (
                    "RIDER_WAIT_DISPATCH",
                    f"Order has been READY for {_format_duration(ready_wait_sec)} with {expired} expired and {rejected} rejected offer(s); re-dispatching.",
                )
            if pending > 0:
                return (
                    "RIDER_WAIT_DISPATCH",
                    f"Dispatch offer is currently awaiting rider acceptance ({pending} active offer).",
                )
            return (
                "NO_RIDER_AVAILABLE",
                f"Order has been READY for {_format_duration(ready_wait_sec)} with no free rider currently available in radius.",
            )
        if ready_wait_sec > 300:
            return ("AWAITING_PICKUP", f"Rider {order['assigned_rider_id']} is assigned; waiting {_format_duration(ready_wait_sec)} for pickup.")
        return ("ON_TIME", f"Rider {order['assigned_rider_id']} is assigned and heading to the restaurant.")

    if status == "PICKED_UP":
        picked_at = float(order.get("picked_up_at") or order["updated_at"])
        transit_sec = current - picked_at
        rest_loc = order.get("restaurant_location") or {}
        drop_loc = order.get("dropoff_location") or {}
        rest_lat = rest_loc.get("lat", order.get("restaurant_lat"))
        rest_lng = rest_loc.get("lng", order.get("restaurant_lng"))
        drop_lat = drop_loc.get("lat", order.get("dropoff_lat"))
        drop_lng = drop_loc.get("lng", order.get("dropoff_lng"))
        dist_km = haversine_km(
            float(rider_location["lat"] if rider_location else rest_lat),
            float(rider_location["lng"] if rider_location else rest_lng),
            float(drop_lat),
            float(drop_lng),
        )
        eta_sec = order.get("eta_seconds")
        if transit_sec > 900 or (eta_sec is not None and int(eta_sec) > 720):
            return (
                "TRAFFIC_OR_DISTANCE",
                f"In transit for {_format_duration(transit_sec)} with ~{dist_km:.2f} km remaining (ETA {_format_duration(eta_sec)}).",
            )
        return ("ON_TIME", f"Rider is on the way ({dist_km:.2f} km remaining, ETA {_format_duration(eta_sec)}).")

    return ("ON_TIME", f"Order is in status {status}.")


class AISupportService:
    """Tool-calling support assistant that ALWAYS grounds answers in live DB records."""

    def __init__(self, db: Database, geo: RiderGeoIndex, settings: Settings) -> None:
        self.db = db
        self.geo = geo
        self.settings = settings

    # --- Tool functions (invoked explicitly and logged in response) ---

    def _tool_get_order(self, order_id: str) -> dict[str, Any] | None:
        row = self.db.fetch_one("SELECT * FROM orders WHERE id = ?", (order_id,))
        if not row:
            return None
        return self.db.serialize_order(row)

    def _tool_get_order_events(self, order_id: str) -> list[dict[str, Any]]:
        rows = self.db.fetch_all(
            "SELECT event_type, actor_role, payload_json, created_at FROM order_events WHERE order_id = ? ORDER BY created_at ASC",
            (order_id,),
        )
        return [
            {
                "event_type": r["event_type"],
                "actor_role": r["actor_role"],
                "payload": json.loads(r["payload_json"]),
                "created_at": r["created_at"],
            }
            for r in rows
        ]

    def _tool_get_dispatch_offers(self, order_id: str) -> list[dict[str, Any]]:
        return self.db.fetch_all(
            """
            SELECT id AS offer_id, rider_id, status, distance_km, attempt, expires_at, created_at, responded_at
            FROM dispatch_offers
            WHERE order_id = ?
            ORDER BY created_at ASC
            """,
            (order_id,),
        )

    def _tool_get_rider_location(self, rider_id: str) -> dict[str, Any] | None:
        pt = self.geo.get(rider_id)
        if pt is not None:
            return {
                "rider_id": pt.rider_id,
                "lat": round(pt.lat, 6),
                "lng": round(pt.lng, 6),
                "speed_mps": pt.speed_mps,
                "is_online": pt.is_online,
                "seconds_since_ping": round(max(0.0, time.time() - pt.updated_at), 1),
            }
        row = self.db.fetch_one(
            "SELECT id, lat, lng, speed_mps, is_online, last_ping_at FROM riders WHERE id = ?",
            (rider_id,),
        )
        if not row or row["lat"] is None:
            return None
        return {
            "rider_id": row["id"],
            "lat": round(float(row["lat"]), 6),
            "lng": round(float(row["lng"]), 6),
            "speed_mps": row["speed_mps"],
            "is_online": bool(row["is_online"]),
            "seconds_since_ping": round(max(0.0, time.time() - float(row["last_ping_at"] or 0.0)), 1),
        }

    def _extract_order_id(self, explicit_id: str | None, question: str) -> str | None:
        if explicit_id:
            return explicit_id.strip()
        match = re.search(r"\b(ord_[a-zA-Z0-9]+)\b", question)
        return match.group(1) if match else None

    def _synthesize_deterministic(
        self,
        question: str,
        order: dict[str, Any],
        delay_code: str,
        delay_explanation: str,
        rider_loc: dict[str, Any] | None,
        offers: list[dict[str, Any]],
    ) -> str:
        status = order["status"]
        oid = order["id"]
        eta_text = _format_duration(order.get("eta_seconds"))
        rider_id = order.get("assigned_rider_id")
        q_lower = question.lower()

        if "late" in q_lower or "delay" in q_lower or "why" in q_lower or "slow" in q_lower:
            return (
                f"Order {oid} is currently {status} (payment: {order['payment_status']}). "
                f"Delay classification: {delay_code}. {delay_explanation} "
                f"Current ETA: {eta_text}."
            )

        if "where" in q_lower or "status" in q_lower or "rider" in q_lower or "eta" in q_lower:
            if rider_id and rider_loc:
                dist_drop = haversine_km(
                    rider_loc["lat"],
                    rider_loc["lng"],
                    order["dropoff_location"]["lat"],
                    order["dropoff_location"]["lng"],
                )
                return (
                    f"Order {oid} is currently {status}. "
                    f"Assigned rider {rider_id} is {'online' if rider_loc['is_online'] else 'offline'} "
                    f"at ({rider_loc['lat']:.4f}, {rider_loc['lng']:.4f}), approximately {dist_drop:.2f} km from dropoff "
                    f"(last ping {rider_loc['seconds_since_ping']}s ago). "
                    f"Estimated ETA: {eta_text}."
                )
            if rider_id:
                return (
                    f"Order {oid} is currently {status} with rider {rider_id} assigned. "
                    f"Live GPS ping is not yet available. Estimated ETA: {eta_text}."
                )
            pending = sum(1 for o in offers if o["status"] == "PENDING")
            return (
                f"Order {oid} is currently {status} (payment: {order['payment_status']}). "
                f"No rider is assigned yet ({pending} active dispatch offer(s)). "
                f"Estimated ETA: {eta_text}. Reason: {delay_explanation}"
            )

        return (
            f"Order {oid} is {status} (total: {order['total']}, payment: {order['payment_status']}). "
            f"Status insight [{delay_code}]: {delay_explanation} Estimated ETA: {eta_text}."
        )

    def _try_llm_polish(
        self,
        question: str,
        snapshot: dict[str, Any],
        fallback_answer: str,
    ) -> tuple[str, str]:
        """Optionally phrase the grounded tool output using OpenAI if OPENAI_API_KEY is configured."""
        if not self.settings.openai_api_key:
            return (fallback_answer, "grounded_tool_engine")
        try:
            from openai import OpenAI  # type: ignore

            client = OpenAI(api_key=self.settings.openai_api_key)
            resp = client.chat.completions.create(
                model=self.settings.openai_model,
                temperature=0.0,
                max_tokens=200,
                messages=[
                    {
                        "role": "system",
                        "content": (
                            "You are Tomato Live support. Answer ONLY using the JSON tool data provided. "
                            "Never invent statuses, ETAs, rider IDs, or times. Always state the exact order status verbatim."
                        ),
                    },
                    {
                        "role": "user",
                        "content": f"Question: {question}\n\nVerified tool data:\n{json.dumps(snapshot)}",
                    },
                ],
            )
            text = (resp.choices[0].message.content or "").strip()
            real_status = str(snapshot["order"]["status"])
            # Grounding guard: must mention actual status verbatim
            if text and real_status in text.upper():
                return (text, f"openai:{self.settings.openai_model}")
        except Exception:
            pass
        return (fallback_answer, "grounded_tool_engine")

    def ask(
        self,
        question: str,
        actor_id: str,
        actor_role: str,
        order_id: str | None = None,
    ) -> dict[str, Any]:
        target_order_id = self._extract_order_id(order_id, question)
        tool_calls: list[dict[str, Any]] = []

        if not target_order_id:
            # Find caller's most recent order automatically if customer/rider/admin
            if actor_role == "customer":
                row = self.db.fetch_one(
                    "SELECT id FROM orders WHERE customer_id = ? ORDER BY placed_at DESC LIMIT 1",
                    (actor_id,),
                )
            elif actor_role == "rider":
                row = self.db.fetch_one(
                    "SELECT id FROM orders WHERE assigned_rider_id = ? ORDER BY updated_at DESC LIMIT 1",
                    (actor_id,),
                )
            elif actor_role == "restaurant":
                row = self.db.fetch_one(
                    "SELECT id FROM orders WHERE restaurant_id = ? ORDER BY placed_at DESC LIMIT 1",
                    (actor_id,),
                )
            else:
                row = self.db.fetch_one("SELECT id FROM orders ORDER BY updated_at DESC LIMIT 1")
            if row:
                target_order_id = row["id"]
                tool_calls.append({"tool": "lookup_latest_order", "args": {"actor_id": actor_id}, "result": {"order_id": target_order_id}})

        if not target_order_id:
            return {
                "answer": "I could not find an order to inspect. Please provide a valid order_id so I can look up live data.",
                "order_id": None,
                "order_status": None,
                "delay_classification": None,
                "delay_explanation": None,
                "eta_seconds": None,
                "grounded": True,
                "provider": "grounded_tool_engine",
                "tool_calls": tool_calls,
                "data_snapshot": {},
            }

        order = self._tool_get_order(target_order_id)
        tool_calls.append(
            {
                "tool": "get_order",
                "args": {"order_id": target_order_id},
                "result": {"found": order is not None, "status": order["status"] if order else None},
            }
        )
        if order is None:
            raise AppError("ORDER_NOT_FOUND", f"Order '{target_order_id}' was not found.", status_code=404)

        # Enforce role-based access to prevent leaking another customer's order
        if actor_role == "customer" and order["customer_id"] != actor_id:
            raise AppError("FORBIDDEN", "You can only ask support about your own orders.", status_code=403)
        if actor_role == "restaurant" and order["restaurant_id"] != actor_id:
            raise AppError("FORBIDDEN", "You can only ask support about your restaurant's orders.", status_code=403)
        if actor_role == "rider" and order.get("assigned_rider_id") != actor_id:
            raise AppError("FORBIDDEN", "You can only ask support about your assigned orders.", status_code=403)

        events = self._tool_get_order_events(target_order_id)
        tool_calls.append({"tool": "get_order_events", "args": {"order_id": target_order_id}, "result": {"count": len(events)}})

        offers = self._tool_get_dispatch_offers(target_order_id)
        tool_calls.append({"tool": "get_dispatch_offers", "args": {"order_id": target_order_id}, "result": {"count": len(offers)}})

        rider_loc = None
        if order.get("assigned_rider_id"):
            rider_loc = self._tool_get_rider_location(order["assigned_rider_id"])
            tool_calls.append(
                {
                    "tool": "get_rider_location",
                    "args": {"rider_id": order["assigned_rider_id"]},
                    "result": rider_loc or {"found": False},
                }
            )

        delay_code, delay_explanation = classify_delay_reason(order, events, offers, rider_loc)
        tool_calls.append(
            {
                "tool": "classify_delay_reason",
                "args": {"order_id": target_order_id},
                "result": {"classification": delay_code, "explanation": delay_explanation},
            }
        )

        snapshot = {
            "order": {
                "id": order["id"],
                "status": order["status"],
                "payment_status": order["payment_status"],
                "total": order["total"],
                "assigned_rider_id": order.get("assigned_rider_id"),
                "eta_seconds": order.get("eta_seconds"),
                "batch_id": order.get("batch_id"),
                "surge_multiplier": order.get("surge_multiplier"),
            },
            "rider_location": rider_loc,
            "delay_classification": delay_code,
            "delay_explanation": delay_explanation,
            "offers_summary": {
                "total": len(offers),
                "pending": sum(1 for o in offers if o["status"] == "PENDING"),
                "expired": sum(1 for o in offers if o["status"] == "EXPIRED"),
                "rejected": sum(1 for o in offers if o["status"] == "REJECTED"),
            },
        }

        deterministic = self._synthesize_deterministic(question, order, delay_code, delay_explanation, rider_loc, offers)
        answer, provider = self._try_llm_polish(question, snapshot, deterministic)

        return {
            "answer": answer,
            "order_id": order["id"],
            "order_status": order["status"],
            "delay_classification": delay_code,
            "delay_explanation": delay_explanation,
            "eta_seconds": order.get("eta_seconds"),
            "grounded": True,
            "provider": provider,
            "tool_calls": tool_calls,
            "data_snapshot": snapshot,
        }
