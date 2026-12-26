"""Async queue-driven dispatch worker, offer expiry sweeper, route batching, and surge pricing."""

from __future__ import annotations

import asyncio
import json
import math
import time
import uuid
from typing import Any

from app.config import Settings
from app.db import Database
from app.errors import AppError
from app.geo import RiderGeoIndex, angle_diff_degrees, bearing_degrees, estimate_eta_seconds, haversine_km
from app.realtime import RealtimeHub


def _new_id(prefix: str) -> str:
    return f"{prefix}_{uuid.uuid4().hex[:12]}"


class DispatchService:
    def __init__(
        self,
        db: Database,
        geo: RiderGeoIndex,
        realtime: RealtimeHub,
        settings: Settings,
    ) -> None:
        self.db = db
        self.geo = geo
        self.realtime = realtime
        self.settings = settings
        self._wakeup = asyncio.Event()
        self._stop = asyncio.Event()
        self._tasks: list[asyncio.Task[Any]] = []
        self._running = False

    def compute_surge_multiplier(self) -> dict[str, Any]:
        """Dynamic city surge multiplier based on unassigned demand vs free online rider capacity."""
        now = time.time()
        cutoff = now - self.settings.rider_offline_after_seconds
        demand_row = self.db.fetch_one(
            """
            SELECT COUNT(*) AS cnt FROM orders
            WHERE status IN ('READY', 'ACCEPTED') AND assigned_rider_id IS NULL
            """
        )
        cap_row = self.db.fetch_one(
            """
            SELECT COALESCE(SUM(capacity - active_orders), 0) AS free_slots,
                   COUNT(*) AS online_riders
            FROM riders
            WHERE is_online = 1 AND is_available = 1 AND last_ping_at >= ? AND active_orders < capacity
            """,
            (cutoff,),
        )
        demand = int(demand_row["cnt"] if demand_row else 0)
        free_slots = int(cap_row["free_slots"] if cap_row else 0)
        online_riders = int(cap_row["online_riders"] if cap_row else 0)

        if not self.settings.enable_surge or demand == 0:
            multiplier = 1.0
            ratio = 0.0
        elif free_slots <= 0:
            multiplier = self.settings.surge_max_multiplier
            ratio = float(demand)
        else:
            ratio = demand / free_slots
            if ratio <= 0.7:
                multiplier = 1.0
            elif ratio <= 1.2:
                multiplier = 1.0 + (ratio - 0.7) * 0.6
            else:
                multiplier = 1.3 + (ratio - 1.2) * 0.8
            multiplier = round(
                max(self.settings.surge_min_multiplier, min(self.settings.surge_max_multiplier, multiplier)),
                2,
            )

        return {
            "surge_multiplier": multiplier,
            "demand_unassigned_orders": demand,
            "available_rider_slots": free_slots,
            "available_online_riders": online_riders,
            "demand_supply_ratio": round(ratio, 2),
            "surge_enabled": self.settings.enable_surge,
        }

    def enqueue_order(
        self,
        order_id: str,
        excluded_riders: list[str] | None = None,
        delay_seconds: float = 0.0,
        priority_boost: float = 0.0,
    ) -> dict[str, Any]:
        """Persist an async dispatch job into SQLite and wake worker pool immediately."""
        now = time.time()
        excluded = list(dict.fromkeys(excluded_riders or []))
        surge = self.compute_surge_multiplier()["surge_multiplier"]
        priority = surge * 10.0 + priority_boost
        job_id = _new_id("job")

        with self.db.write_tx() as conn:
            order = conn.execute(
                "SELECT id, status, assigned_rider_id, dispatch_attempts FROM orders WHERE id = ?",
                (order_id,),
            ).fetchone()
            if not order or order["status"] != "READY" or order["assigned_rider_id"] is not None:
                return {"enqueued": False, "reason": "order_not_dispatchable"}

            # Deduplicate active QUEUED/PROCESSING job for same order
            existing = conn.execute(
                "SELECT id, status FROM dispatch_jobs WHERE order_id = ? AND status IN ('QUEUED', 'PROCESSING') LIMIT 1",
                (order_id,),
            ).fetchone()
            if existing:
                return {"enqueued": False, "reason": "already_queued", "job_id": existing["id"]}

            conn.execute(
                """
                INSERT INTO dispatch_jobs (id, order_id, status, attempt, priority, excluded_riders_json, run_after, created_at, updated_at)
                VALUES (?, ?, 'QUEUED', ?, ?, ?, ?, ?, ?)
                """,
                (
                    job_id,
                    order_id,
                    int(order["dispatch_attempts"]),
                    priority,
                    json.dumps(excluded),
                    now + max(0.0, delay_seconds),
                    now,
                    now,
                ),
            )
            self.db.record_order_event(
                conn,
                order_id,
                "dispatch_enqueued",
                {"job_id": job_id, "excluded_riders": len(excluded), "delay_seconds": delay_seconds, "surge": surge},
                actor_role="system",
                ts=now,
            )

        self._wakeup.set()
        return {"enqueued": True, "job_id": job_id}

    def start(self) -> None:
        if self._running:
            return
        self._running = True
        self._stop.clear()
        # Recover any orphaned PROCESSING jobs left over from a prior crash/restart
        self.db.execute(
            "UPDATE dispatch_jobs SET status = 'QUEUED', updated_at = ? WHERE status = 'PROCESSING'",
            (time.time(),),
        )
        # Re-hydrate active rider -> order links and geo index from DB
        self._hydrate_state()
        for idx in range(max(1, self.settings.dispatch_worker_concurrency)):
            self._tasks.append(asyncio.create_task(self._worker_loop(idx), name=f"dispatch-worker-{idx}"))
        self._tasks.append(asyncio.create_task(self._expiry_sweeper_loop(), name="offer-expiry-sweeper"))
        self._tasks.append(asyncio.create_task(self._location_flush_loop(), name="location-flush-loop"))
        self._wakeup.set()

    async def stop(self) -> None:
        if not self._running:
            return
        self._running = False
        self._stop.set()
        self._wakeup.set()
        for task in self._tasks:
            task.cancel()
        if self._tasks:
            await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks.clear()
        # Final flush of dirty rider locations
        self.flush_locations_sync()

    def _hydrate_state(self) -> None:
        now = time.time()
        riders = self.db.fetch_all(
            "SELECT id, lat, lng, heading, speed_mps, last_ping_at, is_online FROM riders WHERE lat IS NOT NULL AND lng IS NOT NULL"
        )
        for r in riders:
            ts = r["last_ping_at"] or 0.0
            online = bool(r["is_online"]) and (now - ts <= self.settings.rider_offline_after_seconds)
            self.geo.upsert(
                rider_id=r["id"],
                lat=float(r["lat"]),
                lng=float(r["lng"]),
                heading=r["heading"],
                speed_mps=r["speed_mps"],
                updated_at=ts,
                is_online=online,
                mark_dirty=False,
            )
        active_orders = self.db.fetch_all(
            "SELECT id, assigned_rider_id FROM orders WHERE assigned_rider_id IS NOT NULL AND status IN ('READY', 'PICKED_UP')"
        )
        for row in active_orders:
            self.realtime.link_rider_order(row["assigned_rider_id"], row["id"])

    def flush_locations_sync(self) -> int:
        """Write-behind batch flush of dirty rider pings + offline sweep to SQLite."""
        dirty = self.geo.drain_dirty()
        stale_ids = self.geo.find_stale_online()
        if not dirty and not stale_ids:
            return 0
        with self.db.write_tx() as conn:
            for pt in dirty:
                conn.execute(
                    """
                    UPDATE riders
                    SET lat = ?, lng = ?, heading = ?, speed_mps = ?, last_ping_at = ?, is_online = ?
                    WHERE id = ?
                    """,
                    (pt.lat, pt.lng, pt.heading, pt.speed_mps, pt.updated_at, 1 if pt.is_online else 0, pt.rider_id),
                )
            for rid in stale_ids:
                conn.execute("UPDATE riders SET is_online = 0 WHERE id = ?", (rid,))
        return len(dirty)

    async def _location_flush_loop(self) -> None:
        while not self._stop.is_set():
            try:
                self.flush_locations_sync()
                await asyncio.sleep(self.settings.location_flush_interval_seconds)
            except asyncio.CancelledError:
                raise
            except Exception:
                await asyncio.sleep(1.0)

    async def _expiry_sweeper_loop(self) -> None:
        while not self._stop.is_set():
            try:
                self.expire_overdue_offers()
                await asyncio.sleep(self.settings.offer_expiry_sweep_interval_seconds)
            except asyncio.CancelledError:
                raise
            except Exception:
                await asyncio.sleep(0.5)

    def expire_overdue_offers(self, now: float | None = None) -> int:
        """Expire all PENDING offers past expires_at and re-enqueue their orders for the next rider."""
        current = time.time() if now is None else now
        orders_to_retry: list[tuple[str, str]] = []
        with self.db.write_tx() as conn:
            rows = conn.execute(
                """
                SELECT id, order_id, rider_id FROM dispatch_offers
                WHERE status = 'PENDING' AND expires_at <= ?
                """,
                (current,),
            ).fetchall()
            if not rows:
                return 0
            for row in rows:
                conn.execute(
                    "UPDATE dispatch_offers SET status = 'EXPIRED', responded_at = ? WHERE id = ? AND status = 'PENDING'",
                    (current, row["id"]),
                )
                self.db.record_order_event(
                    conn,
                    row["order_id"],
                    "offer_expired",
                    {"offer_id": row["id"], "rider_id": row["rider_id"]},
                    actor_role="system",
                    ts=current,
                )
                orders_to_retry.append((row["order_id"], row["rider_id"]))

        for order_id, rider_id in orders_to_retry:
            prev_excluded = self._recently_attempted_riders(order_id)
            if rider_id not in prev_excluded:
                prev_excluded.append(rider_id)
            self.enqueue_order(order_id, excluded_riders=prev_excluded, delay_seconds=0.05)
            self.realtime.publish_order_event(
                order_id,
                "offer_expired",
                {"rider_id": rider_id, "order_id": order_id},
            )
        return len(orders_to_retry)

    def _recently_attempted_riders(self, order_id: str) -> list[str]:
        rows = self.db.fetch_all(
            "SELECT DISTINCT rider_id FROM dispatch_offers WHERE order_id = ? AND status IN ('EXPIRED', 'REJECTED')",
            (order_id,),
        )
        return [r["rider_id"] for r in rows]

    async def _worker_loop(self, worker_idx: int) -> None:
        while not self._stop.is_set():
            try:
                processed = self.process_next_job()
                if processed:
                    await asyncio.sleep(0)
                    continue
                self._wakeup.clear()
                try:
                    await asyncio.wait_for(self._wakeup.wait(), timeout=0.5)
                except asyncio.TimeoutError:
                    pass
            except asyncio.CancelledError:
                raise
            except Exception:
                await asyncio.sleep(0.25)

    def _claim_next_job(self) -> dict[str, Any] | None:
        now = time.time()
        with self.db.write_tx() as conn:
            row = conn.execute(
                """
                SELECT * FROM dispatch_jobs
                WHERE status = 'QUEUED' AND run_after <= ?
                ORDER BY priority DESC, created_at ASC
                LIMIT 1
                """,
                (now,),
            ).fetchone()
            if not row:
                return None
            updated = conn.execute(
                "UPDATE dispatch_jobs SET status = 'PROCESSING', updated_at = ? WHERE id = ? AND status = 'QUEUED'",
                (now, row["id"]),
            ).rowcount
            if updated != 1:
                return None
            return dict(row)

    def _check_batch_compatibility(
        self,
        rider_id: str,
        rest_lat: float,
        rest_lng: float,
        drop_lat: float,
        drop_lng: float,
    ) -> str | None:
        """
        Bonus: check if a busy rider (active_orders == 1, capacity >= 2) can safely batch
        this order on their current route without exceeding pickup proximity or detour thresholds.
        """
        if not self.settings.enable_batching:
            return None
        existing = self.db.fetch_one(
            """
            SELECT id, restaurant_lat, restaurant_lng, dropoff_lat, dropoff_lng
            FROM orders
            WHERE assigned_rider_id = ? AND status IN ('READY', 'PICKED_UP')
            ORDER BY assigned_at ASC
            LIMIT 1
            """,
            (rider_id,),
        )
        if not existing:
            return None

        pickup_gap_km = haversine_km(existing["restaurant_lat"], existing["restaurant_lng"], rest_lat, rest_lng)
        if pickup_gap_km > self.settings.batch_pickup_radius_km:
            return None

        bearing_a = bearing_degrees(existing["restaurant_lat"], existing["restaurant_lng"], existing["dropoff_lat"], existing["dropoff_lng"])
        bearing_b = bearing_degrees(rest_lat, rest_lng, drop_lat, drop_lng)
        heading_diff = angle_diff_degrees(bearing_a, bearing_b)
        drop_gap_km = haversine_km(existing["dropoff_lat"], existing["dropoff_lng"], drop_lat, drop_lng)

        if heading_diff <= 75.0 or drop_gap_km <= self.settings.batch_max_detour_km:
            return existing["id"]
        return None

    def process_next_job(self) -> bool:
        """Claim and execute one dispatch job from the durable queue."""
        job = self._claim_next_job()
        if job is None:
            return False

        now = time.time()
        order_id = job["order_id"]
        excluded = set(json.loads(job.get("excluded_riders_json") or "[]"))

        order = self.db.fetch_one("SELECT * FROM orders WHERE id = ?", (order_id,))
        if not order or order["status"] != "READY" or order["assigned_rider_id"] is not None:
            self.db.execute(
                "UPDATE dispatch_jobs SET status = 'DONE', updated_at = ? WHERE id = ?",
                (now, job["id"]),
            )
            return True

        # Check if there's already a live pending offer for this order
        existing_pending = self.db.fetch_one(
            "SELECT id, expires_at FROM dispatch_offers WHERE order_id = ? AND status = 'PENDING' LIMIT 1",
            (order_id,),
        )
        if existing_pending and existing_pending["expires_at"] > now:
            self.db.execute(
                "UPDATE dispatch_jobs SET status = 'DONE', updated_at = ? WHERE id = ?",
                (now, job["id"]),
            )
            return True

        rest_lat = float(order["restaurant_lat"])
        rest_lng = float(order["restaurant_lng"])
        drop_lat = float(order["dropoff_lat"])
        drop_lng = float(order["dropoff_lng"])
        attempt = int(order["dispatch_attempts"]) + 1

        # Expand search radius progressively across retry rounds
        radius_km = min(
            self.settings.dispatch_max_radius_km,
            self.settings.dispatch_radius_km * (1.0 + 0.5 * max(0, (attempt - 1) // 2)),
        )
        nearby = self.geo.find_nearby(rest_lat, rest_lng, radius_km=radius_km, now=now, limit=150)

        # Load candidate rider capacities and current pending offer counts in one query
        if nearby:
            rider_ids = [rid for rid, _, _ in nearby]
            placeholders = ",".join("?" for _ in rider_ids)
            rider_rows = self.db.fetch_all(
                f"SELECT id, capacity, active_orders, is_available FROM riders WHERE id IN ({placeholders})",
                tuple(rider_ids),
            )
            rider_map = {r["id"]: r for r in rider_rows}
            pending_rows = self.db.fetch_all(
                f"""
                SELECT rider_id, COUNT(*) AS cnt
                FROM dispatch_offers
                WHERE status = 'PENDING' AND expires_at > ? AND rider_id IN ({placeholders})
                GROUP BY rider_id
                """,
                (now, *rider_ids),
            )
            pending_map = {r["rider_id"]: int(r["cnt"]) for r in pending_rows}
        else:
            rider_map = {}
            pending_map = {}

        chosen: tuple[str, float, str | None] | None = None
        fallback_chosen: tuple[str, float, str | None] | None = None

        for rider_id, dist_km, _pt in nearby:
            rinfo = rider_map.get(rider_id)
            if not rinfo or not rinfo["is_available"]:
                continue
            free_cap = int(rinfo["capacity"]) - int(rinfo["active_orders"]) - pending_map.get(rider_id, 0)
            if free_cap <= 0:
                continue

            batch_order_id: str | None = None
            if int(rinfo["active_orders"]) > 0:
                batch_order_id = self._check_batch_compatibility(rider_id, rest_lat, rest_lng, drop_lat, drop_lng)
                if batch_order_id is None:
                    continue

            if rider_id in excluded:
                if fallback_chosen is None:
                    fallback_chosen = (rider_id, dist_km, batch_order_id)
                continue

            chosen = (rider_id, dist_km, batch_order_id)
            break

        # If every nearby rider had already been tried/timed out, allow retrying after full cycle
        if chosen is None and fallback_chosen is not None and attempt <= 12:
            chosen = fallback_chosen
            excluded.clear()

        if chosen is None:
            # Re-queue with backoff for later retry when a rider comes free/online
            backoff = min(15.0, self.settings.dispatch_retry_delay_seconds * (1.0 + attempt * 0.25))
            self.db.execute(
                """
                UPDATE dispatch_jobs
                SET status = 'QUEUED', attempt = ?, run_after = ?, excluded_riders_json = '[]',
                    updated_at = ?, last_error = 'NO_AVAILABLE_RIDER'
                WHERE id = ?
                """,
                (attempt, now + backoff, now, job["id"]),
            )
            return True

        rider_id, dist_km, batch_order_id = chosen
        surge = max(float(order["surge_multiplier"]), self.compute_surge_multiplier()["surge_multiplier"])
        trip_km = haversine_km(rest_lat, rest_lng, drop_lat, drop_lng)
        payout = round((30.0 + (dist_km + trip_km) * 11.5) * surge, 2)
        offer_id = _new_id("off")
        expires_at = now + self.settings.offer_timeout_seconds

        created_offer = False
        with self.db.write_tx() as conn:
            fresh_order = conn.execute(
                "SELECT id, status, assigned_rider_id, ready_at FROM orders WHERE id = ?",
                (order_id,),
            ).fetchone()
            fresh_rider = conn.execute(
                "SELECT id, capacity, active_orders, is_available FROM riders WHERE id = ?",
                (rider_id,),
            ).fetchone()
            dup_pending = conn.execute(
                "SELECT id FROM dispatch_offers WHERE order_id = ? AND status = 'PENDING' AND expires_at > ?",
                (order_id, now),
            ).fetchone()

            if (
                fresh_order
                and fresh_order["status"] == "READY"
                and fresh_order["assigned_rider_id"] is None
                and not dup_pending
                and fresh_rider
                and fresh_rider["is_available"]
                and fresh_rider["active_orders"] < fresh_rider["capacity"]
            ):
                conn.execute(
                    """
                    INSERT INTO dispatch_offers (
                        id, order_id, rider_id, status, attempt, distance_km,
                        surge_multiplier, estimated_payout, batch_order_id, created_at, expires_at
                    ) VALUES (?, ?, ?, 'PENDING', ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        offer_id,
                        order_id,
                        rider_id,
                        attempt,
                        round(dist_km, 3),
                        round(surge, 2),
                        payout,
                        batch_order_id,
                        now,
                        expires_at,
                    ),
                )
                conn.execute(
                    "UPDATE orders SET dispatch_attempts = ?, updated_at = ? WHERE id = ?",
                    (attempt, now, order_id),
                )
                self.db.record_order_event(
                    conn,
                    order_id,
                    "offer_created",
                    {
                        "offer_id": offer_id,
                        "rider_id": rider_id,
                        "distance_km": round(dist_km, 3),
                        "expires_at": expires_at,
                        "surge_multiplier": round(surge, 2),
                        "batch_order_id": batch_order_id,
                    },
                    actor_role="system",
                    ts=now,
                )
                ready_at = fresh_order["ready_at"] or now
                conn.execute(
                    """
                    INSERT INTO dispatch_metrics (order_id, kind, latency_ms, distance_km, batched, surge_multiplier, created_at)
                    VALUES (?, 'offer_dispatched', ?, ?, ?, ?, ?)
                    """,
                    (order_id, max(0.0, (now - ready_at) * 1000.0), round(dist_km, 3), 1 if batch_order_id else 0, round(surge, 2), now),
                )
                created_offer = True

            conn.execute(
                "UPDATE dispatch_jobs SET status = 'DONE', attempt = ?, updated_at = ? WHERE id = ?",
                (attempt, now, job["id"]),
            )

        if created_offer:
            self.realtime.publish_order_event(
                order_id,
                "offer_sent",
                {
                    "offer_id": offer_id,
                    "rider_id": rider_id,
                    "distance_km": round(dist_km, 3),
                    "expires_at": expires_at,
                    "batch_order_id": batch_order_id,
                },
            )
        return True

    def accept_offer(self, rider_id: str, offer_id: str, now: float | None = None) -> dict[str, Any]:
        """
        Atomically accept a dispatch offer.

        Guarantees:
        - Never assigns one order to two riders (atomic conditional UPDATE + UNIQUE partial index).
        - Never exceeds rider capacity (`active_orders < capacity` guard + DB CHECK constraint).
        - Rejects accepts strictly after `expires_at` (30s timeout) with HTTP 409 OFFER_EXPIRED.
        """
        current = time.time() if now is None else now
        expired_order_id: str | None = None
        cap_retry_order_id: str | None = None
        assigned_payload: dict[str, Any] | None = None
        error_to_raise: AppError | None = None

        with self.db.write_tx() as conn:
            offer = conn.execute("SELECT * FROM dispatch_offers WHERE id = ?", (offer_id,)).fetchone()
            if not offer:
                raise AppError("OFFER_NOT_FOUND", f"Offer '{offer_id}' was not found.", status_code=404)
            if offer["rider_id"] != rider_id:
                raise AppError("FORBIDDEN", "This offer does not belong to the authenticated rider.", status_code=403)

            order_id = offer["order_id"]

            if offer["status"] == "EXPIRED":
                raise AppError("OFFER_EXPIRED", "Offer has already expired.", status_code=409)
            if offer["status"] == "ACCEPTED":
                raise AppError("OFFER_ALREADY_ACCEPTED", "Offer has already been accepted.", status_code=409)
            if offer["status"] in {"SUPERSEDED", "CANCELLED"}:
                raise AppError("ORDER_ALREADY_ASSIGNED", "Order is no longer available for this offer.", status_code=409)
            if offer["status"] == "REJECTED":
                raise AppError("OFFER_REJECTED", "Offer was previously rejected.", status_code=409)

            # Strict timeout enforcement even before sweeper runs
            if current >= float(offer["expires_at"]):
                conn.execute(
                    "UPDATE dispatch_offers SET status = 'EXPIRED', responded_at = ? WHERE id = ? AND status = 'PENDING'",
                    (current, offer_id),
                )
                self.db.record_order_event(
                    conn,
                    order_id,
                    "offer_expired_on_accept",
                    {"offer_id": offer_id, "rider_id": rider_id, "expired_at": offer["expires_at"]},
                    actor_id=rider_id,
                    actor_role="rider",
                    ts=current,
                )
                expired_order_id = order_id
                error_to_raise = AppError(
                    "OFFER_EXPIRED",
                    "Offer acceptance arrived after the 30-second timeout window.",
                    status_code=409,
                    details={"offer_id": offer_id, "expires_at": offer["expires_at"]},
                )
            else:
                order = conn.execute("SELECT * FROM orders WHERE id = ?", (order_id,)).fetchone()
                if not order or order["status"] != "READY" or order["assigned_rider_id"] is not None:
                    conn.execute(
                        "UPDATE dispatch_offers SET status = 'SUPERSEDED', responded_at = ? WHERE id = ?",
                        (current, offer_id),
                    )
                    error_to_raise = AppError(
                        "ORDER_ALREADY_ASSIGNED",
                        "Order has already been assigned to another rider or is no longer READY.",
                        status_code=409,
                    )
                else:
                    rider = conn.execute("SELECT * FROM riders WHERE id = ?", (rider_id,)).fetchone()
                    if not rider:
                        raise AppError("RIDER_NOT_FOUND", f"Rider '{rider_id}' not found.", status_code=404)
                    if int(rider["active_orders"]) >= int(rider["capacity"]):
                        conn.execute(
                            "UPDATE dispatch_offers SET status = 'CANCELLED', responded_at = ? WHERE id = ?",
                            (current, offer_id),
                        )
                        cap_retry_order_id = order_id
                        error_to_raise = AppError(
                            "CAPACITY_EXCEEDED",
                            f"Rider capacity exceeded ({rider['active_orders']}/{rider['capacity']}).",
                            status_code=409,
                        )
                    else:
                        # Compute batch_id if batched with an existing active order
                        batch_id = None
                        batch_order_id = offer["batch_order_id"]
                        if batch_order_id:
                            partner = conn.execute(
                                "SELECT id, batch_id FROM orders WHERE id = ? AND assigned_rider_id = ? AND status IN ('READY', 'PICKED_UP')",
                                (batch_order_id, rider_id),
                            ).fetchone()
                            if partner:
                                batch_id = partner["batch_id"] or _new_id("batch")
                                conn.execute(
                                    "UPDATE orders SET batch_id = ?, updated_at = ? WHERE id = ?",
                                    (batch_id, current, partner["id"]),
                                )

                        rider_pt = self.geo.get(rider_id)
                        eta_sec = estimate_eta_seconds(
                            status="READY",
                            rider_lat=rider_pt.lat if rider_pt else rider["lat"],
                            rider_lng=rider_pt.lng if rider_pt else rider["lng"],
                            restaurant_lat=float(order["restaurant_lat"]),
                            restaurant_lng=float(order["restaurant_lng"]),
                            dropoff_lat=float(order["dropoff_lat"]),
                            dropoff_lng=float(order["dropoff_lng"]),
                            speed_mps=rider_pt.speed_mps if rider_pt else rider["speed_mps"],
                            default_speed_kmh=self.settings.avg_rider_speed_kmh,
                        )
                        eta_at = current + eta_sec if eta_sec is not None else None

                        order_upd = conn.execute(
                            """
                            UPDATE orders
                            SET assigned_rider_id = ?, assigned_at = ?, batch_id = COALESCE(batch_id, ?),
                                eta_seconds = ?, eta_at = ?, updated_at = ?
                            WHERE id = ? AND status = 'READY' AND assigned_rider_id IS NULL
                            """,
                            (rider_id, current, batch_id, eta_sec, eta_at, current, order_id),
                        ).rowcount
                        if order_upd != 1:
                            raise AppError("ORDER_ALREADY_ASSIGNED", "Order assignment conflict.", status_code=409)

                        rider_upd = conn.execute(
                            """
                            UPDATE riders
                            SET active_orders = active_orders + 1
                            WHERE id = ? AND active_orders < capacity
                            """,
                            (rider_id,),
                        ).rowcount
                        if rider_upd != 1:
                            raise AppError("CAPACITY_EXCEEDED", "Rider capacity conflict.", status_code=409)

                        conn.execute(
                            "UPDATE dispatch_offers SET status = 'ACCEPTED', responded_at = ? WHERE id = ? AND status = 'PENDING'",
                            (current, offer_id),
                        )
                        conn.execute(
                            """
                            UPDATE dispatch_offers
                            SET status = 'SUPERSEDED', responded_at = ?
                            WHERE order_id = ? AND id != ? AND status = 'PENDING'
                            """,
                            (current, order_id, offer_id),
                        )
                        conn.execute(
                            "UPDATE dispatch_jobs SET status = 'DONE', updated_at = ? WHERE order_id = ? AND status IN ('QUEUED', 'PROCESSING')",
                            (current, order_id),
                        )

                        self.db.record_order_event(
                            conn,
                            order_id,
                            "rider_assigned",
                            {
                                "offer_id": offer_id,
                                "rider_id": rider_id,
                                "distance_km": offer["distance_km"],
                                "batch_id": batch_id,
                                "eta_seconds": eta_sec,
                                "surge_multiplier": offer["surge_multiplier"],
                            },
                            actor_id=rider_id,
                            actor_role="rider",
                            ts=current,
                        )
                        ready_at = order["ready_at"] or current
                        conn.execute(
                            """
                            INSERT INTO dispatch_metrics (order_id, kind, latency_ms, distance_km, batched, surge_multiplier, created_at)
                            VALUES (?, 'order_assigned', ?, ?, ?, ?, ?)
                            """,
                            (order_id, max(0.0, (current - ready_at) * 1000.0), offer["distance_km"], 1 if batch_id else 0, offer["surge_multiplier"], current),
                        )
                        assigned_payload = {
                            "order_id": order_id,
                            "rider_id": rider_id,
                            "offer_id": offer_id,
                            "status": "READY",
                            "batch_id": batch_id,
                            "eta_seconds": eta_sec,
                            "eta_at": eta_at,
                            "rider_active_orders": int(rider["active_orders"]) + 1,
                            "rider_capacity": int(rider["capacity"]),
                            "rider_location": {
                                "lat": rider_pt.lat if rider_pt else rider["lat"],
                                "lng": rider_pt.lng if rider_pt else rider["lng"],
                            },
                        }

        # Execute post-commit side effects (re-queue / realtime broadcasts)
        if expired_order_id:
            excluded = self._recently_attempted_riders(expired_order_id)
            if rider_id not in excluded:
                excluded.append(rider_id)
            self.enqueue_order(expired_order_id, excluded_riders=excluded, delay_seconds=0.05)
        if cap_retry_order_id:
            excluded = self._recently_attempted_riders(cap_retry_order_id)
            if rider_id not in excluded:
                excluded.append(rider_id)
            self.enqueue_order(cap_retry_order_id, excluded_riders=excluded, delay_seconds=0.05)
        if error_to_raise is not None:
            raise error_to_raise

        assert assigned_payload is not None
        self.realtime.link_rider_order(rider_id, assigned_payload["order_id"])
        self.realtime.publish_order_event(assigned_payload["order_id"], "rider_assigned", assigned_payload)
        return assigned_payload

    def reject_offer(self, rider_id: str, offer_id: str) -> dict[str, Any]:
        now = time.time()
        with self.db.write_tx() as conn:
            offer = conn.execute("SELECT * FROM dispatch_offers WHERE id = ?", (offer_id,)).fetchone()
            if not offer:
                raise AppError("OFFER_NOT_FOUND", f"Offer '{offer_id}' not found.", status_code=404)
            if offer["rider_id"] != rider_id:
                raise AppError("FORBIDDEN", "This offer does not belong to the authenticated rider.", status_code=403)
            if offer["status"] != "PENDING":
                raise AppError("CONFLICT", f"Offer is already '{offer['status']}'.", status_code=409)
            conn.execute(
                "UPDATE dispatch_offers SET status = 'REJECTED', responded_at = ? WHERE id = ?",
                (now, offer_id),
            )
            self.db.record_order_event(
                conn,
                offer["order_id"],
                "offer_rejected",
                {"offer_id": offer_id, "rider_id": rider_id},
                actor_id=rider_id,
                actor_role="rider",
                ts=now,
            )
            order_id = offer["order_id"]

        excluded = self._recently_attempted_riders(order_id)
        if rider_id not in excluded:
            excluded.append(rider_id)
        self.enqueue_order(order_id, excluded_riders=excluded, delay_seconds=0.05)
        return {"offer_id": offer_id, "order_id": order_id, "status": "REJECTED"}

    def list_rider_offers(self, rider_id: str) -> list[dict[str, Any]]:
        """Return currently active (unexpired PENDING) offers for a rider."""
        now = time.time()
        # Keep expired offers fresh immediately on read
        self.expire_overdue_offers(now=now)
        rows = self.db.fetch_all(
            """
            SELECT id, order_id, status, attempt, distance_km, surge_multiplier,
                   estimated_payout, batch_order_id, created_at, expires_at
            FROM dispatch_offers
            WHERE rider_id = ? AND status = 'PENDING' AND expires_at > ?
            ORDER BY created_at ASC
            """,
            (rider_id, now),
        )
        return [
            {
                "offer_id": r["id"],
                "order_id": r["order_id"],
                "status": r["status"],
                "attempt": r["attempt"],
                "distance_km": r["distance_km"],
                "surge_multiplier": r["surge_multiplier"],
                "estimated_payout": r["estimated_payout"],
                "batch_order_id": r["batch_order_id"],
                "created_at": r["created_at"],
                "expires_at": r["expires_at"],
                "seconds_remaining": max(0, int(math.ceil(r["expires_at"] - now))),
            }
            for r in rows
        ]
