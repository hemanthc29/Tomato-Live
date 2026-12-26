"""SQLite WAL database layer with strict atomic transactions for race-safe dispatch."""

from __future__ import annotations

import json
import os
import sqlite3
import tempfile
import threading
import time
import uuid
from contextlib import contextmanager
from typing import Any, Iterator

from app.security import hash_password


def _now() -> float:
    return time.time()


def _new_id(prefix: str) -> str:
    return f"{prefix}_{uuid.uuid4().hex[:12]}"


SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS users (
    id TEXT PRIMARY KEY,
    email TEXT UNIQUE,
    password_hash TEXT,
    name TEXT NOT NULL,
    role TEXT NOT NULL CHECK (role IN ('customer', 'restaurant', 'rider', 'admin')),
    created_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS restaurants (
    id TEXT PRIMARY KEY,
    owner_user_id TEXT NOT NULL,
    name TEXT NOT NULL,
    lat REAL NOT NULL,
    lng REAL NOT NULL,
    cuisine TEXT NOT NULL DEFAULT 'Indian',
    avg_prep_seconds INTEGER NOT NULL DEFAULT 420,
    is_open INTEGER NOT NULL DEFAULT 1,
    created_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS riders (
    id TEXT PRIMARY KEY,
    user_id TEXT NOT NULL,
    name TEXT NOT NULL,
    capacity INTEGER NOT NULL DEFAULT 2 CHECK (capacity >= 1 AND capacity <= 10),
    active_orders INTEGER NOT NULL DEFAULT 0 CHECK (active_orders >= 0 AND active_orders <= capacity),
    is_available INTEGER NOT NULL DEFAULT 1,
    is_online INTEGER NOT NULL DEFAULT 0,
    lat REAL,
    lng REAL,
    heading REAL,
    speed_mps REAL,
    last_ping_at REAL,
    created_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS orders (
    id TEXT PRIMARY KEY,
    customer_id TEXT NOT NULL,
    restaurant_id TEXT NOT NULL,
    assigned_rider_id TEXT,
    status TEXT NOT NULL CHECK (status IN ('PLACED', 'ACCEPTED', 'READY', 'PICKED_UP', 'DELIVERED', 'CANCELLED')),
    payment_status TEXT NOT NULL DEFAULT 'PENDING' CHECK (payment_status IN ('PENDING', 'SUCCEEDED', 'FAILED', 'REFUNDED')),
    payment_event_id TEXT,
    idempotency_key TEXT,
    request_fingerprint TEXT,
    items_json TEXT NOT NULL,
    subtotal REAL NOT NULL,
    delivery_fee REAL NOT NULL,
    surge_multiplier REAL NOT NULL DEFAULT 1.0,
    total REAL NOT NULL,
    dropoff_lat REAL NOT NULL,
    dropoff_lng REAL NOT NULL,
    dropoff_address TEXT,
    restaurant_lat REAL NOT NULL,
    restaurant_lng REAL NOT NULL,
    notes TEXT,
    batch_id TEXT,
    eta_seconds INTEGER,
    eta_at REAL,
    dispatch_attempts INTEGER NOT NULL DEFAULT 0,
    placed_at REAL NOT NULL,
    paid_at REAL,
    accepted_at REAL,
    ready_at REAL,
    assigned_at REAL,
    picked_up_at REAL,
    delivered_at REAL,
    cancelled_at REAL,
    cancellation_reason TEXT,
    updated_at REAL NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_orders_idempotency
    ON orders(customer_id, idempotency_key)
    WHERE idempotency_key IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_orders_status ON orders(status);
CREATE INDEX IF NOT EXISTS idx_orders_rider ON orders(assigned_rider_id, status);
CREATE INDEX IF NOT EXISTS idx_orders_restaurant ON orders(restaurant_id, status);
CREATE INDEX IF NOT EXISTS idx_orders_customer ON orders(customer_id, placed_at DESC);

CREATE TABLE IF NOT EXISTS order_events (
    id TEXT PRIMARY KEY,
    order_id TEXT NOT NULL,
    event_type TEXT NOT NULL,
    actor_id TEXT,
    actor_role TEXT,
    payload_json TEXT NOT NULL,
    created_at REAL NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_order_events_order ON order_events(order_id, created_at ASC);

CREATE TABLE IF NOT EXISTS dispatch_offers (
    id TEXT PRIMARY KEY,
    order_id TEXT NOT NULL,
    rider_id TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('PENDING', 'ACCEPTED', 'REJECTED', 'EXPIRED', 'SUPERSEDED', 'CANCELLED')),
    attempt INTEGER NOT NULL DEFAULT 1,
    distance_km REAL NOT NULL,
    surge_multiplier REAL NOT NULL DEFAULT 1.0,
    estimated_payout REAL NOT NULL DEFAULT 0.0,
    batch_order_id TEXT,
    created_at REAL NOT NULL,
    expires_at REAL NOT NULL,
    responded_at REAL
);

CREATE INDEX IF NOT EXISTS idx_offers_rider_status ON dispatch_offers(rider_id, status, expires_at);
CREATE INDEX IF NOT EXISTS idx_offers_order_status ON dispatch_offers(order_id, status);
CREATE UNIQUE INDEX IF NOT EXISTS idx_offers_one_accepted_per_order
    ON dispatch_offers(order_id)
    WHERE status = 'ACCEPTED';

CREATE TABLE IF NOT EXISTS dispatch_jobs (
    id TEXT PRIMARY KEY,
    order_id TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('QUEUED', 'PROCESSING', 'DONE', 'FAILED')),
    attempt INTEGER NOT NULL DEFAULT 0,
    priority REAL NOT NULL DEFAULT 0.0,
    excluded_riders_json TEXT NOT NULL DEFAULT '[]',
    run_after REAL NOT NULL,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    last_error TEXT
);

CREATE INDEX IF NOT EXISTS idx_dispatch_jobs_ready ON dispatch_jobs(status, run_after, priority DESC);

CREATE TABLE IF NOT EXISTS webhook_events (
    event_id TEXT PRIMARY KEY,
    event_type TEXT NOT NULL,
    order_id TEXT,
    payload_json TEXT NOT NULL,
    processed_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS dispatch_metrics (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    order_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    latency_ms REAL NOT NULL,
    distance_km REAL,
    batched INTEGER NOT NULL DEFAULT 0,
    surge_multiplier REAL NOT NULL DEFAULT 1.0,
    created_at REAL NOT NULL
);
"""


class Database:
    """Thread-safe SQLite database wrapper with atomic BEGIN IMMEDIATE write transactions."""

    def __init__(self, path: str) -> None:
        self.path = path
        self._lock = threading.RLock()
        candidates: list[str] = [path]
        if path != ":memory:":
            candidates.append(os.path.join(tempfile.gettempdir(), os.path.basename(path) or "tomato_live.db"))
            candidates.append(":memory:")

        conn: sqlite3.Connection | None = None
        last_err: Exception | None = None
        for candidate in candidates:
            try:
                if candidate != ":memory:":
                    parent = os.path.dirname(os.path.abspath(candidate))
                    os.makedirs(parent, exist_ok=True)
                conn = sqlite3.connect(candidate, check_same_thread=False, isolation_level=None)
                self.path = candidate
                break
            except (OSError, sqlite3.OperationalError) as exc:
                last_err = exc
                continue

        if conn is None:
            raise RuntimeError(f"Failed to initialize SQLite database: {last_err}")

        self._conn = conn
        self._conn.row_factory = sqlite3.Row
        with self._lock:
            try:
                self._conn.execute("PRAGMA journal_mode=WAL;")
            except sqlite3.OperationalError:
                pass
            self._conn.execute("PRAGMA synchronous=NORMAL;")
            self._conn.execute("PRAGMA foreign_keys=ON;")
            self._conn.execute("PRAGMA busy_timeout=5000;")
            self._conn.executescript(SCHEMA_SQL)

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    @contextmanager
    def write_tx(self) -> Iterator[sqlite3.Connection]:
        """Acquire exclusive write lock using BEGIN IMMEDIATE to eliminate dispatch race conditions."""
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                yield self._conn
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def fetch_one(self, sql: str, params: tuple[Any, ...] = ()) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(sql, params).fetchone()
            return dict(row) if row is not None else None

    def fetch_all(self, sql: str, params: tuple[Any, ...] = ()) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(sql, params).fetchall()
            return [dict(r) for r in rows]

    def execute(self, sql: str, params: tuple[Any, ...] = ()) -> int:
        with self._lock:
            cur = self._conn.execute(sql, params)
            return cur.rowcount

    def record_order_event(
        self,
        conn: sqlite3.Connection,
        order_id: str,
        event_type: str,
        payload: dict[str, Any],
        actor_id: str | None = None,
        actor_role: str | None = None,
        ts: float | None = None,
    ) -> dict[str, Any]:
        event_id = _new_id("evt")
        created_at = _now() if ts is None else ts
        conn.execute(
            """
            INSERT INTO order_events (id, order_id, event_type, actor_id, actor_role, payload_json, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (event_id, order_id, event_type, actor_id, actor_role, json.dumps(payload), created_at),
        )
        return {
            "id": event_id,
            "order_id": order_id,
            "event_type": event_type,
            "actor_id": actor_id,
            "actor_role": actor_role,
            "payload": payload,
            "created_at": created_at,
        }

    def serialize_order(self, row: dict[str, Any], include_events: bool = False, rider_location: dict[str, Any] | None = None) -> dict[str, Any]:
        items = json.loads(row["items_json"]) if isinstance(row.get("items_json"), str) else row.get("items", [])
        data: dict[str, Any] = {
            "id": row["id"],
            "status": row["status"],
            "total": round(float(row["total"]), 2),
            "subtotal": round(float(row["subtotal"]), 2),
            "delivery_fee": round(float(row["delivery_fee"]), 2),
            "surge_multiplier": round(float(row["surge_multiplier"]), 2),
            "payment_status": row["payment_status"],
            "payment_event_id": row.get("payment_event_id"),
            "customer_id": row["customer_id"],
            "restaurant_id": row["restaurant_id"],
            "assigned_rider_id": row.get("assigned_rider_id"),
            "batch_id": row.get("batch_id"),
            "items": items,
            "restaurant_location": {"lat": row["restaurant_lat"], "lng": row["restaurant_lng"]},
            "dropoff_location": {"lat": row["dropoff_lat"], "lng": row["dropoff_lng"]},
            "dropoff_address": row.get("dropoff_address"),
            "notes": row.get("notes"),
            "eta_seconds": row.get("eta_seconds"),
            "eta_at": row.get("eta_at"),
            "dispatch_attempts": row.get("dispatch_attempts", 0),
            "placed_at": row["placed_at"],
            "paid_at": row.get("paid_at"),
            "accepted_at": row.get("accepted_at"),
            "ready_at": row.get("ready_at"),
            "assigned_at": row.get("assigned_at"),
            "picked_up_at": row.get("picked_up_at"),
            "delivered_at": row.get("delivered_at"),
            "cancelled_at": row.get("cancelled_at"),
            "cancellation_reason": row.get("cancellation_reason"),
            "updated_at": row["updated_at"],
        }
        if rider_location is not None:
            data["rider_location"] = rider_location
        if include_events:
            events = self.fetch_all(
                "SELECT id, event_type, actor_id, actor_role, payload_json, created_at FROM order_events WHERE order_id = ? ORDER BY created_at ASC",
                (row["id"],),
            )
            data["events"] = [
                {
                    "id": e["id"],
                    "event_type": e["event_type"],
                    "actor_id": e["actor_id"],
                    "actor_role": e["actor_role"],
                    "payload": json.loads(e["payload_json"]),
                    "created_at": e["created_at"],
                }
                for e in events
            ]
        return data

    def seed_demo_data(self, center_lat: float, center_lng: float) -> dict[str, Any]:
        """Seed an admin user and sample restaurants/riders/customer if DB is empty."""
        existing = self.fetch_one("SELECT COUNT(*) AS cnt FROM users")
        if existing and existing["cnt"] > 0:
            return {"seeded": False}

        now = _now()
        admin_id = "admin_ops_01"
        customer_id = "cust_demo_01"
        demo_restaurants = [
            ("rest_spice_route", "Spice Route Kitchen", "North Indian", 0.008, -0.006, 360),
            ("rest_tomato_bistro", "Tomato Woodfire Bistro", "Italian", -0.004, 0.009, 420),
            ("rest_dosa_express", "Dosa Express Hub", "South Indian", 0.011, 0.005, 240),
            ("rest_wok_star", "Wok & Noodle Bar", "Asian", -0.009, -0.008, 300),
        ]
        demo_riders = [
            ("rider_arjun_01", "Arjun Nair", 0.006, -0.003, 2),
            ("rider_meera_02", "Meera Rao", -0.003, 0.005, 2),
            ("rider_kabir_03", "Kabir Menon", 0.010, 0.002, 2),
            ("rider_divya_04", "Divya Shetty", -0.007, -0.005, 2),
            ("rider_rohan_05", "Rohan Kulkarni", 0.002, 0.011, 2),
            ("rider_ananya_06", "Ananya Verma", -0.005, 0.001, 2),
        ]

        with self.write_tx() as conn:
            conn.execute(
                "INSERT INTO users (id, email, password_hash, name, role, created_at) VALUES (?, ?, ?, ?, ?, ?)",
                (admin_id, "admin@tomatolive.dev", hash_password("admin123"), "Ops Admin", "admin", now),
            )
            conn.execute(
                "INSERT INTO users (id, email, password_hash, name, role, created_at) VALUES (?, ?, ?, ?, ?, ?)",
                (customer_id, "customer@tomatolive.dev", hash_password("demo1234"), "Priya Sharma", "customer", now),
            )
            for rid, name, cuisine, dlat, dlng, prep in demo_restaurants:
                conn.execute(
                    "INSERT INTO users (id, email, password_hash, name, role, created_at) VALUES (?, ?, ?, ?, ?, ?)",
                    (rid, f"{rid}@tomatolive.dev", hash_password("demo1234"), name, "restaurant", now),
                )
                conn.execute(
                    """
                    INSERT INTO restaurants (id, owner_user_id, name, lat, lng, cuisine, avg_prep_seconds, is_open, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, 1, ?)
                    """,
                    (rid, rid, name, center_lat + dlat, center_lng + dlng, cuisine, prep, now),
                )
            for rid, name, dlat, dlng, cap in demo_riders:
                conn.execute(
                    "INSERT INTO users (id, email, password_hash, name, role, created_at) VALUES (?, ?, ?, ?, ?, ?)",
                    (rid, f"{rid}@tomatolive.dev", hash_password("demo1234"), name, "rider", now),
                )
                conn.execute(
                    """
                    INSERT INTO riders (id, user_id, name, capacity, active_orders, is_available, is_online, lat, lng, heading, speed_mps, last_ping_at, created_at)
                    VALUES (?, ?, ?, ?, 0, 1, 1, ?, ?, 45.0, 6.8, ?, ?)
                    """,
                    (rid, rid, name, cap, center_lat + dlat, center_lng + dlng, now, now),
                )
        return {"seeded": True, "restaurants": len(demo_restaurants), "riders": len(demo_riders)}

    def verify_invariants(self) -> dict[str, Any]:
        """Run database integrity assertions used by ops metrics and concurrency tests."""
        double_assigned = self.fetch_one(
            """
            SELECT COUNT(*) AS cnt FROM (
                SELECT order_id, COUNT(*) AS accepted_count
                FROM dispatch_offers
                WHERE status = 'ACCEPTED'
                GROUP BY order_id
                HAVING accepted_count > 1
            )
            """
        )
        capacity_violations = self.fetch_one(
            "SELECT COUNT(*) AS cnt FROM riders WHERE active_orders > capacity OR active_orders < 0"
        )
        active_mismatch = self.fetch_one(
            """
            SELECT COUNT(*) AS cnt FROM riders r
            WHERE r.active_orders != (
                SELECT COUNT(*) FROM orders o
                WHERE o.assigned_rider_id = r.id
                  AND o.status IN ('READY', 'PICKED_UP')
            )
            """
        )
        return {
            "double_assigned_orders": int(double_assigned["cnt"] if double_assigned else 0),
            "rider_capacity_violations": int(capacity_violations["cnt"] if capacity_violations else 0),
            "rider_active_count_mismatches": int(active_mismatch["cnt"] if active_mismatch else 0),
            "all_ok": (
                int(double_assigned["cnt"] if double_assigned else 0) == 0
                and int(capacity_violations["cnt"] if capacity_violations else 0) == 0
                and int(active_mismatch["cnt"] if active_mismatch else 0) == 0
            ),
        }
