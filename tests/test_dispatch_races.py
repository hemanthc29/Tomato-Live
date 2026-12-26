"""G1 Concurrency, race safety, timeout expiry, offline detection, batching & surge tests."""

from __future__ import annotations

import hashlib
import hmac
import json
import os
import tempfile
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor

from fastapi.testclient import TestClient

from app.config import Settings
from app.errors import AppError
from app.main import create_app


def _sign(body: bytes, secret: str = "whsec_aiopen_r2_test") -> str:
    t = int(time.time())
    sig = hmac.new(secret.encode("utf-8"), f"{t}.".encode("ascii") + body, hashlib.sha256).hexdigest()
    return f"t={t},v1={sig}"


class DispatchRaceTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmpdir = tempfile.TemporaryDirectory()
        self.settings = Settings(
            database_path=os.path.join(self.tmpdir.name, "race.db"),
            enable_eval_hooks=True,
            payment_webhook_secret="whsec_aiopen_r2_test",
            offer_timeout_seconds=1.2,  # short timeout for fast deterministic expiry tests
            offer_expiry_sweep_interval_seconds=0.15,
            rider_offline_after_seconds=60.0,
            seed_demo_data=False,
            enable_rate_limit=False,
            enable_batching=True,
            enable_surge=True,
        )
        self.app = create_app(self.settings)
        self.client_ctx = TestClient(self.app)
        self.client = self.client_ctx.__enter__()

    def tearDown(self) -> None:
        self.client_ctx.__exit__(None, None, None)
        self.tmpdir.cleanup()

    def _make_ready_order(self, cust_token: str, rest_id: str, rest_token: str, key: str, drop_lat: float = 12.980, drop_lng: float = 77.605) -> str:
        res = self.client.post(
            "/api/orders",
            headers={"Authorization": f"Bearer {cust_token}", "Idempotency-Key": key},
            json={
                "restaurant_id": rest_id,
                "items": [{"name": "Biryani", "quantity": 1, "price": 300.0}],
                "dropoff_location": {"lat": drop_lat, "lng": drop_lng},
            },
        )
        self.assertIn(res.status_code, (200, 201), res.text)
        order = res.json()
        raw = json.dumps(
            {"id": f"evt_{key}", "type": "payment.succeeded", "data": {"order_id": order["id"], "amount": order["total"]}},
            separators=(",", ":"),
        ).encode("utf-8")
        wh = self.client.post("/api/payments/webhook", content=raw, headers={"Content-Type": "application/json", "X-Signature": _sign(raw)})
        self.assertEqual(wh.status_code, 200)
        hdr = {"Authorization": f"Bearer {rest_token}"}
        self.assertEqual(self.client.post(f"/api/orders/{order['id']}/status", headers=hdr, json={"status": "ACCEPTED"}).status_code, 200)
        self.assertEqual(self.client.post(f"/api/orders/{order['id']}/status", headers=hdr, json={"status": "READY"}).status_code, 200)
        return order["id"]

    def test_parallel_accept_race_only_one_rider_wins(self) -> None:
        actors = self.client.post(
            "/api/eval/actors",
            json={"riders": 8, "restaurants": 1, "customers": 1, "near": {"lat": 12.9716, "lng": 77.5946}, "rider_capacity": 1},
        ).json()
        rest = actors["restaurants"][0]
        cust = actors["customers"][0]
        riders = actors["riders"]

        oid = self._make_ready_order(cust["token"], rest["id"], rest["token"], "race-one-order")

        # Insert 8 competing pending offers directly to force an extreme simultaneous race at the DB boundary
        now = time.time()
        offer_pairs = []
        with self.app.state.db.write_tx() as conn:
            conn.execute("UPDATE dispatch_offers SET status = 'CANCELLED' WHERE order_id = ?", (oid,))
            for i, r in enumerate(riders):
                offer_id = f"off_race_{i}"
                conn.execute(
                    """
                    INSERT INTO dispatch_offers (id, order_id, rider_id, status, attempt, distance_km, surge_multiplier, estimated_payout, created_at, expires_at)
                    VALUES (?, ?, ?, 'PENDING', 1, 0.5, 1.0, 45.0, ?, ?)
                    """,
                    (offer_id, oid, r["id"], now, now + 30.0),
                )
                offer_pairs.append((r["id"], offer_id))

        barrier = threading.Barrier(len(offer_pairs))

        def try_accept(pair: tuple[str, str]) -> int:
            rid, off_id = pair
            barrier.wait()
            try:
                self.app.state.dispatch.accept_offer(rid, off_id, now=now + 0.1)
                return 200
            except AppError as exc:
                return exc.status_code

        with ThreadPoolExecutor(max_workers=len(offer_pairs)) as pool:
            codes = list(pool.map(try_accept, offer_pairs))

        self.assertEqual(codes.count(200), 1, f"Expected strictly 1 winner, got {codes}")
        self.assertEqual(codes.count(409), len(offer_pairs) - 1, f"Expected all losers to get 409, got {codes}")
        inv = self.app.state.db.verify_invariants()
        self.assertTrue(inv["all_ok"], inv)

    def test_parallel_rider_capacity_never_exceeded(self) -> None:
        actors = self.client.post(
            "/api/eval/actors",
            json={"riders": 1, "restaurants": 1, "customers": 1, "near": {"lat": 12.9716, "lng": 77.5946}, "rider_capacity": 2},
        ).json()
        rider = actors["riders"][0]
        rest = actors["restaurants"][0]
        cust = actors["customers"][0]

        order_ids = [self._make_ready_order(cust["token"], rest["id"], rest["token"], f"cap-{i}") for i in range(6)]
        now = time.time()
        offers = []
        with self.app.state.db.write_tx() as conn:
            for i, oid in enumerate(order_ids):
                conn.execute("UPDATE dispatch_offers SET status = 'CANCELLED' WHERE order_id = ?", (oid,))
                off_id = f"off_cap_{i}"
                conn.execute(
                    """
                    INSERT INTO dispatch_offers (id, order_id, rider_id, status, attempt, distance_km, surge_multiplier, estimated_payout, created_at, expires_at)
                    VALUES (?, ?, ?, 'PENDING', 1, 0.4, 1.0, 40.0, ?, ?)
                    """,
                    (off_id, oid, rider["id"], now, now + 30.0),
                )
                offers.append(off_id)

        barrier = threading.Barrier(len(offers))

        def try_take(off_id: str) -> int:
            barrier.wait()
            try:
                self.app.state.dispatch.accept_offer(rider["id"], off_id, now=now + 0.1)
                return 200
            except AppError as exc:
                return exc.status_code

        with ThreadPoolExecutor(max_workers=len(offers)) as pool:
            codes = list(pool.map(try_take, offers))

        self.assertEqual(codes.count(200), 2, f"Rider capacity=2 must accept strictly 2 orders, got {codes}")
        self.assertEqual(codes.count(409), 4)
        inv = self.app.state.db.verify_invariants()
        self.assertTrue(inv["all_ok"], inv)

    def test_late_accept_after_timeout_rejected_and_redispatched(self) -> None:
        actors = self.client.post(
            "/api/eval/actors",
            json={"riders": 2, "restaurants": 1, "customers": 1, "near": {"lat": 12.9716, "lng": 77.5946}, "rider_capacity": 2},
        ).json()
        rest = actors["restaurants"][0]
        cust = actors["customers"][0]
        r1, r2 = actors["riders"]

        # Place r1 closest and r2 slightly further
        self.client.post(f"/api/riders/{r1['id']}/location", headers={"Authorization": f"Bearer {r1['token']}"}, json={"lat": 12.9716, "lng": 77.5946})
        self.client.post(f"/api/riders/{r2['id']}/location", headers={"Authorization": f"Bearer {r2['token']}"}, json={"lat": 12.9750, "lng": 77.5980})

        oid = self._make_ready_order(cust["token"], rest["id"], rest["token"], "timeout-test")

        # Wait for first offer
        first_offer = None
        first_rider = None
        for _ in range(30):
            for candidate in (r1, r2):
                offs = self.client.get(f"/api/riders/{candidate['id']}/offers", headers={"Authorization": f"Bearer {candidate['token']}"}).json()["offers"]
                if offs:
                    first_offer = offs[0]
                    first_rider = candidate
                    break
            if first_offer:
                break
            time.sleep(0.05)

        self.assertIsNotNone(first_offer)
        # Simulate accept arriving strictly after timeout (even before sweeper finishes)
        with self.assertRaises(AppError) as ctx:
            self.app.state.dispatch.accept_offer(
                first_rider["id"],
                first_offer["offer_id"],
                now=first_offer["expires_at"] + 0.5,
            )
        self.assertEqual(ctx.exception.status_code, 409)
        self.assertEqual(ctx.exception.code, "OFFER_EXPIRED")

        # Order should automatically be re-offered to the other rider
        other_rider = r2 if first_rider["id"] == r1["id"] else r1
        second_offer = None
        for _ in range(30):
            offs = self.client.get(f"/api/riders/{other_rider['id']}/offers", headers={"Authorization": f"Bearer {other_rider['token']}"}).json()["offers"]
            if offs:
                second_offer = offs[0]
                break
            time.sleep(0.05)
        self.assertIsNotNone(second_offer, "Expected timed-out offer to move to next rider")
        self.assertEqual(second_offer["order_id"], oid)

    def test_silent_rider_goes_offline_after_60s(self) -> None:
        actors = self.client.post(
            "/api/eval/actors",
            json={"riders": 1, "restaurants": 1, "customers": 1, "near": {"lat": 12.9716, "lng": 77.5946}, "rider_capacity": 2},
        ).json()
        rider = actors["riders"][0]
        stale_ts = time.time() - 75.0
        self.app.state.geo.upsert(rider["id"], 12.9716, 77.5946, updated_at=stale_ts, is_online=True)
        stale_ids = self.app.state.geo.find_stale_online()
        self.assertIn(rider["id"], stale_ids)
        nearby = self.app.state.geo.find_nearby(12.9716, 77.5946, radius_km=10.0)
        self.assertEqual(nearby, [])

    def test_bonus_route_batching_two_orders_same_rider(self) -> None:
        actors = self.client.post(
            "/api/eval/actors",
            json={"riders": 1, "restaurants": 1, "customers": 2, "near": {"lat": 12.9716, "lng": 77.5946}, "rider_capacity": 2},
        ).json()
        rider = actors["riders"][0]
        rest = actors["restaurants"][0]
        c1, c2 = actors["customers"]
        rhdr = {"Authorization": f"Bearer {rider['token']}"}

        # Order 1
        oid1 = self._make_ready_order(c1["token"], rest["id"], rest["token"], "batch-1", drop_lat=12.981, drop_lng=77.605)
        for _ in range(25):
            offs = self.client.get(f"/api/riders/{rider['id']}/offers", headers=rhdr).json()["offers"]
            if offs:
                self.assertEqual(self.client.post(f"/api/riders/{rider['id']}/offers/{offs[0]['offer_id']}/accept", headers=rhdr).status_code, 200)
                break
            time.sleep(0.05)

        # Order 2 from same restaurant going along same corridor -> batched!
        oid2 = self._make_ready_order(c2["token"], rest["id"], rest["token"], "batch-2", drop_lat=12.983, drop_lng=77.607)
        batched_offer = None
        for _ in range(25):
            offs = self.client.get(f"/api/riders/{rider['id']}/offers", headers=rhdr).json()["offers"]
            if offs:
                batched_offer = offs[0]
                self.assertEqual(self.client.post(f"/api/riders/{rider['id']}/offers/{batched_offer['offer_id']}/accept", headers=rhdr).status_code, 200)
                break
            time.sleep(0.05)

        self.assertIsNotNone(batched_offer)
        self.assertEqual(batched_offer["batch_order_id"], oid1)
        o1 = self.client.get(f"/api/orders/{oid1}", headers={"Authorization": f"Bearer {c1['token']}"}).json()
        o2 = self.client.get(f"/api/orders/{oid2}", headers={"Authorization": f"Bearer {c2['token']}"}).json()
        self.assertIsNotNone(o1["batch_id"])
        self.assertEqual(o1["batch_id"], o2["batch_id"])
        self.assertTrue(self.app.state.db.verify_invariants()["all_ok"])


if __name__ == "__main__":
    unittest.main()
