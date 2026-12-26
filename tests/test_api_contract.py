"""Comprehensive API contract tests covering M1-M7, eval hooks, webhooks, SSE/WS, and AI support."""

from __future__ import annotations

import hashlib
import hmac
import json
import os
import tempfile
import time
import unittest

from fastapi.testclient import TestClient

from app.config import Settings
from app.main import create_app


def _sign(body: bytes, secret: str = "whsec_aiopen_r2_test", ts: int | None = None) -> str:
    t = int(time.time()) if ts is None else ts
    sig = hmac.new(secret.encode("utf-8"), f"{t}.".encode("ascii") + body, hashlib.sha256).hexdigest()
    return f"t={t},v1={sig}"


class TomatoLiveAPIContractTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmpdir = tempfile.TemporaryDirectory()
        self.db_path = os.path.join(self.tmpdir.name, "test.db")
        self.settings = Settings(
            database_path=self.db_path,
            enable_eval_hooks=True,
            payment_webhook_secret="whsec_aiopen_r2_test",
            offer_timeout_seconds=30.0,
            rider_offline_after_seconds=60.0,
            seed_demo_data=False,
            enable_rate_limit=True,
            rate_limit_requests=500,
        )
        self.app = create_app(self.settings)
        self.client_ctx = TestClient(self.app)
        self.client = self.client_ctx.__enter__()

    def tearDown(self) -> None:
        self.client_ctx.__exit__(None, None, None)
        self.tmpdir.cleanup()

    def _seed_actors(self, riders: int = 2, restaurants: int = 1, customers: int = 2, capacity: int = 2):
        res = self.client.post(
            "/api/eval/actors",
            json={
                "riders": riders,
                "restaurants": restaurants,
                "customers": customers,
                "near": {"lat": 12.9716, "lng": 77.5946},
                "rider_capacity": capacity,
            },
        )
        self.assertEqual(res.status_code, 200, res.text)
        return res.json()

    def _create_order(self, cust_token: str, rest_id: str, idem_key: str, price: float = 250.0):
        res = self.client.post(
            "/api/orders",
            headers={"Authorization": f"Bearer {cust_token}", "Idempotency-Key": idem_key},
            json={
                "restaurant_id": rest_id,
                "items": [{"name": "Masala Dosa", "quantity": 1, "price": price}],
                "dropoff_location": {"lat": 12.9810, "lng": 77.6040},
            },
        )
        return res

    def _pay_order(self, order_id: str, amount: float, event_id: str = "evt_pay_001", secret: str = "whsec_aiopen_r2_test", ts: int | None = None):
        raw = json.dumps(
            {"id": event_id, "type": "payment.succeeded", "data": {"order_id": order_id, "amount": amount}},
            separators=(",", ":"),
        ).encode("utf-8")
        return self.client.post(
            "/api/payments/webhook",
            content=raw,
            headers={"Content-Type": "application/json", "X-Signature": _sign(raw, secret=secret, ts=ts)},
        )

    def test_m1_auth_roles_validation_and_error_envelope(self) -> None:
        # Missing token returns consistent error envelope
        r = self.client.get("/api/orders/ord_missing")
        self.assertEqual(r.status_code, 401)
        body = r.json()
        self.assertIn("error", body)
        self.assertEqual(body["error"]["code"], "UNAUTHORIZED")
        self.assertIn("request_id", body["error"])

        # Register & login
        reg = self.client.post(
            "/api/auth/register",
            json={"email": "alice@test.dev", "password": "password123", "name": "Alice", "role": "customer"},
        )
        self.assertEqual(reg.status_code, 201)
        tok = reg.json()["token"]

        login = self.client.post("/api/auth/login", json={"email": "alice@test.dev", "password": "password123"})
        self.assertEqual(login.status_code, 200)

        # Bad validation returns unified 422 envelope
        bad = self.client.post(
            "/api/orders",
            headers={"Authorization": f"Bearer {tok}", "Idempotency-Key": "bad-1"},
            json={"restaurant_id": ""},
        )
        self.assertEqual(bad.status_code, 422)
        self.assertEqual(bad.json()["error"]["code"], "VALIDATION_ERROR")

    def test_m2_idempotency_and_state_machine_with_payment_gate(self) -> None:
        actors = self._seed_actors(riders=1, restaurants=1, customers=2)
        c1, c2 = actors["customers"]
        rest = actors["restaurants"][0]

        # Missing Idempotency-Key rejected
        no_key = self.client.post(
            "/api/orders",
            headers={"Authorization": f"Bearer {c1['token']}"},
            json={"restaurant_id": rest["id"], "items": [{"name": "Pasta", "quantity": 1, "price": 200}]},
        )
        self.assertEqual(no_key.status_code, 400)

        # Duplicate order with same Idempotency-Key returns same order ID
        o1 = self._create_order(c1["token"], rest["id"], "idem-abc-123", price=250.0)
        self.assertEqual(o1.status_code, 201)
        o2 = self._create_order(c1["token"], rest["id"], "idem-abc-123", price=250.0)
        self.assertEqual(o2.status_code, 200)
        self.assertEqual(o1.json()["id"], o2.json()["id"])
        self.assertEqual(o2.headers.get("X-Idempotent-Replay"), "true")

        # Same key with different payload -> 409 conflict
        conflict = self._create_order(c1["token"], rest["id"], "idem-abc-123", price=999.0)
        self.assertEqual(conflict.status_code, 409)
        self.assertEqual(conflict.json()["error"]["code"], "IDEMPOTENCY_CONFLICT")

        order = o1.json()
        oid = order["id"]
        rest_hdr = {"Authorization": f"Bearer {rest['token']}"}

        # Other customer cannot view order
        peek = self.client.get(f"/api/orders/{oid}", headers={"Authorization": f"Bearer {c2['token']}"})
        self.assertEqual(peek.status_code, 403)

        # M6: Cannot accept before payment succeeds
        acc_unpaid = self.client.post(f"/api/orders/{oid}/status", headers=rest_hdr, json={"status": "ACCEPTED"})
        self.assertEqual(acc_unpaid.status_code, 409)
        self.assertEqual(acc_unpaid.json()["error"]["code"], "PAYMENT_REQUIRED")

        # Illegal jump PLACED -> DELIVERED rejected
        jump = self.client.post(f"/api/orders/{oid}/status", headers=rest_hdr, json={"status": "DELIVERED"})
        self.assertEqual(jump.status_code, 409)
        self.assertEqual(jump.json()["error"]["code"], "INVALID_TRANSITION")

        # Pay order via signed webhook
        wh = self._pay_order(oid, order["total"], event_id="evt_valid_1")
        self.assertEqual(wh.status_code, 200)
        self.assertFalse(wh.json()["duplicate"])

        # Replayed webhook with same event ID is idempotent
        wh_dup = self._pay_order(oid, order["total"], event_id="evt_valid_1")
        self.assertEqual(wh_dup.status_code, 200)
        self.assertTrue(wh_dup.json()["duplicate"])

        # Now ACCEPTED -> READY succeeds
        self.assertEqual(
            self.client.post(f"/api/orders/{oid}/status", headers=rest_hdr, json={"status": "ACCEPTED"}).status_code, 200
        )
        self.assertEqual(
            self.client.post(f"/api/orders/{oid}/status", headers=rest_hdr, json={"status": "READY"}).status_code, 200
        )

        # Customer cannot cancel once READY
        bad_cancel = self.client.post(
            f"/api/orders/{oid}/status",
            headers={"Authorization": f"Bearer {c1['token']}"},
            json={"status": "CANCELLED"},
        )
        self.assertEqual(bad_cancel.status_code, 409)

    def test_m6_forged_replayed_and_amount_mismatch_webhooks(self) -> None:
        actors = self._seed_actors(riders=1, restaurants=1, customers=1)
        cust = actors["customers"][0]
        rest = actors["restaurants"][0]
        order = self._create_order(cust["token"], rest["id"], "wh-test-1").json()

        # Forged signature
        forged = self._pay_order(order["id"], order["total"], event_id="evt_forged", secret="wrong_secret")
        self.assertEqual(forged.status_code, 401)
        self.assertEqual(forged.json()["error"]["code"], "INVALID_SIGNATURE")

        # Stale timestamp replay (>300s old)
        stale = self._pay_order(order["id"], order["total"], event_id="evt_stale", ts=int(time.time()) - 900)
        self.assertEqual(stale.status_code, 401)
        self.assertEqual(stale.json()["error"]["code"], "WEBHOOK_TIMESTAMP_EXPIRED")

        # Amount mismatch
        bad_amt = self._pay_order(order["id"], 1.0, event_id="evt_bad_amt")
        self.assertEqual(bad_amt.status_code, 400)
        self.assertEqual(bad_amt.json()["error"]["code"], "AMOUNT_MISMATCH")

    def test_full_e2e_dispatch_tracking_ws_and_ai_support(self) -> None:
        actors = self._seed_actors(riders=2, restaurants=1, customers=1)
        rider = actors["riders"][0]
        rest = actors["restaurants"][0]
        cust = actors["customers"][0]

        # Ping rider close to restaurant
        r_loc = self.client.post(
            f"/api/riders/{rider['id']}/location",
            headers={"Authorization": f"Bearer {rider['token']}"},
            json={"lat": 12.9718, "lng": 77.5948, "speed_mps": 7.0},
        )
        self.assertEqual(r_loc.status_code, 200)

        order = self._create_order(cust["token"], rest["id"], "e2e-1").json()
        oid = order["id"]
        self.assertEqual(self._pay_order(oid, order["total"], event_id="evt_e2e_1").status_code, 200)

        rest_hdr = {"Authorization": f"Bearer {rest['token']}"}
        self.client.post(f"/api/orders/{oid}/status", headers=rest_hdr, json={"status": "ACCEPTED"})
        self.client.post(f"/api/orders/{oid}/status", headers=rest_hdr, json={"status": "READY"})

        # Wait briefly for async dispatch worker
        offers = []
        target_rider = None
        for _ in range(30):
            for candidate in actors["riders"]:
                resp = self.client.get(
                    f"/api/riders/{candidate['id']}/offers",
                    headers={"Authorization": f"Bearer {candidate['token']}"},
                )
                found = resp.json().get("offers", [])
                if found:
                    offers = found
                    target_rider = candidate
                    break
            if offers:
                break
            time.sleep(0.05)

        self.assertTrue(len(offers) >= 1, "Expected async dispatch worker to issue an offer")
        offer_id = offers[0]["offer_id"]
        self.assertEqual(offers[0]["order_id"], oid)

        rider_hdr = {"Authorization": f"Bearer {target_rider['token']}"}
        acc = self.client.post(f"/api/riders/{target_rider['id']}/offers/{offer_id}/accept", headers=rider_hdr)
        self.assertEqual(acc.status_code, 200, acc.text)

        # Pick up & update location -> verify live ETA + WebSocket snapshot
        self.assertEqual(
            self.client.post(f"/api/orders/{oid}/status", headers=rider_hdr, json={"status": "PICKED_UP"}).status_code,
            200,
        )
        self.client.post(
            f"/api/riders/{target_rider['id']}/location",
            headers=rider_hdr,
            json={"lat": 12.9760, "lng": 77.5990, "speed_mps": 8.0},
        )

        # WebSocket tracking receives snapshot
        with self.client.websocket_connect(f"/ws/orders/{oid}?token={cust['token']}") as ws:
            msg = ws.receive_json()
            self.assertEqual(msg["event"], "snapshot")
            self.assertEqual(msg["data"]["status"], "PICKED_UP")
            self.assertIsNotNone(msg["data"]["eta_seconds"])

        # M7 AI Support grounded answer with tool calls
        sup = self.client.post(
            "/api/support/ask",
            headers={"Authorization": f"Bearer {cust['token']}"},
            json={"order_id": oid, "question": "Where is my order and why is it late?"},
        )
        self.assertEqual(sup.status_code, 200, sup.text)
        sdata = sup.json()
        self.assertEqual(sdata["order_status"], "PICKED_UP")
        self.assertTrue(sdata["grounded"])
        self.assertIn("PICKED_UP", sdata["answer"])
        tool_names = [tc["tool"] for tc in sdata["tool_calls"]]
        self.assertIn("get_order", tool_names)
        self.assertIn("get_rider_location", tool_names)
        self.assertIn("classify_delay_reason", tool_names)

        # Deliver order & verify rider capacity freed
        self.assertEqual(
            self.client.post(f"/api/orders/{oid}/status", headers=rider_hdr, json={"status": "DELIVERED"}).status_code,
            200,
        )
        inv = self.app.state.db.verify_invariants()
        self.assertTrue(inv["all_ok"], inv)

    def test_openapi_docs_served(self) -> None:
        self.assertEqual(self.client.get("/docs").status_code, 200)
        schema = self.client.get("/openapi.json").json()
        self.assertIn("/api/orders", schema["paths"])
        self.assertIn("/api/eval/actors", schema["paths"])
        self.assertIn("/api/payments/webhook", schema["paths"])
        self.assertIn("/api/orders/{order_id}/track", schema["paths"])


if __name__ == "__main__":
    unittest.main()
