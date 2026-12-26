"""Seed a vivid active city snapshot so the Live Ops Dashboard immediately displays live traffic."""

from __future__ import annotations

import hashlib
import hmac
import json
import os
import random
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from fastapi.testclient import TestClient


def seed_snapshot(db_path: str = "data/tomato_live.db") -> None:
    os.environ["DATABASE_PATH"] = db_path
    for ext in ("", "-shm", "-wal"):
        if os.path.exists(db_path + ext):
            try:
                os.remove(db_path + ext)
            except PermissionError:
                pass

    from app.config import Settings
    from app.main import create_app

    settings = Settings(
        database_path=db_path,
        enable_eval_hooks=True,
        payment_webhook_secret="whsec_aiopen_r2_test",
        seed_demo_data=True,
        enable_rate_limit=False,
        enable_batching=True,
        enable_surge=True,
    )
    app = create_app(settings)
    rng = random.Random(7)

    with TestClient(app) as client:
        actors = client.post(
            "/api/eval/actors",
            json={
                "riders": 28,
                "restaurants": 6,
                "customers": 18,
                "near": {"lat": 12.9716, "lng": 77.5946},
                "rider_capacity": 2,
            },
        ).json()
        riders = actors["riders"]
        rests = actors["restaurants"]
        custs = actors["customers"]

        for r in riders:
            client.post(
                f"/api/riders/{r['id']}/location",
                headers={"Authorization": f"Bearer {r['token']}"},
                json={
                    "lat": 12.9716 + rng.uniform(-0.014, 0.014),
                    "lng": 77.5946 + rng.uniform(-0.014, 0.014),
                    "speed_mps": round(rng.uniform(5.5, 9.0), 2),
                },
            )

        created = []
        for i in range(18):
            c = custs[i % len(custs)]
            rest = rests[i % len(rests)]
            dlat = 12.9716 + rng.uniform(-0.015, 0.015)
            dlng = 77.5946 + rng.uniform(-0.015, 0.015)
            order = client.post(
                "/api/orders",
                headers={"Authorization": f"Bearer {c['token']}", "Idempotency-Key": f"demo-{i}"},
                json={
                    "restaurant_id": rest["id"],
                    "items": [{"name": "Signature Biryani", "quantity": rng.randint(1, 2), "price": rng.choice([249.0, 329.0, 199.0])}],
                    "dropoff_location": {"lat": round(dlat, 6), "lng": round(dlng, 6)},
                },
            ).json()
            raw = json.dumps(
                {"id": f"evt_demo_{i}", "type": "payment.succeeded", "data": {"order_id": order["id"], "amount": order["total"]}},
                separators=(",", ":"),
            ).encode("utf-8")
            t = int(time.time())
            sig = hmac.new(b"whsec_aiopen_r2_test", f"{t}.".encode("ascii") + raw, hashlib.sha256).hexdigest()
            client.post("/api/payments/webhook", content=raw, headers={"Content-Type": "application/json", "X-Signature": f"t={t},v1={sig}"})
            created.append((order, rest, c))

        for i, (order, rest, _c) in enumerate(created):
            rh = {"Authorization": f"Bearer {rest['token']}"}
            if i < 2:
                continue
            client.post(f"/api/orders/{order['id']}/status", headers=rh, json={"status": "ACCEPTED"})
            if i < 5:
                continue
            client.post(f"/api/orders/{order['id']}/status", headers=rh, json={"status": "READY"})

        time.sleep(0.8)
        for r in riders:
            rh = {"Authorization": f"Bearer {r['token']}"}
            offs = client.get(f"/api/riders/{r['id']}/offers", headers=rh).json()["offers"]
            for idx, off in enumerate(offs):
                acc = client.post(f"/api/riders/{r['id']}/offers/{off['offer_id']}/accept", headers=rh)
                if acc.status_code == 200:
                    if idx == 0 and hash(off["order_id"]) % 4 != 0:
                        client.post(f"/api/orders/{off['order_id']}/status", headers=rh, json={"status": "PICKED_UP"})
                    if hash(off["order_id"]) % 3 == 0:
                        client.post(f"/api/orders/{off['order_id']}/status", headers=rh, json={"status": "PICKED_UP"})
                        client.post(f"/api/orders/{off['order_id']}/status", headers=rh, json={"status": "DELIVERED"})

        app.state.dispatch.flush_locations_sync()
        metrics = client.get("/api/ops/metrics").json()
        print("Seeded active demo DB:", json.dumps(metrics["orders_by_status"]), "invariants_ok:", metrics["invariants"]["all_ok"])


if __name__ == "__main__":
    seed_snapshot()
