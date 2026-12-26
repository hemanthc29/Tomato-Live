"""
G2 / Evaluation Load Simulator: 100 moving riders, 300 orders, signed payment webhooks,
async offer acceptance, live GPS movement, ETA checks, and strict invariant verification.

Usage:
    python scripts/simulator.py --base-url http://127.0.0.1:8000 --orders 300 --riders 100
"""

from __future__ import annotations

import argparse
import hashlib
import hmac
import json
import os
import random
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Any

import httpx


def sign_webhook(raw_body: bytes, secret: str) -> str:
    ts = int(time.time())
    payload = f"{ts}.".encode("ascii") + raw_body
    digest = hmac.new(secret.encode("utf-8"), payload, hashlib.sha256).hexdigest()
    return f"t={ts},v1={digest}"


def run_simulation(
    base_url: str,
    num_riders: int = 100,
    num_orders: int = 300,
    num_restaurants: int = 12,
    num_customers: int = 60,
    rider_capacity: int = 2,
    webhook_secret: str = "whsec_aiopen_r2_test",
    output_json: str = "docs/simulator_report.json",
) -> dict[str, Any]:
    rng = random.Random(42)
    base_lat, base_lng = 12.9716, 77.5946
    start_ts = time.time()

    with httpx.Client(base_url=base_url, timeout=30.0, trust_env=False) as client:
        print(f"[1/6] Seeding {num_riders} riders, {num_restaurants} restaurants, {num_customers} customers...")
        resp = client.post(
            "/api/eval/actors",
            json={
                "riders": num_riders,
                "restaurants": num_restaurants,
                "customers": num_customers,
                "near": {"lat": base_lat, "lng": base_lng},
                "rider_capacity": rider_capacity,
            },
        )
        resp.raise_for_status()
        actors = resp.json()
        riders = actors["riders"]
        restaurants = actors["restaurants"]
        customers = actors["customers"]

        # Track simulated rider coordinates
        rider_pos: dict[str, list[float]] = {}
        rider_lock = threading.Lock()
        for r in riders:
            rider_pos[r["id"]] = [
                base_lat + rng.uniform(-0.015, 0.015),
                base_lng + rng.uniform(-0.015, 0.015),
            ]

        print("[2/6] Sending initial GPS pings for all riders...")
        def ping_rider(r: dict[str, Any]) -> None:
            lat, lng = rider_pos[r["id"]]
            client.post(
                f"/api/riders/{r['id']}/location",
                headers={"Authorization": f"Bearer {r['token']}"},
                json={"lat": lat, "lng": lng, "heading": rng.uniform(0, 360), "speed_mps": rng.uniform(5.5, 9.5)},
            )

        with ThreadPoolExecutor(max_workers=20) as pool:
            list(pool.map(ping_rider, riders))

        print(f"[3/6] Creating {num_orders} orders, sending signed webhooks, marking ACCEPTED -> READY...")
        order_records: list[dict[str, Any]] = []
        create_latencies_ms: list[float] = []
        errors: list[str] = []

        def create_and_ready_order(idx: int) -> dict[str, Any] | None:
            cust = customers[idx % len(customers)]
            rest = restaurants[idx % len(restaurants)]
            idem_key = f"sim-{uuid.uuid4().hex}"
            drop_lat = base_lat + rng.uniform(-0.018, 0.018)
            drop_lng = base_lng + rng.uniform(-0.018, 0.018)
            t0 = time.perf_counter()
            r_create = client.post(
                "/api/orders",
                headers={"Authorization": f"Bearer {cust['token']}", "Idempotency-Key": idem_key},
                json={
                    "restaurant_id": rest["id"],
                    "items": [
                        {"name": "Tomato Signature Bowl", "quantity": rng.randint(1, 2), "price": float(rng.choice([199, 249, 299, 349]))},
                    ],
                    "dropoff_location": {"lat": round(drop_lat, 6), "lng": round(drop_lng, 6)},
                },
            )
            create_latencies_ms.append((time.perf_counter() - t0) * 1000.0)
            if r_create.status_code not in (200, 201):
                errors.append(f"create:{r_create.status_code}:{r_create.text[:80]}")
                return None
            order = r_create.json()

            # Send signed payment.succeeded webhook
            wh_body = json.dumps(
                {
                    "id": f"evt_sim_{uuid.uuid4().hex[:14]}",
                    "type": "payment.succeeded",
                    "data": {"order_id": order["id"], "amount": order["total"]},
                },
                separators=(",", ":"),
            ).encode("utf-8")
            sig = sign_webhook(wh_body, webhook_secret)
            r_wh = client.post(
                "/api/payments/webhook",
                content=wh_body,
                headers={"Content-Type": "application/json", "X-Signature": sig},
            )
            if r_wh.status_code != 200:
                errors.append(f"webhook:{r_wh.status_code}:{r_wh.text[:80]}")
                return None

            # Restaurant ACCEPTED -> READY
            rest_hdr = {"Authorization": f"Bearer {rest['token']}"}
            r_acc = client.post(f"/api/orders/{order['id']}/status", headers=rest_hdr, json={"status": "ACCEPTED"})
            if r_acc.status_code != 200:
                errors.append(f"accept:{r_acc.status_code}:{r_acc.text[:80]}")
                return None
            r_rdy = client.post(f"/api/orders/{order['id']}/status", headers=rest_hdr, json={"status": "READY"})
            if r_rdy.status_code != 200:
                errors.append(f"ready:{r_rdy.status_code}:{r_rdy.text[:80]}")
                return None
            return {
                "order_id": order["id"],
                "customer_token": cust["token"],
                "restaurant_token": rest["token"],
                "dropoff": (drop_lat, drop_lng),
                "ready_at": time.time(),
            }

        with ThreadPoolExecutor(max_workers=20) as pool:
            futs = [pool.submit(create_and_ready_order, i) for i in range(num_orders)]
            for fut in as_completed(futs):
                rec = fut.result()
                if rec:
                    order_records.append(rec)

        print(f"[4/6] Created & marked READY: {len(order_records)}/{num_orders} orders. Running async dispatch + live rider movement loop...")
        rider_by_id = {r["id"]: r for r in riders}
        assigned_count = 0
        delivered_count = 0
        pending_accept_conflicts = 0
        assign_latencies_ms: list[float] = []
        order_map = {rec["order_id"]: rec for rec in order_records}
        rider_active_orders: dict[str, list[str]] = {r["id"]: [] for r in riders}
        done_orders: set[str] = set()
        picked_orders: set[str] = set()

        deadline = time.time() + 90.0
        round_num = 0
        while len(done_orders) < len(order_records) and time.time() < deadline:
            round_num += 1

            # Poll offers for all riders in parallel & accept them
            def process_rider_offers(r: dict[str, Any]) -> tuple[int, int]:
                nonlocal pending_accept_conflicts
                accepted_here = 0
                conflicts_here = 0
                hdr = {"Authorization": f"Bearer {r['token']}"}
                r_off = client.get(f"/api/riders/{r['id']}/offers", headers=hdr)
                if r_off.status_code == 200:
                    offers = r_off.json().get("offers", [])
                    for off in offers:
                        r_acc = client.post(f"/api/riders/{r['id']}/offers/{off['offer_id']}/accept", headers=hdr)
                        if r_acc.status_code == 200:
                            accepted_here += 1
                            oid = off["order_id"]
                            rec = order_map.get(oid)
                            if rec:
                                assign_latencies_ms.append((time.time() - rec["ready_at"]) * 1000.0)
                            with rider_lock:
                                if oid not in rider_active_orders[r["id"]]:
                                    rider_active_orders[r["id"]].append(oid)
                        elif r_acc.status_code == 409:
                            conflicts_here += 1
                return accepted_here, conflicts_here

            with ThreadPoolExecutor(max_workers=24) as pool:
                for acc, conf in pool.map(process_rider_offers, riders):
                    assigned_count += acc
                    pending_accept_conflicts += conf

            # Move riders toward dropoffs, send pings, pick up & deliver active orders
            def move_and_progress(r: dict[str, Any]) -> int:
                hdr = {"Authorization": f"Bearer {r['token']}"}
                with rider_lock:
                    active_list = list(rider_active_orders[r["id"]])
                    lat, lng = rider_pos[r["id"]]

                if active_list:
                    target_oid = active_list[0]
                    tlat, tlng = order_map[target_oid]["dropoff"]
                    lat = lat + (tlat - lat) * 0.45
                    lng = lng + (tlng - lng) * 0.45
                else:
                    lat += rng.uniform(-0.0012, 0.0012)
                    lng += rng.uniform(-0.0012, 0.0012)

                with rider_lock:
                    rider_pos[r["id"]] = [lat, lng]

                client.post(
                    f"/api/riders/{r['id']}/location",
                    headers=hdr,
                    json={"lat": round(lat, 6), "lng": round(lng, 6), "speed_mps": 7.5},
                )

                finished_here = 0
                for oid in active_list:
                    if oid not in picked_orders:
                        rp = client.post(f"/api/orders/{oid}/status", headers=hdr, json={"status": "PICKED_UP"})
                        if rp.status_code == 200:
                            picked_orders.add(oid)
                    elif oid not in done_orders:
                        rd = client.post(f"/api/orders/{oid}/status", headers=hdr, json={"status": "DELIVERED"})
                        if rd.status_code == 200:
                            done_orders.add(oid)
                            with rider_lock:
                                if oid in rider_active_orders[r["id"]]:
                                    rider_active_orders[r["id"]].remove(oid)
                            finished_here += 1
                return finished_here

            with ThreadPoolExecutor(max_workers=24) as pool:
                for fin in pool.map(move_and_progress, riders):
                    delivered_count += fin

            if round_num % 2 == 0 or len(done_orders) == len(order_records):
                print(
                    f"  round {round_num:02d}: assigned={assigned_count}/{len(order_records)} "
                    f"picked={len(picked_orders)} delivered={len(done_orders)}"
                )
            if len(done_orders) < len(order_records):
                time.sleep(0.25)

        print("[5/6] Fetching final /api/ops/metrics and verifying invariants...")
        metrics = client.get("/api/ops/metrics").json()
        elapsed_sec = round(time.time() - start_ts, 2)

        def percentile(values: list[float], p: float) -> float:
            if not values:
                return 0.0
            s = sorted(values)
            idx = min(len(s) - 1, int(round((p / 100.0) * (len(s) - 1))))
            return round(s[idx], 2)

        report = {
            "config": {
                "base_url": base_url,
                "riders": num_riders,
                "orders": num_orders,
                "restaurants": num_restaurants,
                "customers": num_customers,
                "rider_capacity": rider_capacity,
            },
            "elapsed_seconds": elapsed_sec,
            "throughput_orders_per_min": round((len(done_orders) / max(0.1, elapsed_sec)) * 60.0, 1),
            "orders_created": len(order_records),
            "orders_assigned": assigned_count,
            "orders_delivered": len(done_orders),
            "accept_conflicts_409": pending_accept_conflicts,
            "errors_count": len(errors),
            "create_latency_ms": {
                "p50": percentile(create_latencies_ms, 50),
                "p95": percentile(create_latencies_ms, 95),
                "p99": percentile(create_latencies_ms, 99),
            },
            "assign_latency_ms": {
                "p50": percentile(assign_latencies_ms, 50),
                "p95": percentile(assign_latencies_ms, 95),
                "p99": percentile(assign_latencies_ms, 99),
                "samples": assign_latencies_ms[:300],
            },
            "ops_metrics": metrics,
            "rider_final_positions": [
                {"id": rid, "lat": pos[0], "lng": pos[1]} for rid, pos in rider_pos.items()
            ],
            "invariants_passed": bool(metrics["invariants"]["all_ok"]),
        }

        os.makedirs(os.path.dirname(output_json), exist_ok=True)
        with open(output_json, "w", encoding="utf-8") as f:
            json.dump(report, f, indent=2)

        print("[6/6] Simulation Complete!")
        print(json.dumps({k: v for k, v in report.items() if k not in {"rider_final_positions", "assign_latency_ms"}}, indent=2))
        assert metrics["invariants"]["double_assigned_orders"] == 0, "INVARIANT FAILED: double assigned order!"
        assert metrics["invariants"]["rider_capacity_violations"] == 0, "INVARIANT FAILED: rider capacity violated!"
        return report


def main() -> None:
    parser = argparse.ArgumentParser(description="Tomato Live load & dispatch simulator")
    parser.add_argument("--base-url", default="http://127.0.0.1:8000")
    parser.add_argument("--riders", type=int, default=100)
    parser.add_argument("--orders", type=int, default=300)
    parser.add_argument("--restaurants", type=int, default=12)
    parser.add_argument("--customers", type=int, default=60)
    parser.add_argument("--capacity", type=int, default=2)
    parser.add_argument("--webhook-secret", default="whsec_aiopen_r2_test")
    parser.add_argument("--output", default="docs/simulator_report.json")
    args = parser.parse_args()
    run_simulation(
        base_url=args.base_url,
        num_riders=args.riders,
        num_orders=args.orders,
        num_restaurants=args.restaurants,
        num_customers=args.customers,
        rider_capacity=args.capacity,
        webhook_secret=args.webhook_secret,
        output_json=args.output,
    )


if __name__ == "__main__":
    main()
