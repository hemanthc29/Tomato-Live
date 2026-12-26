"""Tomato Live FastAPI application: Order API, Async Dispatch, Realtime Tracking, Payments & AI Support."""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import random
import time
import uuid
from contextlib import asynccontextmanager
from typing import Any

from fastapi import Depends, FastAPI, Header, Query, Request, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles

from app.ai_support import AISupportService, classify_delay_reason
from app.config import Settings, load_settings
from app.db import Database
from app.dispatch import DispatchService
from app.errors import AppError, register_exception_handlers
from app.geo import RiderGeoIndex, estimate_eta_seconds, haversine_km
from app.models import (
    CreateOrderRequest,
    EvalActorsRequest,
    LoginRequest,
    RegisterRequest,
    RiderAvailabilityRequest,
    RiderLocationRequest,
    SupportAskRequest,
    SupportAskResponse,
    UpdateOrderStatusRequest,
)
from app.rate_limit import RateLimitMiddleware, SlidingWindowRateLimiter
from app.realtime import RealtimeHub, format_sse
from app.security import (
    create_access_token,
    decode_access_token,
    hash_password,
    verify_password,
    verify_webhook_signature,
)
from app.state_machine import validate_transition

BASE_DELIVERY_FEE = 35.0
PER_KM_DELIVERY_FEE = 9.0
STATIC_DIR = os.path.join(os.path.dirname(__file__), "static")


def _new_id(prefix: str) -> str:
    return f"{prefix}_{uuid.uuid4().hex[:12]}"


def _fingerprint_order(customer_id: str, payload: dict[str, Any]) -> str:
    canonical = json.dumps({"customer_id": customer_id, "payload": payload}, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def create_app(custom_settings: Settings | None = None) -> FastAPI:
    settings = custom_settings or load_settings()
    db = Database(settings.database_path)
    geo = RiderGeoIndex(
        cell_deg=settings.spatial_cell_deg,
        offline_after_seconds=settings.rider_offline_after_seconds,
        redis_url=settings.redis_url,
    )
    realtime = RealtimeHub()
    dispatch = DispatchService(db=db, geo=geo, realtime=realtime, settings=settings)
    ai_support = AISupportService(db=db, geo=geo, settings=settings)
    limiter = SlidingWindowRateLimiter(
        max_requests=settings.rate_limit_requests,
        window_seconds=settings.rate_limit_window_seconds,
    )

    if settings.seed_demo_data and (os.getenv("VERCEL") or os.getenv("AWS_LAMBDA_FUNCTION_NAME")):
        db.seed_demo_data(settings.default_city_lat, settings.default_city_lng)
        dispatch._hydrate_state()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        realtime.bind_loop(asyncio.get_running_loop())
        if settings.seed_demo_data:
            db.seed_demo_data(settings.default_city_lat, settings.default_city_lng)
        dispatch.start()
        yield
        await dispatch.stop()
        db.close()

    openapi_tags = [
        {"name": "System", "description": "Health, readiness, and live dashboard"},
        {"name": "Auth", "description": "JWT registration, login, and role inspection"},
        {"name": "Orders", "description": "Idempotent order creation, state machine transitions, and retrieval"},
        {"name": "Riders", "description": "High-frequency location pings, availability, offers, and atomic acceptance"},
        {"name": "Realtime", "description": "SSE and WebSocket live order tracking with dynamic ETA"},
        {"name": "Payments", "description": "Signed, replay-protected, idempotent payment webhook"},
        {"name": "AI Support", "description": "Grounded tool-calling support assistant and ops delay classifier"},
        {"name": "Ops", "description": "Surge multiplier, queue metrics, invariants, and dashboard snapshot"},
        {"name": "Eval Hooks", "description": "Automated evaluation actor seeding (env-flagged)"},
    ]

    app = FastAPI(
        title=settings.app_name,
        version=settings.app_version,
        description=(
            "Order dispatch and live tracking backend for **Tomato Live** (50,000 orders/day scale). "
            "Includes JWT RBAC, strict order state machine, idempotent order creation, spatial hash/Redis GEO "
            "rider index with 60s offline detection, async queue-driven dispatch with 30s offer timeout, "
            "route batching, surge-aware assignment, SSE/WebSocket live tracking, HMAC payment webhooks, "
            "and grounded tool-calling AI support."
        ),
        openapi_tags=openapi_tags,
        docs_url="/docs",
        redoc_url="/redoc",
        openapi_url="/openapi.json",
        lifespan=lifespan,
    )

    # Expose services on app.state for tests & inspection
    app.state.settings = settings
    app.state.db = db
    app.state.geo = geo
    app.state.realtime = realtime
    app.state.dispatch = dispatch
    app.state.ai_support = ai_support
    app.state.limiter = limiter

    # Middleware
    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )
    app.add_middleware(RateLimitMiddleware, limiter=limiter, enabled=settings.enable_rate_limit)

    @app.middleware("http")
    async def attach_request_id(request: Request, call_next):
        request.state.request_id = request.headers.get("X-Request-Id") or str(uuid.uuid4())
        response = await call_next(request)
        response.headers["X-Request-Id"] = request.state.request_id
        return response

    register_exception_handlers(app)

    if os.path.isdir(STATIC_DIR):
        app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")

    # --- Auth dependencies ---

    def _extract_token(authorization: str | None, query_token: str | None = None) -> str:
        if authorization:
            parts = authorization.split(" ", 1)
            if len(parts) == 2 and parts[0].lower() == "bearer" and parts[1].strip():
                return parts[1].strip()
            raise AppError("UNAUTHORIZED", "Authorization header must use Bearer scheme.", status_code=401)
        if query_token:
            return query_token.strip()
        raise AppError("UNAUTHORIZED", "Authentication token is required.", status_code=401)

    def get_current_user(
        authorization: str | None = Header(default=None),
        token: str | None = Query(default=None),
    ) -> dict[str, Any]:
        raw = _extract_token(authorization, token)
        return decode_access_token(raw, settings.jwt_secret)

    def require_roles(*roles: str):
        allowed = frozenset(roles)

        def checker(user: dict[str, Any] = Depends(get_current_user)) -> dict[str, Any]:
            if user["role"] not in allowed:
                raise AppError("FORBIDDEN", f"Role '{user['role']}' is not allowed for this action.", status_code=403)
            return user

        return checker

    def _get_order_or_404(order_id: str) -> dict[str, Any]:
        row = db.fetch_one("SELECT * FROM orders WHERE id = ?", (order_id,))
        if not row:
            raise AppError("ORDER_NOT_FOUND", f"Order '{order_id}' not found.", status_code=404)
        return row

    def _rider_location_dict(rider_id: str | None) -> dict[str, Any] | None:
        if not rider_id:
            return None
        pt = geo.get(rider_id)
        if pt is not None:
            return {
                "rider_id": pt.rider_id,
                "lat": pt.lat,
                "lng": pt.lng,
                "heading": pt.heading,
                "speed_mps": pt.speed_mps,
                "is_online": pt.is_online and (time.time() - pt.updated_at <= settings.rider_offline_after_seconds),
                "updated_at": pt.updated_at,
            }
        row = db.fetch_one(
            "SELECT id, lat, lng, heading, speed_mps, is_online, last_ping_at FROM riders WHERE id = ?",
            (rider_id,),
        )
        if not row or row["lat"] is None:
            return None
        ts = float(row["last_ping_at"] or 0.0)
        return {
            "rider_id": row["id"],
            "lat": float(row["lat"]),
            "lng": float(row["lng"]),
            "heading": row["heading"],
            "speed_mps": row["speed_mps"],
            "is_online": bool(row["is_online"]) and (time.time() - ts <= settings.rider_offline_after_seconds),
            "updated_at": ts,
        }

    def _authorize_order_read(order: dict[str, Any], user: dict[str, Any]) -> None:
        role = user["role"]
        uid = user["sub"]
        if role == "admin":
            return
        if role == "customer" and order["customer_id"] == uid:
            return
        if role == "restaurant" and order["restaurant_id"] == uid:
            return
        if role == "rider" and order.get("assigned_rider_id") == uid:
            return
        # Allow riders to peek an order if they have a pending offer for it
        if role == "rider":
            offer = db.fetch_one(
                "SELECT id FROM dispatch_offers WHERE order_id = ? AND rider_id = ? AND status = 'PENDING' LIMIT 1",
                (order["id"], uid),
            )
            if offer:
                return
        raise AppError("FORBIDDEN", "You do not have permission to view this order.", status_code=403)

    # --- System & Dashboard ---

    @app.get("/", tags=["System"], include_in_schema=False)
    async def root_dashboard():
        index_path = os.path.join(STATIC_DIR, "index.html")
        if os.path.exists(index_path):
            return FileResponse(index_path)
        return {"service": settings.app_name, "version": settings.app_version, "docs": "/docs"}

    @app.get("/health", tags=["System"])
    async def health():
        return {
            "status": "ok",
            "service": settings.app_name,
            "version": settings.app_version,
            "timestamp": time.time(),
        }

    @app.get("/ready", tags=["System"])
    async def ready():
        invariants = db.verify_invariants()
        queued = db.fetch_one("SELECT COUNT(*) AS cnt FROM dispatch_jobs WHERE status = 'QUEUED'")
        return {
            "status": "ready" if invariants["all_ok"] else "degraded",
            "geo_backend": geo.backend_name,
            "dispatch_queue_depth": int(queued["cnt"] if queued else 0),
            "invariants": invariants,
        }

    # --- Auth Routes ---

    @app.post("/api/auth/register", status_code=201, tags=["Auth"])
    async def register(body: RegisterRequest):
        now = time.time()
        email = body.email.strip().lower()
        existing = db.fetch_one("SELECT id FROM users WHERE email = ?", (email,))
        if existing:
            raise AppError("EMAIL_EXISTS", "An account with this email already exists.", status_code=409)

        prefix = {"customer": "cust", "restaurant": "rest", "rider": "rider", "admin": "admin"}[body.role]
        user_id = _new_id(prefix)
        pw_hash = hash_password(body.password)
        lat = body.lat if body.lat is not None else settings.default_city_lat
        lng = body.lng if body.lng is not None else settings.default_city_lng

        with db.write_tx() as conn:
            conn.execute(
                "INSERT INTO users (id, email, password_hash, name, role, created_at) VALUES (?, ?, ?, ?, ?, ?)",
                (user_id, email, pw_hash, body.name.strip(), body.role, now),
            )
            if body.role == "restaurant":
                conn.execute(
                    """
                    INSERT INTO restaurants (id, owner_user_id, name, lat, lng, cuisine, avg_prep_seconds, is_open, created_at)
                    VALUES (?, ?, ?, ?, ?, 'Multi-Cuisine', 360, 1, ?)
                    """,
                    (user_id, user_id, body.name.strip(), lat, lng, now),
                )
            elif body.role == "rider":
                conn.execute(
                    """
                    INSERT INTO riders (id, user_id, name, capacity, active_orders, is_available, is_online, lat, lng, last_ping_at, created_at)
                    VALUES (?, ?, ?, ?, 0, 1, 1, ?, ?, ?, ?)
                    """,
                    (user_id, user_id, body.name.strip(), body.capacity, lat, lng, now, now),
                )

        if body.role == "rider":
            geo.upsert(user_id, lat, lng, updated_at=now, is_online=True, mark_dirty=False)

        token = create_access_token(user_id, body.role, settings.jwt_secret, settings.jwt_exp_seconds, {"name": body.name.strip()})
        return {
            "id": user_id,
            "email": email,
            "name": body.name.strip(),
            "role": body.role,
            "token": token,
        }

    @app.post("/api/auth/login", tags=["Auth"])
    async def login(body: LoginRequest):
        email = body.email.strip().lower()
        user = db.fetch_one("SELECT * FROM users WHERE email = ?", (email,))
        if not user or not user.get("password_hash") or not verify_password(body.password, user["password_hash"]):
            raise AppError("INVALID_CREDENTIALS", "Invalid email or password.", status_code=401)
        token = create_access_token(
            user["id"], user["role"], settings.jwt_secret, settings.jwt_exp_seconds, {"name": user["name"]}
        )
        return {
            "id": user["id"],
            "email": user["email"],
            "name": user["name"],
            "role": user["role"],
            "token": token,
        }

    @app.get("/api/auth/me", tags=["Auth"])
    async def me(user: dict[str, Any] = Depends(get_current_user)):
        profile = db.fetch_one("SELECT id, email, name, role, created_at FROM users WHERE id = ?", (user["sub"],))
        return {
            "id": user["sub"],
            "role": user["role"],
            "name": profile["name"] if profile else user.get("name"),
            "email": profile["email"] if profile else None,
        }

    # --- Eval Hook (EXACT CONTRACT) ---

    @app.post("/api/eval/actors", tags=["Eval Hooks"])
    async def create_eval_actors(body: EvalActorsRequest):
        if not settings.enable_eval_hooks:
            raise AppError("EVAL_HOOKS_DISABLED", "Evaluation hooks are disabled on this deployment.", status_code=404)

        now = time.time()
        rng = random.Random()
        base_lat = body.near.lat
        base_lng = body.near.lng

        riders_out: list[dict[str, Any]] = []
        restaurants_out: list[dict[str, Any]] = []
        customers_out: list[dict[str, Any]] = []

        with db.write_tx() as conn:
            for i in range(body.riders):
                rid = _new_id("rider")
                lat = base_lat + rng.uniform(-0.008, 0.008)
                lng = base_lng + rng.uniform(-0.008, 0.008)
                conn.execute(
                    "INSERT INTO users (id, email, password_hash, name, role, created_at) VALUES (?, ?, NULL, ?, 'rider', ?)",
                    (rid, f"{rid}@eval.local", f"Eval Rider {i + 1}", now),
                )
                conn.execute(
                    """
                    INSERT INTO riders (id, user_id, name, capacity, active_orders, is_available, is_online, lat, lng, heading, speed_mps, last_ping_at, created_at)
                    VALUES (?, ?, ?, ?, 0, 1, 1, ?, ?, 0.0, 6.5, ?, ?)
                    """,
                    (rid, rid, f"Eval Rider {i + 1}", body.rider_capacity, lat, lng, now, now),
                )
                riders_out.append(
                    {
                        "id": rid,
                        "token": create_access_token(rid, "rider", settings.jwt_secret, settings.jwt_exp_seconds),
                        "capacity": body.rider_capacity,
                    }
                )
                geo.upsert(rid, lat, lng, heading=0.0, speed_mps=6.5, updated_at=now, is_online=True, mark_dirty=False)

            for i in range(body.restaurants):
                rest_id = _new_id("rest")
                lat = base_lat + rng.uniform(-0.005, 0.005)
                lng = base_lng + rng.uniform(-0.005, 0.005)
                conn.execute(
                    "INSERT INTO users (id, email, password_hash, name, role, created_at) VALUES (?, ?, NULL, ?, 'restaurant', ?)",
                    (rest_id, f"{rest_id}@eval.local", f"Eval Restaurant {i + 1}", now),
                )
                conn.execute(
                    """
                    INSERT INTO restaurants (id, owner_user_id, name, lat, lng, cuisine, avg_prep_seconds, is_open, created_at)
                    VALUES (?, ?, ?, ?, ?, 'Fast Casual', 300, 1, ?)
                    """,
                    (rest_id, rest_id, f"Eval Restaurant {i + 1}", lat, lng, now),
                )
                restaurants_out.append(
                    {
                        "id": rest_id,
                        "token": create_access_token(rest_id, "restaurant", settings.jwt_secret, settings.jwt_exp_seconds),
                    }
                )

            for i in range(body.customers):
                cust_id = _new_id("cust")
                conn.execute(
                    "INSERT INTO users (id, email, password_hash, name, role, created_at) VALUES (?, ?, NULL, ?, 'customer', ?)",
                    (cust_id, f"{cust_id}@eval.local", f"Eval Customer {i + 1}", now),
                )
                customers_out.append(
                    {
                        "id": cust_id,
                        "token": create_access_token(cust_id, "customer", settings.jwt_secret, settings.jwt_exp_seconds),
                    }
                )

        return {
            "riders": riders_out,
            "restaurants": restaurants_out,
            "customers": customers_out,
        }

    # --- Restaurants ---

    @app.get("/api/restaurants", tags=["Orders"])
    async def list_restaurants():
        rows = db.fetch_all(
            "SELECT id, name, lat, lng, cuisine, avg_prep_seconds, is_open FROM restaurants ORDER BY created_at DESC LIMIT 200"
        )
        return {"restaurants": rows}

    # --- Orders ---

    @app.post("/api/orders", status_code=201, tags=["Orders"])
    async def create_order(
        body: CreateOrderRequest,
        idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
        user: dict[str, Any] = Depends(require_roles("customer", "admin")),
    ):
        if not idempotency_key or not idempotency_key.strip():
            raise AppError(
                "MISSING_IDEMPOTENCY_KEY",
                "The Idempotency-Key header is required when creating an order.",
                status_code=400,
            )
        idem_key = idempotency_key.strip()
        if len(idem_key) > 200:
            raise AppError("INVALID_IDEMPOTENCY_KEY", "Idempotency-Key must be <= 200 characters.", status_code=400)

        customer_id = user["sub"]
        restaurant = db.fetch_one("SELECT * FROM restaurants WHERE id = ?", (body.restaurant_id,))
        if not restaurant:
            raise AppError("RESTAURANT_NOT_FOUND", f"Restaurant '{body.restaurant_id}' not found.", status_code=404)

        if body.dropoff_location is not None:
            drop_lat = body.dropoff_location.lat
            drop_lng = body.dropoff_location.lng
        elif body.dropoff_lat is not None and body.dropoff_lng is not None:
            drop_lat = body.dropoff_lat
            drop_lng = body.dropoff_lng
        else:
            # Default dropoff near restaurant if omitted by minimal test clients
            drop_lat = round(float(restaurant["lat"]) + 0.012, 6)
            drop_lng = round(float(restaurant["lng"]) + 0.010, 6)

        items_payload = [item.model_dump() for item in body.items]
        fingerprint = _fingerprint_order(
            customer_id,
            {
                "restaurant_id": body.restaurant_id,
                "items": items_payload,
                "dropoff_lat": round(drop_lat, 5),
                "dropoff_lng": round(drop_lng, 5),
            },
        )

        # Fast-path idempotency check
        existing = db.fetch_one(
            "SELECT * FROM orders WHERE customer_id = ? AND idempotency_key = ?",
            (customer_id, idem_key),
        )
        if existing:
            if existing["request_fingerprint"] != fingerprint:
                raise AppError(
                    "IDEMPOTENCY_CONFLICT",
                    "Idempotency-Key was already used with a different order payload.",
                    status_code=409,
                )
            return JSONResponse(
                status_code=200,
                content=db.serialize_order(existing),
                headers={"X-Idempotent-Replay": "true"},
            )

        subtotal = round(sum(item.price * item.quantity for item in body.items), 2)
        trip_km = haversine_km(float(restaurant["lat"]), float(restaurant["lng"]), drop_lat, drop_lng)
        surge = dispatch.compute_surge_multiplier()["surge_multiplier"]
        delivery_fee = round((BASE_DELIVERY_FEE + trip_km * PER_KM_DELIVERY_FEE) * surge, 2)
        total = round(subtotal + delivery_fee, 2)
        now = time.time()
        order_id = _new_id("ord")
        eta_sec = estimate_eta_seconds(
            status="PLACED",
            rider_lat=None,
            rider_lng=None,
            restaurant_lat=float(restaurant["lat"]),
            restaurant_lng=float(restaurant["lng"]),
            dropoff_lat=drop_lat,
            dropoff_lng=drop_lng,
            default_speed_kmh=settings.avg_rider_speed_kmh,
        )

        try:
            with db.write_tx() as conn:
                conn.execute(
                    """
                    INSERT INTO orders (
                        id, customer_id, restaurant_id, status, payment_status,
                        idempotency_key, request_fingerprint, items_json,
                        subtotal, delivery_fee, surge_multiplier, total,
                        dropoff_lat, dropoff_lng, dropoff_address,
                        restaurant_lat, restaurant_lng, notes,
                        eta_seconds, eta_at, placed_at, updated_at
                    ) VALUES (?, ?, ?, 'PLACED', 'PENDING', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        order_id,
                        customer_id,
                        body.restaurant_id,
                        idem_key,
                        fingerprint,
                        json.dumps(items_payload),
                        subtotal,
                        delivery_fee,
                        surge,
                        total,
                        drop_lat,
                        drop_lng,
                        body.dropoff_address,
                        float(restaurant["lat"]),
                        float(restaurant["lng"]),
                        body.notes,
                        eta_sec,
                        now + eta_sec if eta_sec is not None else None,
                        now,
                        now,
                    ),
                )
                db.record_order_event(
                    conn,
                    order_id,
                    "order_placed",
                    {"total": total, "surge_multiplier": surge, "items_count": len(items_payload)},
                    actor_id=customer_id,
                    actor_role=user["role"],
                    ts=now,
                )
                created_row = dict(conn.execute("SELECT * FROM orders WHERE id = ?", (order_id,)).fetchone())
        except Exception as exc:
            # Handle simultaneous duplicate request racing past fast-path check
            dup = db.fetch_one(
                "SELECT * FROM orders WHERE customer_id = ? AND idempotency_key = ?",
                (customer_id, idem_key),
            )
            if dup:
                if dup["request_fingerprint"] != fingerprint:
                    raise AppError(
                        "IDEMPOTENCY_CONFLICT",
                        "Idempotency-Key was already used with a different order payload.",
                        status_code=409,
                    ) from exc
                return JSONResponse(
                    status_code=200,
                    content=db.serialize_order(dup),
                    headers={"X-Idempotent-Replay": "true"},
                )
            raise

        serialized = db.serialize_order(created_row)
        realtime.publish_order_event(order_id, "order_placed", serialized)
        return serialized

    @app.get("/api/orders", tags=["Orders"])
    async def list_orders(
        status: str | None = Query(default=None),
        limit: int = Query(default=50, ge=1, le=200),
        user: dict[str, Any] = Depends(get_current_user),
    ):
        role = user["role"]
        uid = user["sub"]
        clauses: list[str] = []
        params: list[Any] = []
        if role == "customer":
            clauses.append("customer_id = ?")
            params.append(uid)
        elif role == "restaurant":
            clauses.append("restaurant_id = ?")
            params.append(uid)
        elif role == "rider":
            clauses.append("assigned_rider_id = ?")
            params.append(uid)
        if status:
            clauses.append("status = ?")
            params.append(status.upper())

        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        params.append(limit)
        rows = db.fetch_all(f"SELECT * FROM orders {where_sql} ORDER BY placed_at DESC LIMIT ?", tuple(params))
        return {"orders": [db.serialize_order(r) for r in rows]}

    @app.get("/api/orders/{order_id}", tags=["Orders"])
    async def get_order(order_id: str, user: dict[str, Any] = Depends(get_current_user)):
        order = _get_order_or_404(order_id)
        _authorize_order_read(order, user)
        rider_loc = _rider_location_dict(order.get("assigned_rider_id"))
        data = db.serialize_order(order, include_events=True, rider_location=rider_loc)
        offers = db.fetch_all(
            "SELECT id AS offer_id, rider_id, status, distance_km, expires_at FROM dispatch_offers WHERE order_id = ? ORDER BY created_at DESC LIMIT 10",
            (order_id,),
        )
        delay_code, delay_explanation = classify_delay_reason(data, data.get("events", []), offers, rider_loc)
        data["delay_classification"] = delay_code
        data["delay_explanation"] = delay_explanation
        return data

    @app.post("/api/orders/{order_id}/status", tags=["Orders"])
    async def update_order_status(
        order_id: str,
        body: UpdateOrderStatusRequest,
        user: dict[str, Any] = Depends(get_current_user),
    ):
        now = time.time()
        target = body.status
        enqueue_dispatch = False
        freed_rider_id: str | None = None
        unlink_rider_id: str | None = None

        with db.write_tx() as conn:
            order = conn.execute("SELECT * FROM orders WHERE id = ?", (order_id,)).fetchone()
            if not order:
                raise AppError("ORDER_NOT_FOUND", f"Order '{order_id}' not found.", status_code=404)

            validate_transition(
                current_status=order["status"],
                target_status=target,
                actor_role=user["role"],
                actor_id=user["sub"],
                order_customer_id=order["customer_id"],
                order_restaurant_id=order["restaurant_id"],
                assigned_rider_id=order["assigned_rider_id"],
                payment_status=order["payment_status"],
            )

            updates: dict[str, Any] = {"status": target, "updated_at": now}
            rider_loc = _rider_location_dict(order["assigned_rider_id"])

            if target == "ACCEPTED":
                updates["accepted_at"] = now
            elif target == "READY":
                updates["ready_at"] = now
                if order["assigned_rider_id"] is None:
                    enqueue_dispatch = True
            elif target == "PICKED_UP":
                updates["picked_up_at"] = now
            elif target == "DELIVERED":
                updates["delivered_at"] = now
                updates["eta_seconds"] = 0
                updates["eta_at"] = now
                if order["assigned_rider_id"]:
                    conn.execute(
                        "UPDATE riders SET active_orders = MAX(0, active_orders - 1) WHERE id = ?",
                        (order["assigned_rider_id"],),
                    )
                    freed_rider_id = order["assigned_rider_id"]
                    unlink_rider_id = order["assigned_rider_id"]
            elif target == "CANCELLED":
                updates["cancelled_at"] = now
                updates["cancellation_reason"] = body.reason or f"Cancelled by {user['role']}"
                updates["eta_seconds"] = 0
                updates["eta_at"] = now
                if order["payment_status"] == "SUCCEEDED":
                    updates["payment_status"] = "REFUNDED"
                # Cancel any pending dispatch offers & jobs
                conn.execute(
                    "UPDATE dispatch_offers SET status = 'CANCELLED', responded_at = ? WHERE order_id = ? AND status = 'PENDING'",
                    (now, order_id),
                )
                conn.execute(
                    "UPDATE dispatch_jobs SET status = 'DONE', updated_at = ? WHERE order_id = ? AND status IN ('QUEUED', 'PROCESSING')",
                    (now, order_id),
                )
                if order["assigned_rider_id"]:
                    conn.execute(
                        "UPDATE riders SET active_orders = MAX(0, active_orders - 1) WHERE id = ?",
                        (order["assigned_rider_id"],),
                    )
                    freed_rider_id = order["assigned_rider_id"]
                    unlink_rider_id = order["assigned_rider_id"]

            if target in {"ACCEPTED", "READY", "PICKED_UP"}:
                eta_sec = estimate_eta_seconds(
                    status=target,
                    rider_lat=rider_loc["lat"] if rider_loc else None,
                    rider_lng=rider_loc["lng"] if rider_loc else None,
                    restaurant_lat=float(order["restaurant_lat"]),
                    restaurant_lng=float(order["restaurant_lng"]),
                    dropoff_lat=float(order["dropoff_lat"]),
                    dropoff_lng=float(order["dropoff_lng"]),
                    speed_mps=rider_loc.get("speed_mps") if rider_loc else None,
                    default_speed_kmh=settings.avg_rider_speed_kmh,
                )
                updates["eta_seconds"] = eta_sec
                updates["eta_at"] = now + eta_sec if eta_sec is not None else None

            set_clause = ", ".join(f"{col} = ?" for col in updates)
            conn.execute(f"UPDATE orders SET {set_clause} WHERE id = ?", (*updates.values(), order_id))
            db.record_order_event(
                conn,
                order_id,
                f"status_{target.lower()}",
                {"from": order["status"], "to": target, "reason": body.reason},
                actor_id=user["sub"],
                actor_role=user["role"],
                ts=now,
            )
            fresh_row = dict(conn.execute("SELECT * FROM orders WHERE id = ?", (order_id,)).fetchone())

        if unlink_rider_id:
            realtime.unlink_rider_order(unlink_rider_id, order_id)

        # Dispatch NEVER runs inside the HTTP request; enqueue durable async job instead!
        if enqueue_dispatch:
            dispatch.enqueue_order(order_id)

        # Wake worker if a rider just freed capacity
        if freed_rider_id:
            dispatch._wakeup.set()

        serialized = db.serialize_order(fresh_row, rider_location=_rider_location_dict(fresh_row.get("assigned_rider_id")))
        realtime.publish_order_event(order_id, "status_changed", serialized)
        return serialized

    # --- Riders ---

    @app.get("/api/riders", tags=["Riders"])
    async def list_riders(user: dict[str, Any] = Depends(require_roles("admin", "restaurant"))):
        now = time.time()
        cutoff = now - settings.rider_offline_after_seconds
        rows = db.fetch_all("SELECT * FROM riders ORDER BY created_at DESC LIMIT 300")
        out = []
        for r in rows:
            pt = geo.get(r["id"])
            last_ping = pt.updated_at if pt else (r["last_ping_at"] or 0.0)
            is_online = bool(pt.is_online if pt else r["is_online"]) and last_ping >= cutoff
            out.append(
                {
                    "id": r["id"],
                    "name": r["name"],
                    "capacity": r["capacity"],
                    "active_orders": r["active_orders"],
                    "is_available": bool(r["is_available"]),
                    "is_online": is_online,
                    "lat": pt.lat if pt else r["lat"],
                    "lng": pt.lng if pt else r["lng"],
                    "speed_mps": pt.speed_mps if pt else r["speed_mps"],
                    "seconds_since_ping": round(max(0.0, now - last_ping), 1) if last_ping else None,
                }
            )
        return {"riders": out}

    @app.get("/api/riders/nearby", tags=["Riders"])
    async def nearby_riders(
        lat: float = Query(..., ge=-90.0, le=90.0),
        lng: float = Query(..., ge=-180.0, le=180.0),
        radius_km: float = Query(default=5.0, gt=0.0, le=50.0),
        limit: int = Query(default=25, ge=1, le=200),
    ):
        found = geo.find_nearby(lat=lat, lng=lng, radius_km=radius_km, limit=limit)
        return {
            "geo_backend": geo.backend_name,
            "riders": [
                {
                    "id": rid,
                    "distance_km": round(dist, 3),
                    "lat": pt.lat,
                    "lng": pt.lng,
                    "speed_mps": pt.speed_mps,
                    "updated_at": pt.updated_at,
                }
                for rid, dist, pt in found
            ],
        }

    @app.post("/api/riders/{rider_id}/location", tags=["Riders"])
    async def update_rider_location(
        rider_id: str,
        body: RiderLocationRequest,
        user: dict[str, Any] = Depends(require_roles("rider", "admin")),
    ):
        if user["role"] == "rider" and user["sub"] != rider_id:
            raise AppError("FORBIDDEN", "Riders may only update their own location.", status_code=403)

        rider = db.fetch_one("SELECT id, is_available, active_orders, capacity FROM riders WHERE id = ?", (rider_id,))
        if not rider:
            raise AppError("RIDER_NOT_FOUND", f"Rider '{rider_id}' not found.", status_code=404)

        now = time.time()
        ping_ts = body.timestamp if body.timestamp is not None else now
        is_online = (now - ping_ts) <= settings.rider_offline_after_seconds

        # Hot path: O(1) spatial hash grid update + optional Redis GEO write (batched DB flush runs async)
        pt = geo.upsert(
            rider_id=rider_id,
            lat=body.lat,
            lng=body.lng,
            heading=body.heading,
            speed_mps=body.speed_mps,
            updated_at=ping_ts,
            is_online=is_online,
            mark_dirty=True,
        )

        # Wake dispatch worker when a rider comes online with free capacity
        if is_online and rider["is_available"] and rider["active_orders"] < rider["capacity"]:
            dispatch._wakeup.set()

        # O(1) reverse-map lookup: only recompute ETA & fan out if rider carries active orders!
        active_order_ids = realtime.get_orders_for_rider(rider_id)
        updated_orders: list[dict[str, Any]] = []
        if active_order_ids:
            for oid in active_order_ids:
                order = db.fetch_one(
                    "SELECT id, status, restaurant_lat, restaurant_lng, dropoff_lat, dropoff_lng FROM orders WHERE id = ?",
                    (oid,),
                )
                if not order or order["status"] not in {"READY", "PICKED_UP"}:
                    realtime.unlink_rider_order(rider_id, oid)
                    continue
                eta_sec = estimate_eta_seconds(
                    status=order["status"],
                    rider_lat=body.lat,
                    rider_lng=body.lng,
                    restaurant_lat=float(order["restaurant_lat"]),
                    restaurant_lng=float(order["restaurant_lng"]),
                    dropoff_lat=float(order["dropoff_lat"]),
                    dropoff_lng=float(order["dropoff_lng"]),
                    speed_mps=body.speed_mps,
                    default_speed_kmh=settings.avg_rider_speed_kmh,
                )
                eta_at = now + eta_sec if eta_sec is not None else None
                db.execute(
                    "UPDATE orders SET eta_seconds = ?, eta_at = ?, updated_at = ? WHERE id = ?",
                    (eta_sec, eta_at, now, oid),
                )
                event_payload = {
                    "order_id": oid,
                    "rider_id": rider_id,
                    "status": order["status"],
                    "location": {"lat": body.lat, "lng": body.lng, "heading": body.heading, "speed_mps": body.speed_mps},
                    "eta_seconds": eta_sec,
                    "eta_at": eta_at,
                    "updated_at": ping_ts,
                }
                realtime.publish_order_event(oid, "location_updated", event_payload)
                updated_orders.append({"order_id": oid, "eta_seconds": eta_sec})

        return {
            "ok": True,
            "rider_id": rider_id,
            "lat": pt.lat,
            "lng": pt.lng,
            "is_online": is_online,
            "updated_at": pt.updated_at,
            "active_orders_updated": updated_orders,
        }

    @app.post("/api/riders/{rider_id}/availability", tags=["Riders"])
    async def update_rider_availability(
        rider_id: str,
        body: RiderAvailabilityRequest,
        user: dict[str, Any] = Depends(require_roles("rider", "admin")),
    ):
        if user["role"] == "rider" and user["sub"] != rider_id:
            raise AppError("FORBIDDEN", "Riders may only update their own availability.", status_code=403)
        changed = db.execute(
            "UPDATE riders SET is_available = ? WHERE id = ?",
            (1 if body.is_available else 0, rider_id),
        )
        if changed == 0:
            raise AppError("RIDER_NOT_FOUND", f"Rider '{rider_id}' not found.", status_code=404)
        geo.set_online(rider_id, body.is_available)
        if body.is_available:
            dispatch._wakeup.set()
        return {"rider_id": rider_id, "is_available": body.is_available}

    @app.get("/api/riders/{rider_id}/offers", tags=["Riders"])
    async def get_rider_offers(
        rider_id: str,
        user: dict[str, Any] = Depends(require_roles("rider", "admin")),
    ):
        if user["role"] == "rider" and user["sub"] != rider_id:
            raise AppError("FORBIDDEN", "Riders may only view their own offers.", status_code=403)
        rider = db.fetch_one("SELECT id FROM riders WHERE id = ?", (rider_id,))
        if not rider:
            raise AppError("RIDER_NOT_FOUND", f"Rider '{rider_id}' not found.", status_code=404)
        offers = dispatch.list_rider_offers(rider_id)
        return {"offers": offers}

    @app.post("/api/riders/{rider_id}/offers/{offer_id}/accept", tags=["Riders"])
    async def accept_rider_offer(
        rider_id: str,
        offer_id: str,
        user: dict[str, Any] = Depends(require_roles("rider", "admin")),
    ):
        if user["role"] == "rider" and user["sub"] != rider_id:
            raise AppError("FORBIDDEN", "Riders may only accept their own offers.", status_code=403)
        return dispatch.accept_offer(rider_id=rider_id, offer_id=offer_id)

    @app.post("/api/riders/{rider_id}/offers/{offer_id}/reject", tags=["Riders"])
    async def reject_rider_offer(
        rider_id: str,
        offer_id: str,
        user: dict[str, Any] = Depends(require_roles("rider", "admin")),
    ):
        if user["role"] == "rider" and user["sub"] != rider_id:
            raise AppError("FORBIDDEN", "Riders may only reject their own offers.", status_code=403)
        return dispatch.reject_offer(rider_id=rider_id, offer_id=offer_id)

    # --- Realtime Tracking (SSE + WebSocket) ---

    @app.get("/api/orders/{order_id}/track", tags=["Realtime"])
    async def track_order_sse(
        order_id: str,
        request: Request,
        user: dict[str, Any] = Depends(get_current_user),
    ):
        order = _get_order_or_404(order_id)
        _authorize_order_read(order, user)
        queue = realtime.subscribe_order(order_id)

        async def event_stream():
            try:
                initial_snapshot = db.serialize_order(
                    _get_order_or_404(order_id),
                    rider_location=_rider_location_dict(order.get("assigned_rider_id")),
                )
                yield format_sse("snapshot", initial_snapshot, event_id="0")
                seq = 1
                while True:
                    if await request.is_disconnected():
                        break
                    try:
                        message = await asyncio.wait_for(queue.get(), timeout=settings.sse_heartbeat_seconds)
                        yield format_sse(message["event"], message["data"], event_id=str(seq))
                        seq += 1
                    except asyncio.TimeoutError:
                        yield format_sse("heartbeat", {"order_id": order_id, "timestamp": time.time()})
            finally:
                realtime.unsubscribe_order(order_id, queue)

        return StreamingResponse(
            event_stream(),
            media_type="text/event-stream",
            headers={
                "Cache-Control": "no-cache",
                "Connection": "keep-alive",
                "X-Accel-Buffering": "no",
            },
        )

    @app.websocket("/ws/orders/{order_id}")
    async def track_order_ws(websocket: WebSocket, order_id: str):
        query_token = websocket.query_params.get("token")
        auth_header = websocket.headers.get("authorization")
        try:
            raw_token = _extract_token(auth_header, query_token)
            user = decode_access_token(raw_token, settings.jwt_secret)
            order = _get_order_or_404(order_id)
            _authorize_order_read(order, user)
        except AppError as exc:
            await websocket.close(code=4401 if exc.status_code == 401 else 4403, reason=exc.message)
            return

        await websocket.accept()
        queue = realtime.subscribe_order(order_id)
        try:
            snapshot = db.serialize_order(
                _get_order_or_404(order_id),
                rider_location=_rider_location_dict(order.get("assigned_rider_id")),
            )
            await websocket.send_json({"event": "snapshot", "order_id": order_id, "data": snapshot})
            while True:
                try:
                    msg = await asyncio.wait_for(queue.get(), timeout=settings.sse_heartbeat_seconds)
                    await websocket.send_json(msg)
                except asyncio.TimeoutError:
                    await websocket.send_json({"event": "heartbeat", "order_id": order_id, "timestamp": time.time()})
        except WebSocketDisconnect:
            pass
        finally:
            realtime.unsubscribe_order(order_id, queue)

    # --- Payments Webhook (EXACT CONTRACT) ---

    @app.post("/api/payments/webhook", tags=["Payments"])
    async def payment_webhook(
        request: Request,
        x_signature: str | None = Header(default=None, alias="X-Signature"),
    ):
        raw_body = await request.body()
        # Verify HMAC-SHA256("<t>.<raw_body>") + replay tolerance window
        verify_webhook_signature(
            raw_body=raw_body,
            signature_header=x_signature,
            secret=settings.payment_webhook_secret,
            tolerance_seconds=settings.webhook_tolerance_seconds,
        )

        try:
            payload = json.loads(raw_body.decode("utf-8"))
        except Exception as exc:
            raise AppError("INVALID_JSON", "Webhook body must be valid JSON.", status_code=400) from exc

        event_id = payload.get("id")
        event_type = payload.get("type")
        data = payload.get("data") or {}
        order_id = data.get("order_id")
        amount = data.get("amount")

        if not event_id or not event_type or not order_id:
            raise AppError(
                "INVALID_WEBHOOK_PAYLOAD",
                "Webhook requires id, type, and data.order_id.",
                status_code=400,
            )

        now = time.time()
        with db.write_tx() as conn:
            # Strict webhook idempotency
            already = conn.execute("SELECT event_id FROM webhook_events WHERE event_id = ?", (str(event_id),)).fetchone()
            if already:
                return {"ok": True, "duplicate": True, "event_id": str(event_id), "order_id": order_id}

            order = conn.execute("SELECT * FROM orders WHERE id = ?", (order_id,)).fetchone()
            if not order:
                raise AppError("ORDER_NOT_FOUND", f"Order '{order_id}' referenced by webhook not found.", status_code=404)

            if event_type == "payment.succeeded":
                if amount is not None and abs(float(amount) - float(order["total"])) > 0.01:
                    raise AppError(
                        "AMOUNT_MISMATCH",
                        f"Webhook amount {amount} does not match order total {order['total']}.",
                        status_code=400,
                        details={"expected": float(order["total"]), "received": float(amount)},
                    )
                conn.execute(
                    """
                    UPDATE orders
                    SET payment_status = 'SUCCEEDED', payment_event_id = ?, paid_at = COALESCE(paid_at, ?), updated_at = ?
                    WHERE id = ?
                    """,
                    (str(event_id), now, now, order_id),
                )
                db.record_order_event(
                    conn,
                    order_id,
                    "payment_succeeded",
                    {"event_id": str(event_id), "amount": float(amount if amount is not None else order["total"])},
                    actor_role="payment_webhook",
                    ts=now,
                )
            elif event_type == "payment.failed":
                conn.execute(
                    "UPDATE orders SET payment_status = 'FAILED', payment_event_id = ?, updated_at = ? WHERE id = ?",
                    (str(event_id), now, order_id),
                )
                db.record_order_event(
                    conn,
                    order_id,
                    "payment_failed",
                    {"event_id": str(event_id)},
                    actor_role="payment_webhook",
                    ts=now,
                )
            elif event_type == "payment.refunded":
                conn.execute(
                    "UPDATE orders SET payment_status = 'REFUNDED', updated_at = ? WHERE id = ?",
                    (now, order_id),
                )
                db.record_order_event(
                    conn,
                    order_id,
                    "payment_refunded",
                    {"event_id": str(event_id)},
                    actor_role="payment_webhook",
                    ts=now,
                )
            else:
                raise AppError("UNSUPPORTED_EVENT_TYPE", f"Unsupported payment event type '{event_type}'.", status_code=400)

            conn.execute(
                """
                INSERT INTO webhook_events (event_id, event_type, order_id, payload_json, processed_at)
                VALUES (?, ?, ?, ?, ?)
                """,
                (str(event_id), event_type, order_id, raw_body.decode("utf-8"), now),
            )
            fresh_order = dict(conn.execute("SELECT * FROM orders WHERE id = ?", (order_id,)).fetchone())

        serialized = db.serialize_order(fresh_order)
        realtime.publish_order_event(order_id, "payment_updated", serialized)
        return {
            "ok": True,
            "duplicate": False,
            "event_id": str(event_id),
            "order_id": order_id,
            "payment_status": serialized["payment_status"],
            "status": serialized["status"],
        }

    # --- AI Support (M7) ---

    @app.post("/api/support/ask", response_model=SupportAskResponse, tags=["AI Support"])
    async def support_ask(
        body: SupportAskRequest,
        user: dict[str, Any] = Depends(get_current_user),
    ):
        return ai_support.ask(
            question=body.question,
            actor_id=user["sub"],
            actor_role=user["role"],
            order_id=body.order_id,
        )

    # --- Ops, Surge & Dashboard Snapshot ---

    @app.get("/api/ops/surge", tags=["Ops"])
    async def get_surge():
        return dispatch.compute_surge_multiplier()

    @app.get("/api/ops/metrics", tags=["Ops"])
    async def get_ops_metrics():
        status_rows = db.fetch_all("SELECT status, COUNT(*) AS cnt FROM orders GROUP BY status")
        orders_by_status = {r["status"]: int(r["cnt"]) for r in status_rows}
        lat_rows = db.fetch_all(
            "SELECT latency_ms FROM dispatch_metrics WHERE kind = 'offer_dispatched' ORDER BY id DESC LIMIT 500"
        )
        latencies = sorted(float(r["latency_ms"]) for r in lat_rows)

        def pct(values: list[float], p: float) -> float:
            if not values:
                return 0.0
            idx = min(len(values) - 1, int(round((p / 100.0) * (len(values) - 1))))
            return round(values[idx], 2)

        batched_row = db.fetch_one("SELECT COUNT(*) AS cnt FROM orders WHERE batch_id IS NOT NULL")
        queue_row = db.fetch_one("SELECT COUNT(*) AS cnt FROM dispatch_jobs WHERE status = 'QUEUED'")
        pending_offers_row = db.fetch_one(
            "SELECT COUNT(*) AS cnt FROM dispatch_offers WHERE status = 'PENDING' AND expires_at > ?",
            (time.time(),),
        )
        expired_offers_row = db.fetch_one("SELECT COUNT(*) AS cnt FROM dispatch_offers WHERE status = 'EXPIRED'")

        # Delay classification breakdown across active orders
        active_orders = db.fetch_all("SELECT * FROM orders WHERE status NOT IN ('DELIVERED', 'CANCELLED') LIMIT 200")
        delay_breakdown: dict[str, int] = {}
        for o in active_orders:
            code, _ = classify_delay_reason(db.serialize_order(o), [], [], _rider_location_dict(o.get("assigned_rider_id")))
            delay_breakdown[code] = delay_breakdown.get(code, 0) + 1

        return {
            "orders_by_status": orders_by_status,
            "total_orders": sum(orders_by_status.values()),
            "batched_orders": int(batched_row["cnt"] if batched_row else 0),
            "dispatch_queue_depth": int(queue_row["cnt"] if queue_row else 0),
            "pending_offers": int(pending_offers_row["cnt"] if pending_offers_row else 0),
            "expired_offers": int(expired_offers_row["cnt"] if expired_offers_row else 0),
            "dispatch_latency_ms": {
                "samples": len(latencies),
                "p50": pct(latencies, 50),
                "p95": pct(latencies, 95),
                "p99": pct(latencies, 99),
            },
            "geo": geo.stats(),
            "realtime": realtime.stats(),
            "surge": dispatch.compute_surge_multiplier(),
            "rate_limit_blocked": limiter.total_blocked,
            "delay_breakdown": delay_breakdown,
            "invariants": db.verify_invariants(),
        }

    @app.get("/api/ops/snapshot", tags=["Ops"])
    async def get_ops_snapshot():
        now = time.time()
        cutoff = now - settings.rider_offline_after_seconds
        restaurants = db.fetch_all("SELECT id, name, lat, lng, cuisine FROM restaurants LIMIT 100")
        rider_rows = db.fetch_all(
            "SELECT id, name, capacity, active_orders, is_available, is_online, lat, lng, speed_mps, last_ping_at FROM riders LIMIT 200"
        )
        riders = []
        for r in rider_rows:
            pt = geo.get(r["id"])
            last_ping = pt.updated_at if pt else float(r["last_ping_at"] or 0.0)
            riders.append(
                {
                    "id": r["id"],
                    "name": r["name"],
                    "capacity": r["capacity"],
                    "active_orders": r["active_orders"],
                    "is_online": bool(pt.is_online if pt else r["is_online"]) and last_ping >= cutoff,
                    "lat": pt.lat if pt else r["lat"],
                    "lng": pt.lng if pt else r["lng"],
                }
            )
        orders_rows = db.fetch_all("SELECT * FROM orders ORDER BY updated_at DESC LIMIT 40")
        orders = [db.serialize_order(o, rider_location=_rider_location_dict(o.get("assigned_rider_id"))) for o in orders_rows]
        metrics = await get_ops_metrics()
        return {
            "timestamp": now,
            "restaurants": restaurants,
            "riders": riders,
            "orders": orders,
            "recent_events": realtime.recent_events(25),
            "metrics": metrics,
        }

    return app


app = create_app()
