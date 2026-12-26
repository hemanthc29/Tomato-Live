<div align="center">

# Tomato Live

**Production-Grade Async Order Dispatch & Live Tracking Backend**

*Built for 50,000 orders/day · Zero double assignments · Sub-second async dispatch · SSE & WebSocket live tracking · HMAC payment webhooks · Grounded tool-calling AI support*

![Python](https://img.shields.io/badge/Python-3.12-3776AB?style=for-the-badge&logo=python&logoColor=white)
![FastAPI](https://img.shields.io/badge/FastAPI-0.135-009688?style=for-the-badge&logo=fastapi&logoColor=white)
![SQLite WAL](https://img.shields.io/badge/SQLite-WAL%20Atomic-003B57?style=for-the-badge&logo=sqlite&logoColor=white)
![Redis GEO](https://img.shields.io/badge/Redis-GEO%20Ready-DC382D?style=for-the-badge&logo=redis&logoColor=white)
![WebSockets](https://img.shields.io/badge/Realtime-SSE%20%2B%20WS-22C55E?style=for-the-badge)
![Tests](https://img.shields.io/badge/Tests-10%2F10%20Passing-22C55E?style=for-the-badge)
![Races](https://img.shields.io/badge/Double%20Assignments-0-22C55E?style=for-the-badge)

</div>

---

## Screenshots

### Live Ops & Dispatch Tracking Center (`/`)
> Interactive HTML5 Canvas city map displaying restaurants, online free/carrying riders, active order routes, KPI telemetry, real-time pub/sub event stream, and a grounded AI support inspector. *(Note: the 4 re-offered demo orders in this snapshot waited ~4.5 min before rider pings were refreshed, illustrating automatic 30s offer timeout recovery; under active load below, dispatch worker p50 is `12.15 ms`.)*

![Tomato Live Ops Dashboard](docs/screenshots/ops_dashboard.png)

### Load Simulator Telemetry — 100 Moving Riders · 300 Orders (`scripts/simulator.py`)
> End-to-end live HTTP benchmark against Uvicorn: **300/300 orders created, paid via signed HMAC webhooks, dispatched asynchronously, picked up, and delivered in `68.67s` (`262.1 orders/min`) with `0` double assignments and `0` capacity violations.**

![Tomato Live Simulator Telemetry](docs/screenshots/simulator_telemetry.png)

### Interactive OpenAPI 3.1 Documentation (`/docs`)
> Auto-generated Swagger UI covering all 24 endpoints across 9 tag groups and 13 validated Pydantic schemas.

![Tomato Live OpenAPI Docs](docs/screenshots/openapi_docs.png)

---

## Architecture

```mermaid
flowchart LR
    subgraph Clients["Clients & Simulators"]
        C["Customer / Eval Suite"]
        R["Restaurant App"]
        D["Rider App (5s GPS Pings)"]
        P["Payment Provider Webhook"]
    end

    subgraph API["FastAPI Gateway (app/main.py)"]
        RL["Sliding-Window Rate Limiter"]
        AUTH["HS256 JWT + RBAC Guard"]
        SM["Order State Machine<br/>(app/state_machine.py)"]
        WH["HMAC-SHA256 Verifier<br/>(app/security.py)"]
        AI["Grounded AI Support<br/>(app/ai_support.py)"]
    end

    subgraph Hot["Low-Latency Hot Path"]
        GEO["Spatial Hash Grid Index<br/>(+ Optional Redis GEO)<br/>60s Offline Sweeper"]
        RT["Realtime Pub/Sub Hub<br/>(SSE + WebSocket)<br/>O(1) Rider→Order Map"]
    end

    subgraph Async["Async Dispatch Engine (Never Inside HTTP)"]
        Q["Durable Dispatch Queue<br/>(dispatch_jobs table)"]
        W["Concurrent Worker Pool<br/>(4 workers + Expiry Sweeper)"]
        B["Route Batching &<br/>Dynamic Surge Pricing"]
    end

    DB[("SQLite WAL Storage<br/>BEGIN IMMEDIATE Atomic TX<br/>CHECK + Partial UNIQUE Indexes")]

    C --> RL --> AUTH --> SM
    R --> RL --> AUTH --> SM
    D --> RL --> AUTH --> GEO
    P --> WH --> DB
    C --> AI --> DB

    SM -->|status=READY| Q
    Q --> W
    W --> GEO
    W --> B
    W --> DB
    GEO -->|write-behind flush 2s| DB
    GEO -->|active order ETA update| RT
    SM --> RT
    W --> RT
    RT -->|GET /api/orders/:id/track<br/>WS /ws/orders/:id| C
```

---

## Requirements Coverage

| ID | Requirement | Status | Implementation |
|---|---|---|---|
| **M1** | Auth & roles (`customer`, `restaurant`, `rider`, `admin`), JWT, validation, unified error envelope | Done | [`app/security.py`](app/security.py), [`app/errors.py`](app/errors.py), [`app/models.py`](app/models.py) |
| **M2** | Legal order transitions (`PLACED → ACCEPTED → READY → PICKED_UP → DELIVERED`, cancellation rules) & idempotent creation | Done | [`app/state_machine.py`](app/state_machine.py), `POST /api/orders` (`Idempotency-Key`) |
| **M3** | High-frequency rider pings stored efficiently + riders silent 60s go offline | Done | [`app/geo.py`](app/geo.py) (O(1) spatial hash grid + optional Redis GEO + write-behind DB flush) |
| **M4** | Async queue dispatch on `READY`, nearest rider, 30s timeout to next rider, zero double assignment, capacity enforcement | Done | [`app/dispatch.py`](app/dispatch.py) (durable `dispatch_jobs`, 4 async workers, expiry sweeper, atomic TX) |
| **M5** | Live tracking via SSE & WebSocket with dynamic ETA updates | Done | [`app/realtime.py`](app/realtime.py), `GET /api/orders/:id/track`, `WS /ws/orders/:id` |
| **M6** | Signed HMAC-SHA256 payment webhook, replay protection, idempotency, payment gate before `ACCEPTED` | Done | `POST /api/payments/webhook`, `verify_webhook_signature()` |
| **M7** | Grounded tool-calling AI support answering *"where is my order?"* & *"why is it late?"* + ops delay classification | Done | [`app/ai_support.py`](app/ai_support.py), `POST /api/support/ask` |
| **G1** | Integration tests for dispatch races, capacity, late timeout accepts, offline detection & batching | Done | [`tests/test_dispatch_races.py`](tests/test_dispatch_races.py), [`tests/test_api_contract.py`](tests/test_api_contract.py) |
| **G2** | Simulator script (100 moving riders, 300 orders, signed webhooks, invariant assertions) | Done | [`scripts/simulator.py`](scripts/simulator.py), [`scripts/generate_charts.py`](scripts/generate_charts.py) |
| **Bonus** | Batching 2 orders on one route to one rider | Done | `_check_batch_compatibility()` in [`app/dispatch.py`](app/dispatch.py) |
| **Bonus** | Surge-aware assignment (`1.0x`–`2.5x` demand/supply ratio) | Done | `compute_surge_multiplier()` in [`app/dispatch.py`](app/dispatch.py) |
| **Bonus** | Sliding-window rate limiting middleware (`429 RATE_LIMITED`) | Done | [`app/rate_limit.py`](app/rate_limit.py) |

---

## API Contract & Exact Test Hooks

OpenAPI 3.1 Swagger UI is served at **`/docs`** (ReDoc at **`/redoc`**, schema at **`/openapi.json`**).

### Core Endpoints

| Method | Endpoint | Auth | Purpose |
|---|---|---|---|
| `POST` | `/api/auth/register` | Public | Register `customer`, `restaurant`, `rider`, or `admin` |
| `POST` | `/api/auth/login` | Public | Authenticate and receive HS256 JWT |
| `GET` | `/api/auth/me` | JWT | Inspect authenticated user profile & role |
| `POST` | `/api/orders` | `customer`, `admin` | Create order (requires `Idempotency-Key` header; returns `id`, `status`, `total`) |
| `GET` | `/api/orders` | JWT | Role-scoped order listing |
| `GET` | `/api/orders/:id` | Authorized actor | Full order JSON (`id`, `status`, `total`, ETA, events, rider location, delay classification) |
| `POST` | `/api/orders/:id/status` | Role-checked | State transition; `READY` enqueues async dispatch job (never runs inside HTTP) |
| `POST` | `/api/riders/:id/location` | `rider`, `admin` | High-frequency GPS ping (`lat`, `lng`, `heading`, `speed_mps`, `timestamp`) |
| `POST` | `/api/riders/:id/availability` | `rider`, `admin` | Toggle rider availability online/offline |
| `GET` | `/api/riders/nearby` | Public/Ops | Nearest online riders via spatial index |
| `GET` | `/api/riders/:id/offers` | `rider`, `admin` | **Eval Hook** — returns `{"offers": [{"offer_id", "order_id", ...}]}` |
| `POST` | `/api/riders/:id/offers/:offerId/accept` | `rider`, `admin` | Atomic offer acceptance (rejects expired / duplicate / over-capacity with `409`) |
| `POST` | `/api/riders/:id/offers/:offerId/reject` | `rider`, `admin` | Reject offer and immediately re-dispatch to next rider |
| `GET` | `/api/orders/:id/track` | JWT (Header or `?token=`) | **SSE** realtime stream (`snapshot`, `status_changed`, `rider_assigned`, `location_updated`, `payment_updated`, `heartbeat`) |
| `WS` | `/ws/orders/:id?token=<jwt>` | JWT (Header or `?token=`) | **WebSocket** realtime channel emitting the same JSON event payloads |
| `POST` | `/api/payments/webhook` | HMAC `X-Signature` | **Eval Hook** — verifies `t=<unix>,v1=<hex HMAC-SHA256(secret, "<t>.<raw_body>")>` |
| `POST` | `/api/support/ask` | JWT | Grounded tool-calling AI support & delay reason classifier |
| `POST` | `/api/eval/actors` | Env-flagged | **Eval Hook** — seeds riders, restaurants, customers near `{lat, lng}` |
| `GET` | `/api/ops/metrics` | Public/Ops | Queue depth, dispatch p50/p95/p99, surge, batching, delay breakdown & invariants |
| `GET` | `/api/ops/surge` | Public/Ops | Current city surge multiplier & demand/supply formula inputs |
| `GET` | `/api/ops/snapshot` | Public/Ops | Live map snapshot consumed by the Ops Dashboard |
| `GET` | `/health` · `/ready` | Public | Liveness & readiness probes with live invariant verification |

### Exact Eval Test Hooks

#### 1. `POST /api/eval/actors` (controlled by `ENABLE_EVAL_HOOKS=true`)
```json
// Request
{
  "riders": 10,
  "restaurants": 2,
  "customers": 5,
  "near": { "lat": 12.9716, "lng": 77.5946 },
  "rider_capacity": 2
}

// Response
{
  "riders":      [{ "id": "rider_...", "token": "<jwt>", "capacity": 2 }],
  "restaurants": [{ "id": "rest_...",  "token": "<jwt>" }],
  "customers":   [{ "id": "cust_...",  "token": "<jwt>" }]
}
```

#### 2. `GET /api/riders/:id/offers`
```json
{
  "offers": [
    {
      "offer_id": "off_...",
      "order_id": "ord_...",
      "status": "PENDING",
      "distance_km": 0.42,
      "surge_multiplier": 1.0,
      "estimated_payout": 58.3,
      "batch_order_id": null,
      "expires_at": 1766739150.2,
      "seconds_remaining": 28
    }
  ]
}
```

#### 3. `POST /api/payments/webhook`
- Header: `X-Signature: t=<unix seconds>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>`
- Deployment secret: `PAYMENT_WEBHOOK_SECRET=whsec_aiopen_r2_test`
- Replay window: `WEBHOOK_TOLERANCE_SECONDS=300` (5 minutes)
- Raw request bytes are read **before JSON parsing** for byte-exact signature verification using `hmac.compare_digest`.
- Duplicate `id` values return HTTP `200 {"ok": true, "duplicate": true}` without double-processing.

```json
{
  "id": "evt_123",
  "type": "payment.succeeded",
  "data": { "order_id": "ord_...", "amount": 294.25 }
}
```

### WebSocket Tracking Channel (`WS /ws/orders/{order_id}`)

Connect with `ws://<host>/ws/orders/<order_id>?token=<jwt>` (or `Authorization: Bearer <jwt>`). On connect, the server immediately sends a `snapshot` message containing full order state and latest rider location, followed by live `status_changed`, `rider_assigned`, `location_updated` (with recalculated `eta_seconds` and `eta_at`), `payment_updated`, and `heartbeat` frames.

### Consistent Error Envelope

Every error (`400`, `401`, `403`, `404`, `409`, `422`, `429`, `500`) shares one predictable JSON shape with an `X-Request-Id` header:

```json
{
  "error": {
    "code": "INVALID_TRANSITION",
    "message": "Illegal order transition: PLACED -> DELIVERED.",
    "request_id": "7f3e0c2b-9f1b-4c68-b8f7-7a1c02819b21",
    "details": { "from": "PLACED", "to": "DELIVERED", "allowed": ["ACCEPTED", "CANCELLED"] }
  }
}
```

---

## Walkthrough Deep-Dive (Core Engineering Decisions)

### 1. How do we prevent double assignment under parallel dispatch?

Defense in depth across **three layers** inside `DispatchService.accept_offer()` ([`app/dispatch.py`](app/dispatch.py)):

1. **Exclusive atomic transaction (`BEGIN IMMEDIATE`)**: SQLite acquires the write lock up-front (in PostgreSQL multi-node production, equivalent to `SELECT ... FOR UPDATE`).
2. **Conditional guarded updates + `rowcount` verification**:
   ```sql
   UPDATE orders
   SET assigned_rider_id = ?, assigned_at = ?, batch_id = COALESCE(batch_id, ?),
       eta_seconds = ?, eta_at = ?, updated_at = ?
   WHERE id = ? AND status = 'READY' AND assigned_rider_id IS NULL;

   UPDATE riders
   SET active_orders = active_orders + 1
   WHERE id = ? AND active_orders < capacity;
   ```
   Both statements must affect strictly `1` row or the transaction rolls back immediately. Competing offers for the same order are atomically marked `SUPERSEDED`.
3. **Database-level hard constraints** ([`app/db.py`](app/db.py)):
   ```sql
   -- Physically prevents two accepted offers for one order
   CREATE UNIQUE INDEX idx_offers_one_accepted_per_order
       ON dispatch_offers(order_id) WHERE status = 'ACCEPTED';

   -- Physically prevents rider overload
   CHECK (active_orders >= 0 AND active_orders <= capacity)
   ```

Verified by `test_parallel_accept_race_only_one_rider_wins` (8 threads hitting a `threading.Barrier` simultaneously → strictly **1 × `200 OK`**, **7 × `409 Conflict`**) and `test_parallel_rider_capacity_never_exceeded` (6 simultaneous orders for 1 rider with `capacity=2` → strictly **2 × `200 OK`**, **4 × `409 Conflict`**).

### 2. What happens when a rider accepts after the 30-second timeout?

1. Every offer stores an explicit `expires_at = created_at + 30.0`.
2. A background expiry sweeper runs every `1.0s` (`expire_overdue_offers()`), marking overdue `PENDING` offers `EXPIRED` and immediately re-enqueuing the order with the timed-out rider added to `excluded_riders`.
3. **Even if a rider calls `/accept` at `t = 30.001s` before the sweeper wakes up**, `accept_offer()` enforces `if current >= offer["expires_at"]` **inside the atomic transaction**, transitions the offer to `EXPIRED`, commits, re-enqueues the order for the next rider, and responds with HTTP **`409 OFFER_EXPIRED`**.

### 3. How do rider location writes scale (50,000 orders/day)?

50,000 orders/day translates to ~2,000–5,000 active riders pinging every 5 seconds (~400–1,000 pings/sec peak). Sending 1,000 synchronous disk commits/sec to a relational database is the classic bottleneck. We decouple hot and cold paths in [`app/geo.py`](app/geo.py) and [`app/realtime.py`](app/realtime.py):

- **Hot path (`O(1)` memory + optional Redis `GEOADD`)**: Each ping updates an in-memory dictionary and spatial hash grid cell (`0.01° ≈ 1.1 km` buckets). When `REDIS_URL` is configured, pings mirror to Redis `GEOADD` / `GEOSEARCH` for multi-instance horizontal scaling.
- **Zero wasted DB lookups for idle riders**: `RealtimeHub` maintains an `O(1)` reverse map (`rider_id → set[active_order_id]`). If a pinging rider has no active orders, ETA calculation and pub/sub fan-out are skipped entirely.
- **Write-behind batched DB flush**: Dirty rider IDs are drained every `2.0s` in a single atomic transaction (`flush_locations_sync()`), turning ~2,000 individual disk fsyncs into 1 batch commit.
- **60-second offline detection**: `find_stale_online()` automatically marks riders silent for `> 60s` offline in both the spatial index and database, excluding them from nearest-rider queries.

### 4. How does Grounded AI Support (`POST /api/support/ask`) avoid inventing statuses?

Every request executes an explicit **tool-calling pipeline** against live database records ([`app/ai_support.py`](app/ai_support.py)):

`get_order` → `get_order_events` → `get_dispatch_offers` → `get_rider_location` (if assigned) → `classify_delay_reason`

- Returns exact `tool_calls`, `data_snapshot`, `delay_classification` (`ON_TIME`, `PAYMENT_PENDING`, `KITCHEN_DELAY`, `RIDER_WAIT_DISPATCH`, `NO_RIDER_AVAILABLE`, `AWAITING_PICKUP`, `TRAFFIC_OR_DISTANCE`, `DELIVERED_ON_TIME`, `DELIVERED_LATE`, `CANCELLED`), and `grounded: true`.
- Works 100% deterministically with zero external API keys.
- When `OPENAI_API_KEY` is provided, natural-language phrasing optionally passes through OpenAI at `temperature=0.0` with a post-generation guard that falls back to the deterministic synthesizer if the real `order.status` is missing verbatim.

### 5. Bonus Features Implemented

- **Route Batching**: When a rider has `capacity >= 2` and `active_orders == 1`, `_check_batch_compatibility()` checks pickup proximity (`<= 1.2 km`) and corridor alignment (bearing difference `<= 75°` or dropoff gap `<= 2.8 km`). Compatible orders share a `batch_id` and never exceed rider capacity.
- **Surge-Aware Assignment**: `compute_surge_multiplier()` dynamically scales `1.0x`–`2.5x` from unassigned demand / available rider slot ratio. Surge impacts delivery fees, rider payouts, and dispatch queue priority (`priority = surge * 10.0 + wait_boost`).
- **Sliding-Window Rate Limiting**: [`app/rate_limit.py`](app/rate_limit.py) enforces configurable per-token / per-IP request limits returning `429 RATE_LIMITED` with `Retry-After`, `X-RateLimit-Limit`, and `X-RateLimit-Remaining` headers.

---

## Verification & Benchmark Results

### Automated Tests (`python -m unittest discover -s tests -v`)

```text
test_full_e2e_dispatch_tracking_ws_and_ai_support  ... ok
test_m1_auth_roles_validation_and_error_envelope   ... ok
test_m2_idempotency_and_state_machine_with_payment ... ok
test_m6_forged_replayed_and_amount_mismatch_wh     ... ok
test_openapi_docs_served                           ... ok
test_bonus_route_batching_two_orders_same_rider    ... ok
test_late_accept_after_timeout_rejected_and_redisp ... ok
test_parallel_accept_race_only_one_rider_wins      ... ok
test_parallel_rider_capacity_never_exceeded        ... ok
test_silent_rider_goes_offline_after_60s           ... ok
---------------------------------------------------------
Ran 10 tests in 3.467s  —  OK
```

### Live Load Simulation (`scripts/simulator.py` — 100 Riders · 300 Orders)

| Metric | Measured Result | Target |
|---|---|---|
| Orders Created → Paid → Assigned → Delivered | **300 / 300** | 300 in 2 min |
| Total Wall Time | **68.67 s** | ≤ 120 s |
| Sustained Throughput | **262.1 orders/min** | High burst |
| Dispatch Worker Latency (p50) | **12.15 ms** | < 1,000 ms |
| Order Create API Latency (p50 / p95 / p99) | **166.6 / 289.4 / 310.1 ms** | Under 20-thread load |
| Double-Assigned Orders | **0** | **0 (Mandatory)** |
| Rider Capacity Violations | **0** | **0 (Mandatory)** |
| Active Count Mismatches | **0** | **0 (Mandatory)** |
| Realtime Pub/Sub Events Published | **3,028** | Live SSE/WS |
| Timed-Out Offers Auto-Recovered | **14 / 14** | 30s SLA |
| API Errors | **0** | 0 |

---

## Project Structure

```text
Tomato Live/
├── app/
│   ├── __init__.py
│   ├── config.py          # Env-driven runtime settings
│   ├── errors.py          # Consistent error envelope & FastAPI handlers
│   ├── security.py        # HS256 JWT, PBKDF2-SHA256 hashing, HMAC webhook verifier
│   ├── geo.py             # Haversine, bearing, ETA & O(1) spatial grid (+ Redis GEO adapter)
│   ├── db.py              # SQLite WAL, schema, BEGIN IMMEDIATE transactions, invariant checks
│   ├── models.py          # Pydantic v2 request/response schemas
│   ├── state_machine.py   # Legal order transitions, role guards, payment gate
│   ├── realtime.py        # Async pub/sub hub for SSE & WebSocket + rider→order map
│   ├── dispatch.py        # Durable queue workers, expiry sweeper, route batching, surge
│   ├── ai_support.py      # Grounded tool-calling AI support & delay classifier
│   ├── rate_limit.py      # Sliding-window rate limiter middleware
│   ├── main.py            # FastAPI app wiring, all REST/SSE/WS routes & dashboard
│   └── static/
│       └── index.html     # Optional Live Ops & Dispatch Tracking Dashboard
├── scripts/
│   ├── simulator.py       # G2 load simulator (100 moving riders, 300 orders)
│   ├── seed_demo.py       # Seeds an active multi-state city snapshot for dashboard preview
│   └── generate_charts.py # Renders dark-mode telemetry charts from simulator report
├── tests/
│   ├── test_api_contract.py   # M1–M7, eval hooks, webhooks, WebSocket, AI support
│   └── test_dispatch_races.py # G1 parallel accept/capacity races, timeout, offline, batching
├── docs/screenshots/
│   ├── ops_dashboard.png
│   ├── simulator_telemetry.png
│   └── openapi_docs.png
├── Dockerfile
├── docker-compose.yml     # API + Redis 7
├── render.yaml            # One-click Render deployment manifest
├── requirements.txt
└── .env.example
```

---

## Quickstart

### 1. Local Run
```bash
git clone https://github.com/hemanthc29/Tomato-Live.git
cd Tomato-Live
pip install -r requirements.txt
cp .env.example .env

# Optional: seed active orders & riders for dashboard preview
python scripts/seed_demo.py

# Start FastAPI server (auto-starts async dispatch workers & expiry sweeper)
uvicorn app.main:app --host 0.0.0.0 --port 8000
```
- **Live Ops Dashboard:** `http://localhost:8000/`
- **OpenAPI Swagger UI:** `http://localhost:8000/docs`
- **Metrics & Invariants:** `http://localhost:8000/api/ops/metrics`

### 2. Run Tests & Load Simulator
```bash
# Run contract + concurrency race test suite
python -m unittest discover -s tests -v

# Run 100-rider, 300-order live simulator against running server
python scripts/simulator.py --base-url http://127.0.0.1:8000 --riders 100 --orders 300

# Regenerate telemetry PNG chart
python scripts/generate_charts.py
```

### 3. Docker Compose (with Redis GEO)
```bash
docker compose up --build
```

### 4. Deploy to Render
The repository includes [`render.yaml`](render.yaml) pre-configured with:
- `ENABLE_EVAL_HOOKS=true`
- `PAYMENT_WEBHOOK_SECRET=whsec_aiopen_r2_test`
- Auto-generated `JWT_SECRET`
- Health check on `/health`

---

## Environment Variables

| Variable | Default | Description |
|---|---|---|
| `ENABLE_EVAL_HOOKS` | `true` | Enables `POST /api/eval/actors` |
| `PAYMENT_WEBHOOK_SECRET` | `whsec_aiopen_r2_test` | HMAC-SHA256 secret for `POST /api/payments/webhook` |
| `WEBHOOK_TOLERANCE_SECONDS` | `300` | Replay protection window (seconds) |
| `JWT_SECRET` | *(dev default)* | Secret key for HS256 JWT signing |
| `DATABASE_PATH` | `data/tomato_live.db` | SQLite WAL file path |
| `REDIS_URL` | *(unset)* | Optional Redis GEO backend (`redis://host:6379/0`) |
| `RIDER_OFFLINE_AFTER_SECONDS` | `60` | Silence threshold before rider goes offline |
| `OFFER_TIMEOUT_SECONDS` | `30.0` | Rider offer acceptance window |
| `DISPATCH_WORKER_CONCURRENCY` | `4` | Async dispatch worker count |
| `ENABLE_BATCHING` | `true` | Enables 2-order route batching |
| `ENABLE_SURGE` | `true` | Enables dynamic surge multiplier |
| `ENABLE_RATE_LIMIT` | `true` | Enables sliding-window rate limiting |
| `OPENAI_API_KEY` | *(unset)* | Optional LLM phrasing layer for AI Support |

---

## Author

**Hemanth C** — [GitHub @hemanthc29](https://github.com/hemanthc29/Tomato-Live)
