"""Centralized runtime configuration loaded from environment variables."""

from __future__ import annotations

import os
import tempfile
from dataclasses import dataclass, field


def _env_bool(name: str, default: bool = False) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def _default_db_path() -> str:
    explicit = os.getenv("DATABASE_PATH")
    if explicit:
        return explicit
    # Serverless platforms (Vercel, AWS Lambda) only allow writes inside temp dir (/tmp)
    if os.getenv("VERCEL") or os.getenv("AWS_LAMBDA_FUNCTION_NAME"):
        return os.path.join(tempfile.gettempdir(), "tomato_live.db")
    return "data/tomato_live.db"


@dataclass(frozen=True)
class Settings:
    app_name: str = field(default_factory=lambda: os.getenv("APP_NAME", "Tomato Live API"))
    app_version: str = "1.0.0"
    env: str = field(default_factory=lambda: os.getenv("ENV", "development"))
    host: str = field(default_factory=lambda: os.getenv("HOST", "0.0.0.0"))
    port: int = field(default_factory=lambda: int(os.getenv("PORT", "8000")))

    # Storage
    database_path: str = field(default_factory=_default_db_path)
    redis_url: str | None = field(default_factory=lambda: os.getenv("REDIS_URL") or None)

    # Auth & Security
    jwt_secret: str = field(
        default_factory=lambda: os.getenv("JWT_SECRET", "tomato-live-dev-jwt-secret-change-in-prod")
    )
    jwt_exp_seconds: int = field(default_factory=lambda: int(os.getenv("JWT_EXP_SECONDS", str(60 * 60 * 24))))
    payment_webhook_secret: str = field(
        default_factory=lambda: os.getenv("PAYMENT_WEBHOOK_SECRET", "whsec_aiopen_r2_test")
    )
    webhook_tolerance_seconds: int = field(default_factory=lambda: int(os.getenv("WEBHOOK_TOLERANCE_SECONDS", "300")))

    # Eval Hooks
    enable_eval_hooks: bool = field(default_factory=lambda: _env_bool("ENABLE_EVAL_HOOKS", True))

    # Location & Offline Detection
    rider_offline_after_seconds: float = field(
        default_factory=lambda: float(os.getenv("RIDER_OFFLINE_AFTER_SECONDS", "60"))
    )
    location_flush_interval_seconds: float = field(
        default_factory=lambda: float(os.getenv("LOCATION_FLUSH_INTERVAL_SECONDS", "2.0"))
    )
    spatial_cell_deg: float = field(default_factory=lambda: float(os.getenv("SPATIAL_CELL_DEG", "0.01")))
    avg_rider_speed_kmh: float = field(default_factory=lambda: float(os.getenv("AVG_RIDER_SPEED_KMH", "24.0")))

    # Dispatch & Offer Rules
    dispatch_radius_km: float = field(default_factory=lambda: float(os.getenv("DISPATCH_RADIUS_KM", "6.0")))
    dispatch_max_radius_km: float = field(default_factory=lambda: float(os.getenv("DISPATCH_MAX_RADIUS_KM", "25.0")))
    offer_timeout_seconds: float = field(default_factory=lambda: float(os.getenv("OFFER_TIMEOUT_SECONDS", "30.0")))
    dispatch_worker_concurrency: int = field(default_factory=lambda: int(os.getenv("DISPATCH_WORKER_CONCURRENCY", "4")))
    offer_expiry_sweep_interval_seconds: float = field(
        default_factory=lambda: float(os.getenv("OFFER_EXPIRY_SWEEP_INTERVAL_SECONDS", "1.0"))
    )
    dispatch_retry_delay_seconds: float = field(
        default_factory=lambda: float(os.getenv("DISPATCH_RETRY_DELAY_SECONDS", "2.0"))
    )

    # Batching & Surge (Bonus)
    enable_batching: bool = field(default_factory=lambda: _env_bool("ENABLE_BATCHING", True))
    batch_pickup_radius_km: float = field(default_factory=lambda: float(os.getenv("BATCH_PICKUP_RADIUS_KM", "1.2")))
    batch_max_detour_km: float = field(default_factory=lambda: float(os.getenv("BATCH_MAX_DETOUR_KM", "2.8")))
    enable_surge: bool = field(default_factory=lambda: _env_bool("ENABLE_SURGE", True))
    surge_min_multiplier: float = 1.0
    surge_max_multiplier: float = 2.5

    # Rate Limiting (Bonus)
    enable_rate_limit: bool = field(default_factory=lambda: _env_bool("ENABLE_RATE_LIMIT", True))
    rate_limit_requests: int = field(default_factory=lambda: int(os.getenv("RATE_LIMIT_REQUESTS", "1200")))
    rate_limit_window_seconds: int = field(default_factory=lambda: int(os.getenv("RATE_LIMIT_WINDOW_SECONDS", "60")))

    # Realtime
    sse_heartbeat_seconds: float = field(default_factory=lambda: float(os.getenv("SSE_HEARTBEAT_SECONDS", "10.0")))

    # Optional AI LLM providers (grounded tool-calling still works offline without these)
    openai_api_key: str | None = field(default_factory=lambda: os.getenv("OPENAI_API_KEY") or None)
    openai_model: str = field(default_factory=lambda: os.getenv("OPENAI_MODEL", "gpt-4o-mini"))
    gemini_api_key: str | None = field(default_factory=lambda: os.getenv("GEMINI_API_KEY") or None)

    # Seed defaults (Bengaluru central coordinates)
    seed_demo_data: bool = field(default_factory=lambda: _env_bool("SEED_DEMO_DATA", True))
    default_city_lat: float = field(default_factory=lambda: float(os.getenv("DEFAULT_CITY_LAT", "12.9716")))
    default_city_lng: float = field(default_factory=lambda: float(os.getenv("DEFAULT_CITY_LNG", "77.5946")))


def load_settings() -> Settings:
    return Settings()
