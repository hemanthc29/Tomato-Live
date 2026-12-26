"""Authentication (HS256 JWT), password hashing (PBKDF2-SHA256), and webhook HMAC verification."""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import secrets
import time
from typing import Any

from app.errors import AppError

VALID_ROLES = frozenset({"customer", "restaurant", "rider", "admin"})


def _b64url_encode(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def _b64url_decode(encoded: str) -> bytes:
    padding = "=" * (-len(encoded) % 4)
    return base64.urlsafe_b64decode(encoded + padding)


def hash_password(password: str) -> str:
    salt = secrets.token_hex(16)
    iterations = 100_000
    digest = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt.encode("utf-8"), iterations)
    return f"pbkdf2_sha256${iterations}${salt}${digest.hex()}"


def verify_password(password: str, stored_hash: str) -> bool:
    try:
        algo, iterations_s, salt, expected_hex = stored_hash.split("$", 3)
        if algo != "pbkdf2_sha256":
            return False
        digest = hashlib.pbkdf2_hmac(
            "sha256", password.encode("utf-8"), salt.encode("utf-8"), int(iterations_s)
        )
        return hmac.compare_digest(digest.hex(), expected_hex)
    except Exception:
        return False


def create_access_token(
    subject: str,
    role: str,
    secret: str,
    expires_in: int = 86_400,
    extra_claims: dict[str, Any] | None = None,
) -> str:
    if role not in VALID_ROLES:
        raise ValueError(f"Invalid role: {role}")
    now = int(time.time())
    header = {"alg": "HS256", "typ": "JWT"}
    payload: dict[str, Any] = {
        "sub": subject,
        "role": role,
        "iat": now,
        "exp": now + expires_in,
        "jti": secrets.token_hex(8),
    }
    if extra_claims:
        payload.update(extra_claims)

    header_b64 = _b64url_encode(json.dumps(header, separators=(",", ":"), sort_keys=True).encode("utf-8"))
    payload_b64 = _b64url_encode(json.dumps(payload, separators=(",", ":"), sort_keys=True).encode("utf-8"))
    signing_input = f"{header_b64}.{payload_b64}".encode("ascii")
    signature = hmac.new(secret.encode("utf-8"), signing_input, hashlib.sha256).digest()
    return f"{header_b64}.{payload_b64}.{_b64url_encode(signature)}"


def decode_access_token(token: str, secret: str) -> dict[str, Any]:
    parts = token.split(".")
    if len(parts) != 3:
        raise AppError("UNAUTHORIZED", "Malformed authentication token.", status_code=401)
    header_b64, payload_b64, sig_b64 = parts

    try:
        header = json.loads(_b64url_decode(header_b64).decode("utf-8"))
    except Exception as exc:
        raise AppError("UNAUTHORIZED", "Invalid token header.", status_code=401) from exc

    if header.get("alg") != "HS256":
        raise AppError("UNAUTHORIZED", "Unsupported token signing algorithm.", status_code=401)

    signing_input = f"{header_b64}.{payload_b64}".encode("ascii")
    expected_sig = hmac.new(secret.encode("utf-8"), signing_input, hashlib.sha256).digest()
    try:
        provided_sig = _b64url_decode(sig_b64)
    except Exception as exc:
        raise AppError("UNAUTHORIZED", "Invalid token signature encoding.", status_code=401) from exc

    if not hmac.compare_digest(expected_sig, provided_sig):
        raise AppError("UNAUTHORIZED", "Invalid authentication token signature.", status_code=401)

    try:
        payload = json.loads(_b64url_decode(payload_b64).decode("utf-8"))
    except Exception as exc:
        raise AppError("UNAUTHORIZED", "Invalid token payload.", status_code=401) from exc

    now = int(time.time())
    if "exp" in payload and now >= int(payload["exp"]):
        raise AppError("TOKEN_EXPIRED", "Authentication token has expired.", status_code=401)

    if not payload.get("sub") or payload.get("role") not in VALID_ROLES:
        raise AppError("UNAUTHORIZED", "Token missing required subject or role claim.", status_code=401)

    return payload


def parse_signature_header(header_value: str | None) -> tuple[int, str]:
    """Parse X-Signature header of format: t=<unix seconds>,v1=<hex digest>."""
    if not header_value:
        raise AppError("INVALID_SIGNATURE", "Missing X-Signature header.", status_code=401)

    parts: dict[str, str] = {}
    for segment in header_value.split(","):
        if "=" not in segment:
            continue
        key, val = segment.split("=", 1)
        parts[key.strip()] = val.strip()

    ts_raw = parts.get("t")
    sig_v1 = parts.get("v1")
    if not ts_raw or not sig_v1:
        raise AppError("INVALID_SIGNATURE", "X-Signature must contain t=<ts>,v1=<hex>.", status_code=401)

    try:
        timestamp = int(ts_raw)
    except ValueError as exc:
        raise AppError("INVALID_SIGNATURE", "X-Signature timestamp must be unix seconds.", status_code=401) from exc

    return timestamp, sig_v1.lower()


def verify_webhook_signature(
    raw_body: bytes,
    signature_header: str | None,
    secret: str,
    tolerance_seconds: int = 300,
    now_ts: int | None = None,
) -> int:
    """Verify HMAC-SHA256('<t>.<raw_body>') and reject stale/replayed timestamps."""
    timestamp, provided_v1 = parse_signature_header(signature_header)
    current = int(time.time()) if now_ts is None else int(now_ts)

    if abs(current - timestamp) > tolerance_seconds:
        raise AppError(
            "WEBHOOK_TIMESTAMP_EXPIRED",
            f"Webhook signature timestamp outside {tolerance_seconds}s tolerance window.",
            status_code=401,
        )

    signed_payload = f"{timestamp}.".encode("ascii") + raw_body
    expected_v1 = hmac.new(secret.encode("utf-8"), signed_payload, hashlib.sha256).hexdigest().lower()
    if not hmac.compare_digest(expected_v1, provided_v1):
        raise AppError("INVALID_SIGNATURE", "Webhook HMAC signature verification failed.", status_code=401)

    return timestamp
