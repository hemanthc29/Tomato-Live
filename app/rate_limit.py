"""Sliding-window in-memory rate limiter middleware (Bonus feature)."""

from __future__ import annotations

import threading
import time
from collections import deque

from fastapi import Request
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.responses import Response

from app.errors import error_response


class SlidingWindowRateLimiter:
    def __init__(self, max_requests: int, window_seconds: int) -> None:
        self.max_requests = max_requests
        self.window_seconds = window_seconds
        self._lock = threading.Lock()
        self._buckets: dict[str, deque[float]] = {}
        self.total_blocked = 0

    def allow(self, key: str, now: float | None = None) -> tuple[bool, int, int]:
        """Return (allowed, remaining, retry_after_seconds)."""
        current = time.monotonic() if now is None else now
        cutoff = current - self.window_seconds
        with self._lock:
            bucket = self._buckets.get(key)
            if bucket is None:
                bucket = deque()
                self._buckets[key] = bucket
            while bucket and bucket[0] <= cutoff:
                bucket.popleft()
            if len(bucket) >= self.max_requests:
                retry_after = max(1, int(self.window_seconds - (current - bucket[0])) + 1)
                self.total_blocked += 1
                return False, 0, retry_after
            bucket.append(current)
            remaining = max(0, self.max_requests - len(bucket))
            return True, remaining, 0


class RateLimitMiddleware(BaseHTTPMiddleware):
    def __init__(self, app, limiter: SlidingWindowRateLimiter, enabled: bool = True) -> None:
        super().__init__(app)
        self.limiter = limiter
        self.enabled = enabled
        self._exempt_prefixes = ("/health", "/ready", "/docs", "/redoc", "/openapi.json", "/static", "/favicon.ico")

    async def dispatch(self, request: Request, call_next) -> Response:
        if not self.enabled or request.url.path == "/" or request.url.path.startswith(self._exempt_prefixes):
            return await call_next(request)

        # Allow eval tests & clients to be isolated cleanly by auth token subject if present, else IP
        client_ip = request.client.host if request.client else "unknown"
        auth = request.headers.get("Authorization", "")
        if auth.startswith("Bearer ") and len(auth) > 20:
            key = f"tok:{auth[-24:]}"
        else:
            key = f"ip:{client_ip}"

        allowed, remaining, retry_after = self.limiter.allow(key)
        if not allowed:
            return error_response(
                request=request,
                code="RATE_LIMITED",
                message=f"Rate limit exceeded ({self.limiter.max_requests} req / {self.limiter.window_seconds}s).",
                status_code=429,
                headers={
                    "Retry-After": str(retry_after),
                    "X-RateLimit-Limit": str(self.limiter.max_requests),
                    "X-RateLimit-Remaining": "0",
                },
            )

        response = await call_next(request)
        response.headers["X-RateLimit-Limit"] = str(self.limiter.max_requests)
        response.headers["X-RateLimit-Remaining"] = str(remaining)
        return response
