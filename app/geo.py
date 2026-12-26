"""Geospatial math, ETA computation, and O(1) spatial hash grid index (with optional Redis GEO adapter)."""

from __future__ import annotations

import math
import threading
import time
from dataclasses import dataclass
from typing import Any

EARTH_RADIUS_KM = 6371.0088


def haversine_km(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    """Great-circle distance between two WGS84 coordinates in kilometers."""
    phi1 = math.radians(lat1)
    phi2 = math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dlambda = math.radians(lng2 - lng1)
    a = math.sin(dphi / 2.0) ** 2 + math.cos(phi1) * math.cos(phi2) * math.sin(dlambda / 2.0) ** 2
    return 2.0 * EARTH_RADIUS_KM * math.asin(min(1.0, math.sqrt(a)))


def bearing_degrees(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    """Initial compass bearing from point 1 to point 2 in degrees [0, 360)."""
    phi1 = math.radians(lat1)
    phi2 = math.radians(lat2)
    dlambda = math.radians(lng2 - lng1)
    y = math.sin(dlambda) * math.cos(phi2)
    x = math.cos(phi1) * math.sin(phi2) - math.sin(phi1) * math.cos(phi2) * math.cos(dlambda)
    return (math.degrees(math.atan2(y, x)) + 360.0) % 360.0


def angle_diff_degrees(a: float, b: float) -> float:
    diff = abs(a - b) % 360.0
    return min(diff, 360.0 - diff)


def estimate_eta_seconds(
    status: str,
    rider_lat: float | None,
    rider_lng: float | None,
    restaurant_lat: float,
    restaurant_lng: float,
    dropoff_lat: float,
    dropoff_lng: float,
    speed_mps: float | None = None,
    default_speed_kmh: float = 24.0,
) -> int | None:
    """Estimate remaining ETA in seconds based on order stage, live distance, and smoothed speed."""
    if status in {"DELIVERED", "CANCELLED"}:
        return 0

    road_factor = 1.28  # urban road network multiplier over straight-line haversine
    default_mps = max(3.5, (default_speed_kmh * 1000.0) / 3600.0)
    if speed_mps is not None and 2.5 <= speed_mps <= 22.0:
        effective_mps = 0.55 * speed_mps + 0.45 * default_mps
    else:
        effective_mps = default_mps

    if rider_lat is None or rider_lng is None:
        # No rider assigned yet: prep estimate + estimated ride leg
        prep_sec = {"PLACED": 480, "ACCEPTED": 360, "READY": 180}.get(status, 300)
        trip_m = haversine_km(restaurant_lat, restaurant_lng, dropoff_lat, dropoff_lng) * 1000.0 * road_factor
        return int(round(prep_sec + trip_m / effective_mps))

    if status == "PICKED_UP":
        rem_m = haversine_km(rider_lat, rider_lng, dropoff_lat, dropoff_lng) * 1000.0 * road_factor
        return max(30, int(round(rem_m / effective_mps + 45)))  # 45s handoff buffer

    # Rider assigned before pickup (e.g. READY): rider -> restaurant + pickup buffer + restaurant -> customer
    to_rest_m = haversine_km(rider_lat, rider_lng, restaurant_lat, restaurant_lng) * 1000.0 * road_factor
    to_drop_m = haversine_km(restaurant_lat, restaurant_lng, dropoff_lat, dropoff_lng) * 1000.0 * road_factor
    return max(60, int(round((to_rest_m + to_drop_m) / effective_mps + 120)))  # 120s pickup + handoff buffer


@dataclass
class RiderLocationPoint:
    rider_id: str
    lat: float
    lng: float
    heading: float | None
    speed_mps: float | None
    updated_at: float
    is_online: bool = True


class RiderGeoIndex:
    """
    High-throughput geospatial store for rider pings.

    Hot path: O(1) dictionary + spatial hash grid update under a lightweight lock.
    Optional Redis GEO mirroring: when `redis_url` is configured and `redis` package is available,
    pings are also written with GEOADD and queried with GEOSEARCH for multi-node deployments.
    Write-behind flush: tracks `dirty_ids` so SQLite/Postgres receives batched commits instead of
    one fsync per 5-second ping.
    """

    def __init__(
        self,
        cell_deg: float = 0.01,
        offline_after_seconds: float = 60.0,
        redis_url: str | None = None,
    ) -> None:
        self.cell_deg = cell_deg
        self.offline_after_seconds = offline_after_seconds
        self._lock = threading.RLock()
        self._points: dict[str, RiderLocationPoint] = {}
        self._rider_cell: dict[str, tuple[int, int]] = {}
        self._grid: dict[tuple[int, int], set[str]] = {}
        self._dirty_ids: set[str] = set()
        self._redis = None
        self._redis_key = "tomato:riders:geo"
        self.backend_name = "spatial_grid_in_memory"
        if redis_url:
            try:
                import redis  # type: ignore

                client = redis.from_url(redis_url, decode_responses=True, socket_timeout=1.5)
                client.ping()
                self._redis = client
                self.backend_name = "redis_geo+spatial_grid"
            except Exception:
                # Gracefully degrade to local spatial index when Redis is unavailable
                self._redis = None

    def _cell(self, lat: float, lng: float) -> tuple[int, int]:
        return (int(math.floor(lat / self.cell_deg)), int(math.floor(lng / self.cell_deg)))

    def upsert(
        self,
        rider_id: str,
        lat: float,
        lng: float,
        heading: float | None = None,
        speed_mps: float | None = None,
        updated_at: float | None = None,
        is_online: bool = True,
        mark_dirty: bool = True,
    ) -> RiderLocationPoint:
        ts = time.time() if updated_at is None else updated_at
        new_cell = self._cell(lat, lng)
        point = RiderLocationPoint(
            rider_id=rider_id,
            lat=lat,
            lng=lng,
            heading=heading,
            speed_mps=speed_mps,
            updated_at=ts,
            is_online=is_online,
        )
        with self._lock:
            old_cell = self._rider_cell.get(rider_id)
            if old_cell is not None and old_cell != new_cell:
                bucket = self._grid.get(old_cell)
                if bucket is not None:
                    bucket.discard(rider_id)
                    if not bucket:
                        del self._grid[old_cell]
            self._points[rider_id] = point
            self._rider_cell[rider_id] = new_cell
            self._grid.setdefault(new_cell, set()).add(rider_id)
            if mark_dirty:
                self._dirty_ids.add(rider_id)

        if self._redis is not None:
            try:
                if is_online:
                    self._redis.geoadd(self._redis_key, (lng, lat, rider_id))
                else:
                    self._redis.zrem(self._redis_key, rider_id)
            except Exception:
                pass

        return point

    def set_online(self, rider_id: str, is_online: bool) -> None:
        with self._lock:
            pt = self._points.get(rider_id)
            if pt is not None:
                pt.is_online = is_online
                self._dirty_ids.add(rider_id)
        if self._redis is not None and not is_online:
            try:
                self._redis.zrem(self._redis_key, rider_id)
            except Exception:
                pass

    def get(self, rider_id: str) -> RiderLocationPoint | None:
        with self._lock:
            pt = self._points.get(rider_id)
            if pt is None:
                return None
            return RiderLocationPoint(**pt.__dict__)

    def drain_dirty(self) -> list[RiderLocationPoint]:
        with self._lock:
            if not self._dirty_ids:
                return []
            ids = list(self._dirty_ids)
            self._dirty_ids.clear()
            return [RiderLocationPoint(**self._points[rid].__dict__) for rid in ids if rid in self._points]

    def find_stale_online(self, now: float | None = None) -> list[str]:
        current = time.time() if now is None else now
        cutoff = current - self.offline_after_seconds
        stale: list[str] = []
        with self._lock:
            for rid, pt in self._points.items():
                if pt.is_online and pt.updated_at < cutoff:
                    pt.is_online = False
                    stale.append(rid)
        if self._redis is not None and stale:
            try:
                self._redis.zrem(self._redis_key, *stale)
            except Exception:
                pass
        return stale

    def find_nearby(
        self,
        lat: float,
        lng: float,
        radius_km: float,
        now: float | None = None,
        limit: int = 100,
    ) -> list[tuple[str, float, RiderLocationPoint]]:
        """Return online, non-stale riders within radius_km sorted by distance ascending."""
        current = time.time() if now is None else now
        cutoff = current - self.offline_after_seconds
        results: list[tuple[str, float, RiderLocationPoint]] = []

        if self._redis is not None:
            try:
                raw = self._redis.geosearch(
                    self._redis_key,
                    longitude=lng,
                    latitude=lat,
                    radius=radius_km,
                    unit="km",
                    withdist=True,
                    sort="ASC",
                    count=limit,
                )
                with self._lock:
                    for rider_id, dist_km in raw:
                        pt = self._points.get(rider_id)
                        if pt is None or not pt.is_online or pt.updated_at < cutoff:
                            continue
                        results.append((rider_id, float(dist_km), RiderLocationPoint(**pt.__dict__)))
                return results
            except Exception:
                results.clear()

        # Spatial hash grid bounding-box scan
        lat_delta = radius_km / 111.0
        cos_lat = max(0.1, math.cos(math.radians(lat)))
        lng_delta = radius_km / (111.0 * cos_lat)
        min_row = int(math.floor((lat - lat_delta) / self.cell_deg))
        max_row = int(math.floor((lat + lat_delta) / self.cell_deg))
        min_col = int(math.floor((lng - lng_delta) / self.cell_deg))
        max_col = int(math.floor((lng + lng_delta) / self.cell_deg))

        with self._lock:
            candidates: set[str] = set()
            for r in range(min_row, max_row + 1):
                for c in range(min_col, max_col + 1):
                    bucket = self._grid.get((r, c))
                    if bucket:
                        candidates.update(bucket)

            for rider_id in candidates:
                pt = self._points.get(rider_id)
                if pt is None or not pt.is_online or pt.updated_at < cutoff:
                    continue
                dist = haversine_km(lat, lng, pt.lat, pt.lng)
                if dist <= radius_km:
                    results.append((rider_id, dist, RiderLocationPoint(**pt.__dict__)))

        results.sort(key=lambda item: item[1])
        return results[:limit]

    def stats(self, now: float | None = None) -> dict[str, Any]:
        current = time.time() if now is None else now
        cutoff = current - self.offline_after_seconds
        with self._lock:
            online = sum(1 for pt in self._points.values() if pt.is_online and pt.updated_at >= cutoff)
            total = len(self._points)
            return {
                "backend": self.backend_name,
                "tracked_riders": total,
                "online_riders": online,
                "offline_riders": total - online,
                "grid_cells": len(self._grid),
                "dirty_pending_flush": len(self._dirty_ids),
            }
