"""Geo helpers used by both Condense transforms and the FastAPI backend.

Pure standard library on purpose: the Condense custom transform is built into a
slim container image from this folder, so fewer dependencies means faster
builds and no wheel surprises.
"""
from __future__ import annotations

import math

EARTH_RADIUS_KM = 6371.0088


def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dphi = p2 - p1
    dlambda = math.radians(lon2 - lon1)
    a = math.sin(dphi / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dlambda / 2) ** 2
    return 2 * EARTH_RADIUS_KM * math.asin(math.sqrt(min(1.0, a)))


def _to_local_xy(lat: float, lon: float, lat0: float, lon0: float) -> tuple[float, float]:
    """Equirectangular projection around a reference point, in kilometres."""
    x = math.radians(lon - lon0) * math.cos(math.radians(lat0)) * EARTH_RADIUS_KM
    y = math.radians(lat - lat0) * EARTH_RADIUS_KM
    return x, y


def point_to_segment_km(
    plat: float, plon: float, alat: float, alon: float, blat: float, blon: float
) -> tuple[float, float]:
    """Distance from point P to segment AB, plus the fraction along AB (0..1)."""
    lat0, lon0 = alat, alon
    ax, ay = 0.0, 0.0
    bx, by = _to_local_xy(blat, blon, lat0, lon0)
    px, py = _to_local_xy(plat, plon, lat0, lon0)

    dx, dy = bx - ax, by - ay
    seg_len_sq = dx * dx + dy * dy
    if seg_len_sq == 0:
        return haversine_km(plat, plon, alat, alon), 0.0

    t = ((px - ax) * dx + (py - ay) * dy) / seg_len_sq
    t = max(0.0, min(1.0, t))
    cx, cy = ax + t * dx, ay + t * dy
    return math.hypot(px - cx, py - cy), t


def project_on_corridor(
    lat: float, lon: float, corridor: list[list[float]]
) -> tuple[float, float]:
    """Nearest point on a polyline.

    Returns (distance_km, fraction_along_total_length) where 0.0 is the origin
    and 1.0 is the destination.
    """
    if not corridor:
        return float("inf"), 0.0
    if len(corridor) == 1:
        return haversine_km(lat, lon, corridor[0][0], corridor[0][1]), 0.0

    lengths: list[float] = []
    total = 0.0
    for (alat, alon), (blat, blon) in zip(corridor, corridor[1:]):
        seg = haversine_km(alat, alon, blat, blon)
        lengths.append(seg)
        total += seg

    best_dist = float("inf")
    best_along = 0.0
    travelled = 0.0
    for idx, ((alat, alon), (blat, blon)) in enumerate(zip(corridor, corridor[1:])):
        dist, t = point_to_segment_km(lat, lon, alat, alon, blat, blon)
        if dist < best_dist:
            best_dist = dist
            best_along = travelled + t * lengths[idx]
        travelled += lengths[idx]

    fraction = best_along / total if total > 0 else 0.0
    return best_dist, max(0.0, min(1.0, fraction))


def cell_id(lat: float, lon: float, size_km: float = 1.5) -> str:
    """Coarse grid cell, used to group corroborating reports near one spot."""
    lat_step = size_km / 111.32
    lon_step = lat_step / max(0.2, math.cos(math.radians(lat)))
    return f"{int(math.floor(lat / lat_step))}:{int(math.floor(lon / lon_step))}"


def interpolate_along(corridor: list[list[float]], fraction: float) -> tuple[float, float]:
    """Point at a given fraction of total corridor length."""
    if not corridor:
        return 0.0, 0.0
    if len(corridor) == 1 or fraction <= 0:
        return corridor[0][0], corridor[0][1]
    if fraction >= 1:
        return corridor[-1][0], corridor[-1][1]

    segs = [
        haversine_km(a[0], a[1], b[0], b[1]) for a, b in zip(corridor, corridor[1:])
    ]
    total = sum(segs) or 1.0
    target = fraction * total
    travelled = 0.0
    for (a, b), seg in zip(zip(corridor, corridor[1:]), segs):
        if travelled + seg >= target:
            t = (target - travelled) / seg if seg else 0.0
            return a[0] + (b[0] - a[0]) * t, a[1] + (b[1] - a[1]) * t
        travelled += seg
    return corridor[-1][0], corridor[-1][1]
