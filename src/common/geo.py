"""Calculs géodésiques (Haversine) pour la détection de voyage impossible."""

from __future__ import annotations

import math

EARTH_RADIUS_KM = 6371.0088


def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Distance orthodromique en kilomètres entre deux coordonnées GPS."""
    phi1 = math.radians(lat1)
    phi2 = math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dlam = math.radians(lon2 - lon1)
    a = (
        math.sin(dphi / 2.0) ** 2
        + math.cos(phi1) * math.cos(phi2) * math.sin(dlam / 2.0) ** 2
    )
    return 2.0 * EARTH_RADIUS_KM * math.asin(min(1.0, math.sqrt(a)))


def travel_speed_kmh(
    lat1: float,
    lon1: float,
    ts1_ms: int,
    lat2: float,
    lon2: float,
    ts2_ms: int,
) -> tuple[float, float]:
    """Retourne `(distance_km, vitesse_kmh)` entre deux transactions."""
    dist_km = haversine_km(lat1, lon1, lat2, lon2)
    dt_hours = abs(ts2_ms - ts1_ms) / 3_600_000.0
    if dt_hours <= 0.0:
        return dist_km, float("inf") if dist_km > 1.0 else 0.0
    return dist_km, dist_km / dt_hours
