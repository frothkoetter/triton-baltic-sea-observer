"""
LiDAR DCS ingest helpers: MLS row attributes at NiFi processor time (no Trino geo join).

Nearest coastal state via in-memory Baltic harbour seeds — O(n) per scene, one flowfile.
Called from ``LidarSimulator.py`` after scene center is known (no separate GeoEnrich processor).
"""

from __future__ import annotations

import math
from typing import Dict, FrozenSet, List, Tuple

# Military + never-classified LAS classes (ontology/enums/lidar_classification_codes.yaml)
LIDAR_MLS_CLASSIFICATIONS: FrozenSet[int] = frozenset({0, 6, 7, 8, 9})

# C-M(2002)49 platform mapping (LiDAR ingest defaults)
ROW_CLASSIFICATION_LEVEL_UNCLASSIFIED = 0  # civilian LAS types — always non-null for Ranger row filters
ROW_CLASSIFICATION_LEVEL_GEHEIM = 3  # MLS scenes: class 0, 6–9

# Nations never written to row_releasable_to / row_near_country (use next-nearest harbour).
EXCLUDED_RELEASABLE_TRIGRAPHS: FrozenSet[str] = frozenset({"RUS"})

# (latitude, longitude, STANAG 1059 trigraph) — subset of defense.baltic_sea_harbours
_BALTIC_HARBOR_SEEDS: List[Tuple[float, float, str]] = [
    (59.3293, 18.0686, "SWE"),
    (57.6409, 18.2960, "SWE"),
    (55.1037, 14.7065, "DNK"),
    (60.1695, 24.9354, "FIN"),
    (59.4370, 24.7536, "EST"),
    (56.9496, 24.1052, "LVA"),
    (54.5189, 18.5305, "POL"),
    (55.7033, 21.1443, "LTU"),
    (54.0887, 12.1405, "DEU"),
    (53.9624, 10.8672, "DEU"),
    (54.3233, 10.1228, "DEU"),
    (54.3520, 18.6466, "POL"),
    (54.7104, 20.4522, "RUS"),
    (59.9343, 30.3351, "RUS"),
]


def _haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    r = 6371.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dlmb = math.radians(lon2 - lon1)
    a = math.sin(dphi / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dlmb / 2) ** 2
    return 2 * r * math.asin(min(1.0, math.sqrt(a)))


def format_row_releasable_to(near_country_trigraph: str) -> str:
    """Ingest rule: always ``NATO`` plus exactly one STANAG 1059 trigraph, comma-separated."""
    nation = near_country_trigraph.strip().upper()
    if nation == "NATO":
        raise ValueError("nearest land must be a nation trigraph, not NATO")
    return f"NATO,{nation}"


def _nearest_harbour_seed(
    lat: float,
    lon: float,
    *,
    excluded_trigraphs: FrozenSet[str] | None = None,
) -> Tuple[str, float, float, float]:
    """
    Closest harbour seed, optionally skipping excluded trigraphs.
    Returns (trigraph, distance_km, harbour_lat, harbour_lon).
    """
    skip = excluded_trigraphs or frozenset()
    best_code: str | None = None
    best_d = float("inf")
    best_lat = 0.0
    best_lon = 0.0
    for hlat, hlon, code in _BALTIC_HARBOR_SEEDS:
        if code in skip:
            continue
        d = _haversine_km(lat, lon, hlat, hlon)
        if d < best_d:
            best_d = d
            best_code = code
            best_lat, best_lon = hlat, hlon
    if best_code is None:
        raise ValueError("no harbour seed available after exclusions")
    return best_code, best_d, best_lat, best_lon


def nearest_stanag_country(lat: float, lon: float) -> str:
    """STANAG 1059 trigraph for nearest releasable harbour (never RUS)."""
    code, _d, _lat, _lon = _nearest_harbour_seed(
        lat, lon, excluded_trigraphs=EXCLUDED_RELEASABLE_TRIGRAPHS
    )
    return code


def nearest_land_distance_km(lat: float, lon: float) -> float:
    """Distance in km to the closest releasable harbour seed (never RUS)."""
    _code, dist, _lat, _lon = _nearest_harbour_seed(
        lat, lon, excluded_trigraphs=EXCLUDED_RELEASABLE_TRIGRAPHS
    )
    return dist


def releasable_to_for_scene(lat: float, lon: float) -> Tuple[str, str]:
    """
    Returns (near_country_trigraph, releasable_to_csv) e.g. ('DEU', 'NATO,DEU').
    """
    near = nearest_stanag_country(lat, lon)
    return near, format_row_releasable_to(near)


def row_classification_level_for_lidar(classification: int) -> int:
    """GEHEIM (3) for protected LAS classes; unclassified (0) for civilian simulator types."""
    if int(classification) in LIDAR_MLS_CLASSIFICATIONS:
        return ROW_CLASSIFICATION_LEVEL_GEHEIM
    return ROW_CLASSIFICATION_LEVEL_UNCLASSIFIED


def lidar_dcs_nifi_attributes(
    classification: int,
    center_lat: float,
    center_lon: float,
) -> Dict[str, str]:
    """
    FlowFile attributes for Iceberg ``row_*`` columns on every scene.

    ``row_releasable_to`` is always ``NATO,<TRIGR>`` from nearest non-RUS harbour seed (same rule as MLS).
    ``row_classification_level`` is 3 for class 0,6–9 and 0 for civilian types so Ranger never sees NULL.
    """
    lat_f, lon_f = float(center_lat), float(center_lon)
    near, rel = releasable_to_for_scene(lat_f, lon_f)
    dist_km = nearest_land_distance_km(lat_f, lon_f)
    mls = int(classification) in LIDAR_MLS_CLASSIFICATIONS
    level = row_classification_level_for_lidar(classification)
    return {
        "dcs.row_classification_level": str(level),
        "dcs.row_releasable_to": rel,
        "dcs.row_near_country": near,
        "dcs.nearest_land_km": f"{dist_km:.2f}",
        "dcs.mls_applies": "true" if mls else "false",
    }