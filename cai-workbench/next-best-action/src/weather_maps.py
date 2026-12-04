"""DWD ICON weather map grids for NBA scoring and HITL overlays."""

from __future__ import annotations

import json
import logging
import math
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .config import Settings
from .env_provider import _http_json

_LOG = logging.getLogger(__name__)

_FIXTURE_DIR = Path(__file__).resolve().parent.parent / "data" / "env_fixtures"
_FIXTURE_MAP_THEATER = _FIXTURE_DIR / "baltic_weather_map_theater.json"
_FIXTURE_MAP_ADLER = _FIXTURE_DIR / "baltic_weather_map_adlergrund.json"


@dataclass
class WeatherMapTheaterSummary:
    radius_km: float
    cell_count: int
    cloud_cover_mean_pct: float
    cloud_cover_max_pct: float
    wind_speed_10m_p90_ms: float
    wind_speed_80m_p90_ms: float
    visibility_min_m: float
    precipitation_max_mm_h: float
    optical_blocked_fraction: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "radius_km": self.radius_km,
            "cell_count": self.cell_count,
            "cloud_cover_mean_pct": round(self.cloud_cover_mean_pct, 1),
            "cloud_cover_max_pct": round(self.cloud_cover_max_pct, 1),
            "wind_speed_10m_p90_ms": round(self.wind_speed_10m_p90_ms, 2),
            "wind_speed_80m_p90_ms": round(self.wind_speed_80m_p90_ms, 2),
            "visibility_min_m": round(self.visibility_min_m, 0),
            "precipitation_max_mm_h": round(self.precipitation_max_mm_h, 2),
            "optical_blocked_fraction": round(self.optical_blocked_fraction, 3),
        }


@dataclass
class WeatherMapSnapshot:
    source: str
    model: str
    valid_time: str | None
    bbox: dict[str, float]
    layers: list[str]
    cells: list[dict[str, Any]]
    incident_sample: dict[str, Any]
    theater: WeatherMapTheaterSummary
    fetched_at: str
    fallback_used: bool = False
    notes: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "source": self.source,
            "model": self.model,
            "valid_time": self.valid_time,
            "bbox": self.bbox,
            "layers": self.layers,
            "cells": self.cells,
            "incident_sample": self.incident_sample,
            "theater_summary": self.theater.to_dict(),
            "fetched_at": self.fetched_at,
            "fallback_used": self.fallback_used,
            "notes": self.notes,
        }


def _haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    r = 6371.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp = math.radians(lat2 - lat1)
    dl = math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * r * math.asin(math.sqrt(a))


def _p90(values: list[float]) -> float:
    if not values:
        return 0.0
    s = sorted(values)
    idx = min(len(s) - 1, int(math.ceil(0.9 * len(s)) - 1))
    return float(s[idx])


def _cells_near(
    cells: list[dict[str, Any]],
    lat: float,
    lon: float,
    radius_km: float,
) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for c in cells:
        d = _haversine_km(lat, lon, float(c["lat"]), float(c["lon"]))
        if d <= radius_km:
            out.append({**c, "distance_km": round(d, 1)})
    return out


def _sample_nearest(cells: list[dict[str, Any]], lat: float, lon: float) -> dict[str, Any]:
    best = None
    best_d = 1e9
    for c in cells:
        d = _haversine_km(lat, lon, float(c["lat"]), float(c["lon"]))
        if d < best_d:
            best_d = d
            best = c
    return dict(best or {})


def _theater_summary(
    cells: list[dict[str, Any]],
    lat: float,
    lon: float,
    radius_km: float,
) -> WeatherMapTheaterSummary:
    near = _cells_near(cells, lat, lon, radius_km)
    if not near:
        near = cells[:1]
    clouds = [float(c.get("cloud_cover_total_pct", c.get("cloud_cover_pct", 0))) for c in near]
    w10 = [float(c.get("wind_speed_10m_ms", 0)) for c in near]
    w80 = [float(c.get("wind_speed_80m_ms", 0)) for c in near]
    vis = [float(c.get("visibility_m", 10000)) for c in near]
    precip = [float(c.get("precipitation_mm_h", 0)) for c in near]
    optical_blocked = sum(1 for x in clouds if x > 15) / max(len(clouds), 1)
    return WeatherMapTheaterSummary(
        radius_km=radius_km,
        cell_count=len(near),
        cloud_cover_mean_pct=sum(clouds) / max(len(clouds), 1),
        cloud_cover_max_pct=max(clouds) if clouds else 0.0,
        wind_speed_10m_p90_ms=_p90(w10),
        wind_speed_80m_p90_ms=_p90(w80),
        visibility_min_m=min(vis) if vis else 10000.0,
        precipitation_max_mm_h=max(precip) if precip else 0.0,
        optical_blocked_fraction=optical_blocked,
    )


def _load_fixture_map(*, theater: bool = True) -> dict[str, Any]:
    path = _FIXTURE_MAP_THEATER if theater else _FIXTURE_MAP_ADLER
    return json.loads(path.read_text(encoding="utf-8"))


def _fetch_live_map(
    base_url: str,
    lat: float,
    lon: float,
    when: datetime,
    radius_km: float,
    timeout_s: float,
) -> dict[str, Any] | None:
    base = base_url.rstrip("/")
    iso = when.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    url = (
        f"{base}/v1/dwd-icon/map?lat={lat:.4f}&lon={lon:.4f}"
        f"&time={iso}&radius_km={radius_km:.0f}"
    )
    data = _http_json(url, timeout_s)
    return data


def merge_map_into_env(env: dict[str, Any], sample: dict[str, Any]) -> dict[str, Any]:
    """Overlay incident grid cell onto env dict (ICON map is authoritative for atmosphere)."""
    out = dict(env)
    if "cloud_cover_total_pct" in sample:
        out["cloud_cover_pct"] = float(sample["cloud_cover_total_pct"])
    elif "cloud_cover_pct" in sample:
        out["cloud_cover_pct"] = float(sample["cloud_cover_pct"])
    if "visibility_m" in sample:
        out["visibility_m"] = float(sample["visibility_m"])
    for h in (10, 80, 120, 180):
        key = f"wind_speed_{h}m_ms"
        if key in sample:
            out[key] = float(sample[key])
    if sample.get("significant_wave_height_m") is not None:
        out["significant_wave_height_m"] = float(sample["significant_wave_height_m"])
    out["weather_map_sample"] = {
        k: sample[k]
        for k in sample
        if k not in ("lat", "lon", "distance_km")
    }
    return out


def resolve_weather_map(
    lat: float,
    lon: float,
    when: datetime | None,
    settings: Settings,
) -> WeatherMapSnapshot | None:
    if not settings.weather_map_enabled:
        return None
    when = when or datetime.now(timezone.utc)
    radius = settings.weather_map_radius_km
    raw: dict[str, Any] | None = None
    fallback = False
    notes: list[str] = []

    if settings.dwd_icon_base_url and settings.env_provider not in ("stub", "off", "payload"):
        raw = _fetch_live_map(
            settings.dwd_icon_base_url,
            lat,
            lon,
            when,
            radius,
            settings.env_http_timeout_s,
        )
        if raw is None:
            fallback = True
            notes.append("Live ICON map fetch failed.")

    if raw is None and settings.weather_map_fixture_fallback:
        raw = _load_fixture_map(theater=True)
        fallback = True
        notes.append(
            "Baltic theater coarse weather map fixture (1° grid, 53.5–61.5°N / 10–30°E)."
        )

    if raw is None:
        return None

    cells = raw.get("cells") or []
    sample = _sample_nearest(cells, lat, lon)
    theater = _theater_summary(cells, lat, lon, radius)
    return WeatherMapSnapshot(
        source=str(raw.get("source", "DWD ICON")),
        model=settings.dwd_icon_model or str(raw.get("source", "icon-eu")),
        valid_time=raw.get("valid_time"),
        bbox=raw.get("bbox") or {},
        layers=list(raw.get("layers") or []),
        cells=cells,
        incident_sample=sample,
        theater=theater,
        fetched_at=datetime.now(timezone.utc).isoformat(),
        fallback_used=fallback,
        notes=notes,
    )