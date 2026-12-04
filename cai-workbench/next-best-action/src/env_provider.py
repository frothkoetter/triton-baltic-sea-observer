"""Resolve maritime atmosphere/ocean physics for NBA gates (CMEMS + DWD ICON)."""

from __future__ import annotations

import json
import logging
import math
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.error import URLError
from urllib.request import Request, urlopen

from .cmems_baltic import (
    PRODUCT_BGC,
    PRODUCT_PHY,
    PRODUCT_WAV,
    alb_penetration_from_optics,
    cmems_subset_url,
    normalize_cmems_bundle,
    turbidity_flag,
)
from .config import Settings

_LOG = logging.getLogger(__name__)

_FIXTURE_DIR = Path(__file__).resolve().parent.parent / "data" / "env_fixtures"
_GREIFSWALD_FIXTURE = _FIXTURE_DIR / "greifswald_adlergrund.json"

CMEMS_PRODUCT = "BALTICSEA_ANALYSISFORECAST_PHY_003_006"


@dataclass
class EnvironmentProvenance:
    provider_mode: str
    cmems_product: str | None = None
    dwd_model: str | None = None
    grid_point: dict[str, float] | None = None
    valid_time: str | None = None
    fetched_at: str | None = None
    fallback_used: bool = False
    notes: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "provider_mode": self.provider_mode,
            "cmems_product": self.cmems_product,
            "dwd_model": self.dwd_model,
            "grid_point": self.grid_point,
            "valid_time": self.valid_time,
            "fetched_at": self.fetched_at,
            "fallback_used": self.fallback_used,
            "notes": self.notes,
        }


def _seastate_from_wave_height(h_m: float) -> int:
    """WMO Douglas scale approximation from significant wave height (m)."""
    if h_m < 0.1:
        return 0
    if h_m < 0.5:
        return 2
    if h_m < 1.25:
        return 3
    if h_m < 2.5:
        return 4
    if h_m < 4.0:
        return 5
    if h_m < 6.0:
        return 6
    return 7


def _is_night(lat: float, lon: float, when: datetime) -> bool:
    """Solar elevation proxy: civil twilight threshold ~ -6 deg (simplified)."""
    # November Baltic: rough heuristic without heavy deps
    utc_hour = when.hour + when.minute / 60.0
    # Longitude shifts local solar time; latitude drives day length in autumn
    solar_noon_offset = (lon - 15.0) / 15.0
    local_hour = (utc_hour + solar_noon_offset) % 24
    autumn_daylength_h = 9.0 - abs(lat - 55.0) * 0.15
    dawn = 12.0 - autumn_daylength_h / 2
    dusk = 12.0 + autumn_daylength_h / 2
    # Civil twilight cushion (~1.5 h)
    return local_hour < (dawn - 1.5) or local_hour > (dusk + 1.5)


def _turbidity_high(
    chlorophyll_mg_m3: float | None,
    salinity_delta: float,
    kd_490: float | None = None,
) -> bool:
    return turbidity_flag(
        chlorophyll_mg_m3=chlorophyll_mg_m3,
        kd_490=kd_490,
        salinity_delta=salinity_delta,
    )


def _http_json(url: str, timeout_s: float, headers: dict[str, str] | None = None) -> dict[str, Any] | None:
    hdrs = {"Accept": "application/json", **(headers or {})}
    try:
        req = Request(url, headers=hdrs, method="GET")
        with urlopen(req, timeout=timeout_s) as resp:
            raw = resp.read().decode("utf-8")
            return json.loads(raw)
    except (URLError, TimeoutError, json.JSONDecodeError, ValueError) as exc:
        _LOG.warning("env_provider HTTP failed %s: %s", url, exc)
        return None


def _load_greifswald_fixture() -> dict[str, Any]:
    return json.loads(_GREIFSWALD_FIXTURE.read_text(encoding="utf-8"))


def _fetch_dwd_icon(
    base_url: str,
    lat: float,
    lon: float,
    when: datetime,
    timeout_s: float,
) -> dict[str, Any] | None:
    """GET {base}/v1/dwd-icon?lat=&lon=&time=ISO (contract for Triton weather service)."""
    base = base_url.rstrip("/")
    iso = when.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    url = f"{base}/v1/dwd-icon?lat={lat:.4f}&lon={lon:.4f}&time={iso}"
    data = _http_json(url, timeout_s)
    if not data:
        return None
    return data.get("fields") or data


def _fetch_cmems_stub_api(
    api_url: str,
    lat: float,
    lon: float,
    when: datetime,
    timeout_s: float,
    product: str,
    *,
    radius_km: float = 85.0,
    use_triple: bool = True,
) -> dict[str, Any] | None:
    """JSON gateway: prefer /subset/baltic (phy+wav+bgc), legacy /subset?product=."""
    if not api_url:
        return None
    base = api_url.rstrip("/")
    iso = when.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    if use_triple:
        url = cmems_subset_url(base, lat, lon, iso, radius_km)
        data = _http_json(url, timeout_s)
        if data:
            return data
    url = f"{base}/subset?product={product}&lat={lat:.4f}&lon={lon:.4f}&time={iso}"
    return _http_json(url, timeout_s)


def _fixture_cmems_bundle(fix: dict[str, Any]) -> dict[str, Any]:
    if fix.get("phy") or fix.get("wav") or fix.get("bgc"):
        return normalize_cmems_bundle(fix)
    legacy = fix.get("cmems")
    if legacy:
        return normalize_cmems_bundle({"cmems": legacy, "products": fix.get("products")})
    return {}


def _merge_env_dict(
    payload: dict[str, Any],
    lat: float,
    lon: float,
    when: datetime,
    *,
    cmems: dict[str, Any] | None,
    icon: dict[str, Any] | None,
    derived: dict[str, Any] | None,
) -> dict[str, Any]:
    out = dict(payload)
    if cmems:
        for key in (
            "halocline_depth_m",
            "thermocline_depth_m",
            "surface_salinity_psu",
            "deep_salinity_psu",
            "significant_wave_height_m",
            "mean_wave_period_s",
            "water_depth_m",
            "chlorophyll_mg_m3",
            "kd_490_m_inv",
            "secchi_depth_m",
            "bottom_temperature_c",
            "current_u_ms",
            "current_v_ms",
            "sea_ice_concentration",
            "sea_ice_thickness_m",
            "shallow_homogeneous_column",
            "halocline_in_column",
            "salinity_column_delta_psu",
            "sound_speed_surface_ms",
            "cmems_products",
        ):
            if key in cmems and cmems[key] is not None:
                out[key] = cmems[key]
        swh = float(out.get("significant_wave_height_m", 0))
        if "seastate" not in payload or payload.get("env_override_seastate") is not True:
            out["seastate"] = _seastate_from_wave_height(swh)
    if icon:
        cc = float(icon.get("cloud_cover_total_pct", icon.get("cloud_cover_pct", 0)))
        out["cloud_cover_pct"] = cc
        out["visibility_m"] = float(icon.get("visibility_m", 10000))
        for h in (10, 80, 120, 180):
            key = f"wind_speed_{h}m_ms"
            if key in icon:
                out[key] = float(icon[key])
    if derived:
        for k, v in derived.items():
            if k == "seastate_wmo":
                continue
            out[k] = v
    sal_delta = abs(
        float(out.get("deep_salinity_psu", 10)) - float(out.get("surface_salinity_psu", 7))
    )
    chl_val = out.get("chlorophyll_mg_m3")
    chl_f = float(chl_val) if chl_val is not None else None
    kd_val = out.get("kd_490_m_inv")
    kd_f = float(kd_val) if kd_val is not None else None
    if "turbidity_high" not in payload or not payload.get("env_lock_turbidity"):
        if cmems and "turbidity_high" in cmems:
            out["turbidity_high"] = bool(cmems.get("turbidity_high"))
        else:
            out["turbidity_high"] = _turbidity_high(chl_f, sal_delta, kd_f)
    if icon or derived:
        if "night" not in payload or not payload.get("env_lock_night"):
            if derived and "night" in derived:
                out["night"] = bool(derived["night"])
            else:
                out["night"] = _is_night(lat, lon, when)
    vis = float(out.get("visibility_m", 10000))
    zsd = out.get("secchi_depth_m")
    zsd_f = float(zsd) if zsd is not None else None
    if not payload.get("env_lock_alb_penetration"):
        out["alb_effective_penetration_m"] = alb_penetration_from_optics(
            kd_490=kd_f,
            secchi_m=zsd_f,
            chlorophyll_mg_m3=chl_f,
            visibility_m=vis,
            turbidity_high=bool(out.get("turbidity_high")),
        )
    return out


def resolve_environment(
    payload: dict[str, Any],
    lat: float,
    lon: float,
    when: datetime | None,
    settings: Settings,
) -> tuple[dict[str, Any], EnvironmentProvenance]:
    when = when or datetime.now(timezone.utc)
    mode = (settings.env_provider or "stub").strip().lower()
    prov = EnvironmentProvenance(
        provider_mode=mode,
        grid_point={"lat": lat, "lon": lon},
        fetched_at=datetime.now(timezone.utc).isoformat(),
    )

    if mode in ("payload", "stub", "off"):
        prov.notes.append("Using alert payload only (no external env fetch).")
        merged = _merge_env_dict(payload, lat, lon, when, cmems=None, icon=None, derived=None)
        return merged, prov

    cmems: dict[str, Any] | None = None
    icon: dict[str, Any] | None = None
    derived: dict[str, Any] | None = None

    if mode == "fixture" or (
        mode.startswith("cmems") and settings.env_fixture_fallback
    ):
        fix = _load_greifswald_fixture()
        if abs(lat - 54.55) < 0.3 and abs(lon - 14.10) < 0.3:
            cmems = _fixture_cmems_bundle(fix)
            icon = fix.get("dwd_icon")
            derived = fix.get("derived")
            prov.cmems_product = fix.get("product_id", PRODUCT_PHY)
            prov.notes.append(
                f"CMEMS bundle: {PRODUCT_PHY} + {PRODUCT_WAV} + {PRODUCT_BGC}"
            )
            prov.dwd_model = fix.get("dwd_model", "icon-eu")
            prov.valid_time = fix.get("valid_time")
            prov.fallback_used = mode != "fixture"
            prov.notes.append("Greifswald/Adlergrund fixture grid applied.")
        elif mode == "fixture":
            prov.notes.append("No fixture for coordinate; merged from payload heuristics.")
            merged = _merge_env_dict(payload, lat, lon, when, cmems=None, icon=None, derived=None)
            return merged, prov

    if mode in ("cmems", "cmems+icon", "cmems_icon", "live", "cmems-direct"):
        prov.cmems_product = settings.cmems_product or CMEMS_PRODUCT
        raw_live: dict[str, Any] | None = None
        if mode != "cmems-direct" and settings.cmems_api_url:
            raw_live = _fetch_cmems_stub_api(
                settings.cmems_api_url,
                lat,
                lon,
                when,
                settings.env_http_timeout_s,
                prov.cmems_product,
                radius_km=settings.weather_map_radius_km,
            )
        use_direct = (
            mode == "cmems-direct"
            or settings.cmems_direct
            or (not settings.cmems_api_url and mode in ("cmems", "live"))
        )
        if raw_live is None and use_direct:
            from .cmems_live_probe import fetch_baltic_point_bundle, live_credentials_configured

            if live_credentials_configured():
                try:
                    raw_live = fetch_baltic_point_bundle(lat, lon)
                    prov.notes.append(
                        "CMEMS Copernicus Marine direct (PHY+WAV+static+BGC P1D-m)"
                    )
                except Exception as exc:
                    _LOG.warning("CMEMS direct subset failed: %s", exc)
                    prov.notes.append(f"CMEMS direct failed: {type(exc).__name__}")
        if raw_live:
            cmems = normalize_cmems_bundle(raw_live)
            prov.valid_time = raw_live.get("valid_time")
            prov.fallback_used = False
        elif settings.env_fixture_fallback and not cmems:
            fix = _load_greifswald_fixture()
            cmems = _fixture_cmems_bundle(fix)
            icon = icon or fix.get("dwd_icon")
            derived = derived or fix.get("derived")
            prov.fallback_used = True
            prov.notes.append("CMEMS fetch failed; fixture fallback.")

    if mode in ("icon", "cmems+icon", "cmems_icon", "live"):
        prov.dwd_model = settings.dwd_icon_model or "icon-eu"
        if settings.dwd_icon_base_url:
            icon_live = _fetch_dwd_icon(
                settings.dwd_icon_base_url,
                lat,
                lon,
                when,
                settings.env_http_timeout_s,
            )
            if icon_live:
                icon = icon_live
            elif settings.env_fixture_fallback and not icon:
                fix = _load_greifswald_fixture()
                icon = fix.get("dwd_icon")
                derived = derived or fix.get("derived")
                prov.fallback_used = True
                prov.notes.append("DWD ICON fetch failed; fixture fallback.")
        elif mode.startswith("cmems") and icon is None and settings.env_fixture_fallback:
            fix = _load_greifswald_fixture()
            icon = fix.get("dwd_icon")
            derived = derived or fix.get("derived")

    merged = _merge_env_dict(payload, lat, lon, when, cmems=cmems, icon=icon, derived=derived)
    prov.notes.append(
        f"Halocline ~{merged.get('halocline_depth_m', '?')} m; "
        f"seastate {merged.get('seastate')}; cloud {merged.get('cloud_cover_pct')}%."
    )
    return merged, prov


def acoustic_layer_assessment(env_dict: dict[str, Any]) -> dict[str, Any]:
    """Parameterize passive multistatistic buoy search depths vs halocline."""
    halo = float(env_dict.get("halocline_depth_m", 70.0))
    depth = float(env_dict.get("water_depth_m", 20.0))
    surface_s = float(env_dict.get("surface_salinity_psu", 7.0))
    deep_s = float(env_dict.get("deep_salinity_psu", 10.5))
    ss = int(env_dict.get("seastate", 0))
    sal_delta = deep_s - surface_s
    shallow_homogeneous = bool(env_dict.get("shallow_homogeneous_column"))
    halocline_in_column = env_dict.get("halocline_in_column", depth >= halo - 5)
    column_below_halocline = bool(halocline_in_column) and depth >= halo - 5
    if shallow_homogeneous or sal_delta < 1.5:
        acoustic_contrast = "low"
        column_below_halocline = False
    else:
        acoustic_contrast = "high" if sal_delta >= 3 else "moderate"
    recommend_above = not shallow_homogeneous
    recommend_below = column_below_halocline and sal_delta >= 2.0
    ice = float(env_dict.get("sea_ice_concentration", 0) or 0)
    return {
        "halocline_depth_m": halo,
        "water_column_reaches_halocline": column_below_halocline,
        "shallow_homogeneous_column": shallow_homogeneous,
        "salinity_gradient_psu": round(sal_delta, 2),
        "deploy_passive_above_halocline": recommend_above,
        "deploy_passive_below_halocline": recommend_below and depth > 25,
        "an_ssq_955_feasible": ss <= 5 and ice < 0.1,
        "sea_ice_blocks_passive": ice >= 0.15,
        "acoustic_contrast": acoustic_contrast,
    }