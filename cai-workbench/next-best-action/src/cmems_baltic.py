"""Baltic MFC triple-product CMEMS mapping for Triton physics gates."""

from __future__ import annotations

import math
from typing import Any

PRODUCT_PHY = "BALTICSEA_ANALYSISFORECAST_PHY_003_006"
PRODUCT_WAV = "BALTICSEA_ANALYSISFORECAST_WAV_003_010"
PRODUCT_BGC = "BALTICSEA_ANALYSISFORECAST_BGC_003_007"

DATASET_PHY_HOURLY = "cmems_mod_bal_phy_anfc_PT1H-i"
DATASET_PHY_STATIC = "cmems_mod_bal_phy_anfc_static"
DATASET_WAV_HOURLY = "cmems_mod_bal_wav_anfc_PT1H-i"
DATASET_BGC_HOURLY = "cmems_mod_bal_bgc_anfc_PT1H-i"
# Hourly BGC dataset id may be absent in catalogue; daily mean is used for live probes.
DATASET_BGC_DAILY = "cmems_mod_bal_bgc_anfc_P1D-m"

MIN_COLUMN_SALINITY_DELTA_PSU = 1.5
SHALLOW_DEPTH_GATE_M = 15.0


def _sorted_profile(levels: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return sorted(levels, key=lambda x: float(x.get("depth_m", x.get("depth", 0))))


def derive_layer_depth(
    profile: list[dict[str, Any]],
    field: str,
    *,
    min_gradient: float,
) -> float | None:
    """Depth (m) of maximum |d(field)/dz|; None if profile too flat."""
    levels = _sorted_profile(profile)
    if len(levels) < 2:
        return None
    best_z: float | None = None
    best_g = 0.0
    for i in range(1, len(levels)):
        z0 = float(levels[i - 1].get("depth_m", levels[i - 1].get("depth", 0)))
        z1 = float(levels[i].get("depth_m", levels[i].get("depth", 0)))
        dz = z1 - z0
        if dz <= 0:
            continue
        v0 = levels[i - 1].get(field)
        v1 = levels[i].get(field)
        if v0 is None or v1 is None:
            continue
        g = abs(float(v1) - float(v0)) / dz
        if g > best_g:
            best_g = g
            best_z = (z0 + z1) / 2.0
    if best_g < min_gradient or best_z is None:
        return None
    return best_z


def derive_halocline_depth_m(profile: list[dict[str, Any]]) -> float | None:
    return derive_layer_depth(profile, "so", min_gradient=0.04)


def derive_thermocline_depth_m(profile: list[dict[str, Any]]) -> float | None:
    return derive_layer_depth(profile, "thetao", min_gradient=0.08)


def salinity_from_profile(profile: list[dict[str, Any]], water_depth_m: float) -> tuple[float, float]:
    levels = _sorted_profile(profile)
    if not levels:
        return 7.0, 10.0
    surface = float(levels[0].get("so", 7.0))
    deep = surface
    for lv in levels:
        z = float(lv.get("depth_m", lv.get("depth", 0)))
        if z <= water_depth_m + 0.5:
            deep = float(lv.get("so", deep))
    return surface, deep


def sound_speed_mackenzie(thetao_c: float, so_psu: float, depth_m: float) -> float:
    """Simplified Mackenzie (1981) — indicative for acoustic audit."""
    t = thetao_c
    s = so_psu
    z = depth_m
    return (
        1448.96
        + 4.591 * t
        - 0.05304 * t**2
        + 2.374e-4 * t**3
        + 1.34 * (s - 35)
        + 0.0163 * z
        + 1.675e-7 * z**2
        - 0.0103 * t * (s - 35)
        - 0.0007 * t * z
    )


def alb_penetration_from_optics(
    *,
    kd_490: float | None,
    secchi_m: float | None,
    chlorophyll_mg_m3: float | None,
    visibility_m: float,
    turbidity_high: bool,
) -> float:
    if kd_490 is not None and kd_490 > 0:
        # Green ALB ~532 nm: scale 490 nm kd slightly
        pen = min(25.0, 2.3 / (kd_490 * 1.15))
        return max(1.5, pen)
    if secchi_m is not None and secchi_m > 0:
        return min(20.0, max(1.5, secchi_m * 0.45))
    if chlorophyll_mg_m3 is not None and chlorophyll_mg_m3 >= 1.8:
        return min(4.0, max(1.5, 8.0 / chlorophyll_mg_m3))
    if turbidity_high:
        return min(3.5, max(1.5, visibility_m / 1200.0))
    return min(15.0, max(5.0, visibility_m / 400.0))


def turbidity_flag(
    *,
    chlorophyll_mg_m3: float | None,
    kd_490: float | None,
    salinity_delta: float,
) -> bool:
    if kd_490 is not None and kd_490 >= 0.35:
        return True
    if chlorophyll_mg_m3 is not None and chlorophyll_mg_m3 >= 1.8:
        return True
    return salinity_delta > 4.0 and chlorophyll_mg_m3 is not None and chlorophyll_mg_m3 >= 1.2


def normalize_cmems_bundle(raw: dict[str, Any]) -> dict[str, Any]:
    """
    Merge gateway JSON {phy, wav, bgc} or legacy flat `cmems` into Triton env fields.
  Gateway may return:
    - { "phy": {...}, "wav": {...}, "bgc": {...}, "valid_time": "..." }
    - { "cmems": {...} } legacy single blob
    """
    if raw.get("phy") or raw.get("wav") or raw.get("bgc"):
        phy = dict(raw.get("phy") or {})
        wav = dict(raw.get("wav") or {})
        bgc = dict(raw.get("bgc") or {})
    else:
        blob = dict(raw.get("cmems") or raw)
        phy = blob
        wav = {}
        bgc = {}

    out: dict[str, Any] = {"cmems_products": raw.get("products") or {
        "phy": PRODUCT_PHY,
        "wav": PRODUCT_WAV,
        "bgc": PRODUCT_BGC,
    }}

    depth = float(
        phy.get("deptho")
        or phy.get("bathymetry_depth_m")
        or phy.get("water_depth_m")
        or 20.0
    )
    out["water_depth_m"] = depth

    swh = wav.get("VHM0")
    if swh is None:
        swh = wav.get("significant_wave_height_m")
    if swh is None:
        swh = phy.get("significant_wave_height_m")
    if swh is not None:
        out["significant_wave_height_m"] = float(swh)
    if wav.get("VTPK") is not None:
        out["mean_wave_period_s"] = float(wav["VTPK"])
    if wav.get("VMDR") is not None:
        out["mean_wave_direction_deg"] = float(wav["VMDR"])

    profile = phy.get("profile") or phy.get("vertical_profile")
    if profile and isinstance(profile, list):
        halo = derive_halocline_depth_m(profile)
        thermo = derive_thermocline_depth_m(profile)
        surf_s, deep_s = salinity_from_profile(profile, depth)
        out["surface_salinity_psu"] = surf_s
        out["deep_salinity_psu"] = deep_s
        if halo is not None and depth >= halo - 2:
            out["halocline_depth_m"] = halo
        elif depth < 25:
            out["halocline_depth_m"] = depth + 100.0
            out["halocline_in_column"] = False
        else:
            out["halocline_depth_m"] = float(phy.get("halocline_depth_m", 70.0))
        out["thermocline_depth_m"] = thermo or float(phy.get("thermocline_depth_m", 30.0))
        if profile:
            lv0 = _sorted_profile(profile)[0]
            t0 = float(lv0.get("thetao", 10.0))
            out["sound_speed_surface_ms"] = round(sound_speed_mackenzie(t0, surf_s, 0.5), 1)
    else:
        out["surface_salinity_psu"] = float(phy.get("surface_salinity_psu", 7.0))
        out["deep_salinity_psu"] = float(phy.get("deep_salinity_psu", 10.5))
        out["halocline_depth_m"] = float(phy.get("halocline_depth_m", 70.0))
        out["thermocline_depth_m"] = float(phy.get("thermocline_depth_m", 30.0))
        if depth < 25 and abs(out["deep_salinity_psu"] - out["surface_salinity_psu"]) < MIN_COLUMN_SALINITY_DELTA_PSU:
            out["halocline_in_column"] = False

    if phy.get("bottomT") is not None:
        out["bottom_temperature_c"] = float(phy["bottomT"])
    if phy.get("uo") is not None:
        out["current_u_ms"] = float(phy["uo"])
    if phy.get("vo") is not None:
        out["current_v_ms"] = float(phy["vo"])
    if phy.get("siconc") is not None:
        out["sea_ice_concentration"] = float(phy["siconc"])
    if phy.get("sithick") is not None:
        out["sea_ice_thickness_m"] = float(phy["sithick"])

    chl = bgc.get("chl") if bgc.get("chl") is not None else bgc.get("chlorophyll_mg_m3")
    if chl is None:
        chl = phy.get("chlorophyll_mg_m3")
    if chl is not None:
        out["chlorophyll_mg_m3"] = float(chl)
    kd = bgc.get("kd") if bgc.get("kd") is not None else bgc.get("kd_490")
    if kd is not None:
        out["kd_490_m_inv"] = float(kd)
    zsd = bgc.get("zsd") if bgc.get("zsd") is not None else bgc.get("secchi_m")
    if zsd is not None:
        out["secchi_depth_m"] = float(zsd)

    sal_delta = abs(out["deep_salinity_psu"] - out["surface_salinity_psu"])
    out["turbidity_high"] = turbidity_flag(
        chlorophyll_mg_m3=out.get("chlorophyll_mg_m3"),
        kd_490=out.get("kd_490_m_inv"),
        salinity_delta=sal_delta,
    )
    out["salinity_column_delta_psu"] = round(sal_delta, 2)
    out["shallow_homogeneous_column"] = (
        depth <= SHALLOW_DEPTH_GATE_M
        and sal_delta < MIN_COLUMN_SALINITY_DELTA_PSU
    )
    return out


def cmems_subset_url(base: str, lat: float, lon: float, iso_time: str, radius_km: float) -> str:
    base = base.rstrip("/")
    return (
        f"{base}/subset/baltic?"
        f"lat={lat:.4f}&lon={lon:.4f}&time={iso_time}"
        f"&radius_km={radius_km:.0f}"
        f"&products=phy,wav,bgc"
    )