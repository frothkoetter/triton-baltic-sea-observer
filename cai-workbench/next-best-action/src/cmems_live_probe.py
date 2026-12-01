"""Optional live Copernicus Marine probe for Baltic Adlergrund (credentials via env)."""

from __future__ import annotations

import math
import os
from datetime import datetime, timedelta, timezone
from typing import Any

from src.cmems_baltic import (
    DATASET_BGC_DAILY,
    DATASET_PHY_HOURLY,
    DATASET_PHY_STATIC,
    DATASET_WAV_HOURLY,
)

ADLERGRUND_LAT = 54.55
ADLERGRUND_LON = 14.10

_ENV_USER = "COPERNICUSMARINE_SERVICE_USERNAME"
_ENV_PASS = "COPERNICUSMARINE_SERVICE_PASSWORD"


def live_credentials_configured() -> bool:
    return bool(os.environ.get(_ENV_USER) and os.environ.get(_ENV_PASS))


def _credential_kwargs() -> dict[str, str]:
    return {
        "username": os.environ[_ENV_USER],
        "password": os.environ[_ENV_PASS],
    }


def copernicusmarine_available() -> bool:
    try:
        import copernicusmarine  # noqa: F401

        return True
    except ImportError:
        return False


def validate_copernicus_credentials() -> bool:
    if not live_credentials_configured():
        return False
    import copernicusmarine

    return bool(
        copernicusmarine.login(
            username=os.environ[_ENV_USER],
            password=os.environ[_ENV_PASS],
            check_credentials_valid=True,
            force_overwrite=False,
        )
    )


def _profile_from_dataset(ds: Any, *, max_depth_m: float) -> list[dict[str, float]]:
    so = ds["so"].isel(time=-1, latitude=0, longitude=0).values
    th = ds["thetao"].isel(time=-1, latitude=0, longitude=0).values
    depths = ds["depth"].values
    out: list[dict[str, float]] = []
    for d, s, t in zip(depths, so, th, strict=True):
        z = float(d)
        if z > max_depth_m:
            break
        if math.isnan(float(s)) or math.isnan(float(t)):
            continue
        out.append({"depth_m": z, "so": float(s), "thetao": float(t)})
    return out


def fetch_baltic_point_bundle(
    lat: float = ADLERGRUND_LAT,
    lon: float = ADLERGRUND_LON,
    *,
    delta_deg: float = 0.05,
    physics_hours: int = 6,
) -> dict[str, Any]:
    """
    Open minimal PHY + WAV + BGC + static subsets at (lat, lon) via copernicusmarine.

    Requires env COPERNICUSMARINE_SERVICE_USERNAME / COPERNICUSMARINE_SERVICE_PASSWORD.
    """
    import copernicusmarine
    import numpy as np

    cred = _credential_kwargs()
    now = datetime.now(timezone.utc)
    phy_start = now - timedelta(hours=physics_hours)
    bgc_start = now - timedelta(days=2)
    bbox = {
        "minimum_longitude": lon - delta_deg,
        "maximum_longitude": lon + delta_deg,
        "minimum_latitude": lat - delta_deg,
        "maximum_latitude": lat + delta_deg,
        "coordinates_selection_method": "nearest",
        "chunk_size_limit": 3,
        **cred,
    }

    ds_phy = copernicusmarine.open_dataset(
        dataset_id=DATASET_PHY_HOURLY,
        variables=["so", "thetao"],
        start_datetime=phy_start,
        end_datetime=now,
        **bbox,
    )
    ds_wav = copernicusmarine.open_dataset(
        dataset_id=DATASET_WAV_HOURLY,
        variables=["VHM0", "VTPK"],
        start_datetime=phy_start,
        end_datetime=now,
        **bbox,
    )
    ds_static = copernicusmarine.open_dataset(
        dataset_id=DATASET_PHY_STATIC,
        variables=["deptho"],
        minimum_longitude=lon - 0.02,
        maximum_longitude=lon + 0.02,
        minimum_latitude=lat - 0.02,
        maximum_latitude=lat + 0.02,
        coordinates_selection_method="nearest",
        chunk_size_limit=1,
        **cred,
    )
    ds_bgc = copernicusmarine.open_dataset(
        dataset_id=DATASET_BGC_DAILY,
        variables=["chl"],
        start_datetime=bgc_start,
        end_datetime=now,
        **bbox,
    )

    try:
        deptho = float(ds_static["deptho"].values.flat[0])
        profile = _profile_from_dataset(ds_phy, max_depth_m=deptho + 2.0)
        vhm0 = float(ds_wav["VHM0"].isel(time=-1).values.flat[0])
        vtpk = float(ds_wav["VTPK"].isel(time=-1).values.flat[0])
        chl = float(np.nanmean(ds_bgc["chl"].values))
        valid = ds_phy["time"].isel(time=-1).values
        try:
            valid_iso = np.datetime_as_string(valid, unit="s")
        except Exception:
            valid_iso = now.isoformat()
        return {
            "valid_time": str(valid_iso),
            "phy": {"deptho": deptho, "profile": profile},
            "wav": {"VHM0": vhm0, "VTPK": vtpk},
            "bgc": {"chl": chl},
        }
    finally:
        ds_phy.close()
        ds_wav.close()
        ds_static.close()
        ds_bgc.close()