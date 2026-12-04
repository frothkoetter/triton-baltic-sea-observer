from __future__ import annotations

import os
import sys
import tempfile
from pathlib import Path
from typing import Any

import numpy as np

_UPLOAD = Path(__file__).resolve().parents[3] / "upload"
if _UPLOAD.as_posix() not in sys.path:
    sys.path.insert(0, _UPLOAD.as_posix())

from lidar_sea_surface import LAS_CLASS_WATER_SURFACE  # noqa: E402
from LidarSimulator import (  # noqa: E402
    LAS_CLASS_NEVER_CLASSIFIED,
    UNDEFINED_VESSEL_LABEL,
    UNCLASSIFIED_FRACTION,
    VESSEL_TYPE_CODES,
    build_single_vessel_points,
    write_baltic_lidar,
)

from triton_sim.config import AppConfig, SimulatorEntry
from triton_sim.nifi_emit import build_envelope, post_ingest
from triton_sim.s3_upload import upload_bytes, unique_key


def tick_lidar(cfg: AppConfig, sim: SimulatorEntry) -> None:
    opts = sim.options
    basename = str(opts.get("output_basename") or "scan")
    if not basename.lower().endswith(".las"):
        basename = f"{basename}.las"

    target_type = str(opts.get("target_vessel_type") or "random")
    unclassified_fraction = float(opts.get("unclassified_fraction", UNCLASSIFIED_FRACTION))
    sea_budget = int(opts.get("sea_surface_budget") or 8000)
    wave_amp = float(opts.get("wave_amplitude_m") or 0.6)

    points, classification, spec, center_lon, center_lat, is_unclassified = (
        build_single_vessel_points(
            seed=None,
            unclassified_fraction=unclassified_fraction,
            sea_surface_budget=max(0, sea_budget),
            wave_amplitude_m=max(0.0, wave_amp),
            target_vessel_type=target_type,
        )
    )

    with tempfile.TemporaryDirectory(prefix="triton_lidar_") as tmp:
        out_path = os.path.join(tmp, basename)
        write_baltic_lidar(out_path, points=points, classification=classification)
        payload = Path(out_path).read_bytes()

    key, filename = unique_key(cfg.prefix_lidar, basename)
    s3_uri = upload_bytes(
        bucket=cfg.s3_bucket,
        key=key,
        data=payload,
        content_type="application/octet-stream",
    )

    if is_unclassified:
        vessel_type = UNDEFINED_VESSEL_LABEL
        vessel_name = UNDEFINED_VESSEL_LABEL
        class_code = LAS_CLASS_NEVER_CLASSIFIED
    else:
        vessel_type = spec.vessel_type
        vessel_name = spec.name
        class_code = VESSEL_TYPE_CODES.get(spec.vessel_type, LAS_CLASS_NEVER_CLASSIFIED)

    sea_count = int(np.sum(classification == LAS_CLASS_WATER_SURFACE))

    body: dict[str, Any] = {
        "s3_uri": s3_uri,
        "lidar.filename": filename,
        "lidar.point_count": str(len(points)),
        "lidar.sea_surface.point_count": str(sea_count),
        "lidar.vessel_type": vessel_type,
        "lidar.vessel_name": vessel_name,
        "lidar.center.lat": str(center_lat),
        "lidar.center.lon": str(center_lon),
        "lidar.heading_deg": str(spec.heading_deg),
        "lidar.classification": str(class_code),
    }
    attributes = {
        "mime.type": "application/json",
        "format": "lidar_s3_pointer",
        "simulator.source": "triton_sim_server",
        "hadoop.file.url": s3_uri,
        "lidar.filename": filename,
        "lidar.vessel_type": vessel_type,
        "lidar.center.lat": str(center_lat),
        "lidar.center.lon": str(center_lon),
    }

    envelope = build_envelope(simulator="lidar", attributes=attributes, body=body)
    post_ingest(
        url=cfg.nifi_ingest_url,
        token=cfg.nifi_ingest_token,
        envelope=envelope,
        timeout_seconds=cfg.nifi_timeout_seconds,
    )