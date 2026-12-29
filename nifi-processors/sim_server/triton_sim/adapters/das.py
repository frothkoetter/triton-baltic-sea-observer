from __future__ import annotations

import random
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

_UPLOAD = Path(__file__).resolve().parents[3] / "upload"
if _UPLOAD.as_posix() not in sys.path:
    sys.path.insert(0, _UPLOAD.as_posix())

from cable_corridor_registry import cable_meta, resolve_cable_asset  # noqa: E402
from das_acoustic_engine import (  # noqa: E402
    DEFAULT_CHANNELS,
    DEFAULT_FS_HZ,
    DEFAULT_SEGMENTS,
    DEFAULT_WINDOW_S,
    MAX_WINDOW_S,
    THREAT_CLASSES,
    batch_geolocation_attributes,
    generate_das_batch,
    monitor_signal_attributes,
    write_hdf5_batch,
)

from triton_sim.config import AppConfig, SimulatorEntry
from triton_sim.nifi_emit import build_envelope, post_ingest
from triton_sim.s3_upload import upload_bytes


def tick_das(cfg: AppConfig, sim: SimulatorEntry) -> None:
    opts = sim.options
    asset_sel = str(opts.get("cable_asset") or "BALTICCONNECTOR")
    n_seg = int(opts.get("segment_count") or DEFAULT_SEGMENTS)
    n_ch = int(opts.get("channel_count") or DEFAULT_CHANNELS)
    win_s = float(opts.get("window_seconds") or DEFAULT_WINDOW_S)
    win_s = max(1.0, min(win_s, MAX_WINDOW_S))
    fs = float(opts.get("sample_rate_hz") or DEFAULT_FS_HZ)
    monitor_raw = str(opts.get("monitor_signal") or "OFF").strip()
    monitor_signal = None if monitor_raw in ("", "OFF") else monitor_raw

    asset = resolve_cable_asset(asset_sel, rng=None)
    segments, batch_meta = generate_das_batch(
        asset,
        n_segments=min(24, max(1, n_seg)),
        n_channels=min(128, max(8, n_ch)),
        window_s=win_s,
        fs_hz=fs,
        seed=None,
        monitor_signal=monitor_signal,
    )
    meta = cable_meta(asset)
    body_bytes = write_hdf5_batch(segments, batch_meta)

    threats = ",".join(sorted({s.threat_class for s in segments}))
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    batch_id = uuid.uuid4().hex[:12]
    file_name = f"das_{asset.lower()}_{len(segments)}seg_{stamp}_{batch_id}.h5"
    key = f"{cfg.prefix_das.rstrip('/')}/{file_name}"

    s3_uri = upload_bytes(
        bucket=cfg.s3_bucket,
        key=key,
        data=body_bytes,
        content_type="application/x-hdf5",
    )

    geo_attrs = batch_geolocation_attributes(segments)
    mon_attrs = monitor_signal_attributes(batch_meta)
    primary_index = "0"
    for k, v in geo_attrs.items():
        if k == "das.segment.index":
            primary_index = str(v)
            break

    attributes: dict[str, str] = {
        "mime.type": "application/json",
        "format": "das_s3_pointer",
        "simulator.source": "triton_sim_server",
        "das.schema": "triton/das-cable/v1",
        "das.batch.id": batch_id,
        "das.cable.asset.selection": asset_sel,
        "das.cable.asset": asset,
        "das.cable.id": str(meta["id"]),
        "das.cable.name": str(meta["name"]),
        "das.segment.count": str(len(segments)),
        "das.channel.count": str(n_ch),
        "das.window.seconds": str(win_s),
        "das.fs_hz": str(int(fs)),
        "das.threat.classes": threats,
        "das.threat.catalog": ",".join(THREAT_CLASSES),
        "filename": file_name,
        "hadoop.file.url": s3_uri,
    }
    for k, v in geo_attrs.items():
        attributes[k] = str(v)
    for k, v in mon_attrs.items():
        attributes[k] = str(v)

    body: dict[str, Any] = {
        "s3_uri": s3_uri,
        "uri": s3_uri,
        "segment_index": primary_index,
        "das.cable.asset": asset,
        "filename": file_name,
    }

    envelope = build_envelope(simulator="das", attributes=attributes, body=body)
    post_ingest(
        url=cfg.nifi_ingest_url,
        token=cfg.nifi_ingest_token,
        envelope=envelope,
        timeout_seconds=cfg.nifi_timeout_seconds,
    )