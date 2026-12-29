from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml


@dataclass
class SimulatorEntry:
    name: str
    enabled: bool
    interval_seconds: float
    options: dict[str, Any] = field(default_factory=dict)


@dataclass
class AppConfig:
    control_bind: str
    control_token: str
    nifi_ingest_url: str
    nifi_ingest_token: str
    nifi_timeout_seconds: int
    s3_bucket: str
    prefix_lidar: str
    prefix_das: str
    state_dir: Path
    loop_sleep_seconds: float
    simulators: dict[str, SimulatorEntry]


def _env(name: str, default: str = "") -> str:
    return os.environ.get(name, default).strip()


def load_config(path: str | Path | None = None) -> AppConfig:
    cfg_path = Path(path or _env("SIM_CONFIG", "config.yaml"))
    raw: dict[str, Any] = {}
    if cfg_path.is_file():
        raw = yaml.safe_load(cfg_path.read_text(encoding="utf-8")) or {}

    control = raw.get("control") or {}
    nifi = raw.get("nifi") or {}
    s3 = raw.get("s3") or {}
    sup = raw.get("supervisor") or {}
    sims_raw = raw.get("simulators") or {}

    simulators: dict[str, SimulatorEntry] = {}
    for name, block in sims_raw.items():
        if not isinstance(block, dict):
            continue
        interval = float(block.get("interval_seconds") or 60)
        enabled = bool(block.get("enabled", False))
        opts = {k: v for k, v in block.items() if k not in ("enabled", "interval_seconds")}
        simulators[name] = SimulatorEntry(
            name=name, enabled=enabled, interval_seconds=interval, options=opts
        )

    return AppConfig(
        control_bind=str(control.get("bind") or "127.0.0.1:8765"),
        control_token=_env("SIM_CONTROL_TOKEN", str(control.get("token") or "")),
        nifi_ingest_url=_env("NIFI_INGEST_URL", str(nifi.get("ingest_url") or "")),
        nifi_ingest_token=_env("NIFI_INGEST_TOKEN", str(nifi.get("token") or "")),
        nifi_timeout_seconds=int(nifi.get("timeout_seconds") or 120),
        s3_bucket=_env("SIM_S3_BUCKET", str(s3.get("bucket") or "")),
        prefix_lidar=str(s3.get("prefix_lidar") or "triton/lidar/").rstrip("/") + "/",
        prefix_das=str(s3.get("prefix_das") or "triton/das/").rstrip("/") + "/",
        state_dir=Path(_env("SIM_STATE_DIR", str(raw.get("state_dir") or "/var/lib/triton-sim"))),
        loop_sleep_seconds=float(sup.get("loop_sleep_seconds") or 0.5),
        simulators=simulators,
    )