"""Environment configuration for NBA Phase 0."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path


def _env_bool(name: str, default: bool = False) -> bool:
    raw = os.environ.get(name)
    if raw is None:
        return default
    return raw.strip().lower() in ("1", "true", "yes", "on")


def _split_csv(name: str, default: str) -> list[str]:
    raw = os.environ.get(name, default)
    return [p.strip() for p in raw.split(",") if p.strip()]


@dataclass
class Settings:
    trino_catalog: str = field(
        default_factory=lambda: os.environ.get("NBA_TRINO_CATALOG", "iceberg")
    )
    trino_schema: str = field(
        default_factory=lambda: os.environ.get("NBA_TRINO_SCHEMA", "defense")
    )
    snapshot_tables: list[str] = field(
        default_factory=lambda: _split_csv(
            "NBA_SNAPSHOT_TABLES", "ships,ais_events_ice"
        )
    )
    artifacts_dir: Path = field(default_factory=lambda: Path("artifacts/nba"))
    persist_trino: bool = field(
        default_factory=lambda: _env_bool("NBA_PERSIST_TRINO", False)
    )
    materialize_facts: bool = field(
        default_factory=lambda: _env_bool("NBA_MATERIALIZE", False)
    )
    mat_row_limit: int = field(
        default_factory=lambda: int(os.environ.get("NBA_MAT_ROW_LIMIT", "25000"))
    )
    demo_mode: bool = field(
        default_factory=lambda: _env_bool("NBA_DEMO_GREIFSWALD", False)
    )
    offline_snapshots: bool = field(
        default_factory=lambda: _env_bool("NBA_OFFLINE", False)
    )
    use_iceberg_mcp: bool = field(
        default_factory=lambda: _env_bool("NBA_USE_ICEBERG_MCP", False)
    )
    shacl_gate: bool = field(
        default_factory=lambda: _env_bool("NBA_SHACL_GATE", False)
    )
    export_decision_ttl: bool = field(
        default_factory=lambda: _env_bool("NBA_EXPORT_DECISION_TTL", True)
    )
    crewai_persist: bool = field(
        default_factory=lambda: _env_bool("NBA_CREWAI_PERSIST", False)
    )
    data_class: str = field(
        default_factory=lambda: os.environ.get("NBA_DATA_CLASS", "defense")
    )

    # Greifswald / Adlergrund reference
    demo_lat: float = field(default_factory=lambda: float(os.environ.get("NBA_DEMO_LAT", "54.55")))
    demo_lon: float = field(default_factory=lambda: float(os.environ.get("NBA_DEMO_LON", "14.10")))
    sim_ticks: int = field(
        default_factory=lambda: int(os.environ.get("NBA_SIM_TICKS", "6"))
    )
    phase: int = field(default_factory=lambda: int(os.environ.get("NBA_PHASE", "1")))

    exit_if_quiet: bool = field(
        default_factory=lambda: _env_bool("NBA_EXIT_IF_QUIET", False)
    )
    dedupe_hours: float = field(
        default_factory=lambda: float(os.environ.get("NBA_DEDUPE_HOURS", "6"))
    )
    alert_candidate_limit: int = field(
        default_factory=lambda: int(os.environ.get("NBA_ALERT_LIMIT", "5"))
    )
    enable_pipeline_blackout: bool = field(
        default_factory=lambda: _env_bool("NBA_PIPELINE_BLACKOUT", True)
    )
    enable_das_cable_threat: bool = field(
        default_factory=lambda: _env_bool("NBA_DAS_CABLE_THREAT", True)
    )
    lagebild_artifacts_dir: Path | None = field(default=None)
    skip_llm: bool = field(
        default_factory=lambda: _env_bool("NBA_SKIP_LLM", False)
    )
    sap_readiness_mode: str = field(
        default_factory=lambda: os.environ.get("NBA_SAP_READINESS_MODE", "off").strip().lower()
    )
    sap_readiness_sample_path: str | None = field(
        default_factory=lambda: os.environ.get("NBA_SAP_READINESS_SAMPLE_PATH") or None
    )
    sap_capability_map_path: str | None = field(
        default_factory=lambda: os.environ.get("NBA_SAP_CAPABILITY_MAP_PATH") or None
    )
    fmn_mode: str = field(
        default_factory=lambda: os.environ.get("NBA_FMN_MODE", "off").strip().lower()
    )

    env_provider: str = field(
        default_factory=lambda: os.environ.get("NBA_ENV_PROVIDER", "stub").strip().lower()
    )
    env_fixture_fallback: bool = field(
        default_factory=lambda: _env_bool("NBA_ENV_FIXTURE_FALLBACK", True)
    )
    cmems_product: str = field(
        default_factory=lambda: os.environ.get(
            "NBA_CMEMS_PRODUCT", "BALTICSEA_ANALYSISFORECAST_PHY_003_006"
        )
    )
    cmems_api_url: str = field(
        default_factory=lambda: os.environ.get("NBA_CMEMS_API_URL", "").strip()
    )
    cmems_direct: bool = field(
        default_factory=lambda: _env_bool("NBA_CMEMS_DIRECT", False)
    )
    dwd_icon_base_url: str = field(
        default_factory=lambda: os.environ.get("NBA_DWD_ICON_BASE_URL", "").strip()
    )
    dwd_icon_model: str = field(
        default_factory=lambda: os.environ.get("NBA_DWD_ICON_MODEL", "icon-eu")
    )
    env_http_timeout_s: float = field(
        default_factory=lambda: float(os.environ.get("NBA_ENV_HTTP_TIMEOUT_S", "8"))
    )
    use_bundeswehr_cost_rates: bool = field(
        default_factory=lambda: _env_bool("NBA_USE_BUNDESWEHR_COST_RATES", True)
    )
    apply_operational_restrictions: bool = field(
        default_factory=lambda: _env_bool("NBA_OPERATIONAL_RESTRICTIONS", True)
    )
    weather_map_enabled: bool = field(
        default_factory=lambda: _env_bool("NBA_WEATHER_MAP_ENABLED", True)
    )
    weather_map_radius_km: float = field(
        default_factory=lambda: float(os.environ.get("NBA_WEATHER_MAP_RADIUS_KM", "85"))
    )
    weather_map_fixture_fallback: bool = field(
        default_factory=lambda: _env_bool("NBA_WEATHER_MAP_FIXTURE_FALLBACK", True)
    )

    def __post_init__(self) -> None:
        raw = os.environ.get("NBA_LAGEBILD_ARTIFACTS_DIR")
        if raw:
            self.lagebild_artifacts_dir = Path(raw)