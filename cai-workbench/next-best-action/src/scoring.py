"""Deterministic COA gates and weighted scoring (no LLM)."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from .coa_catalog import COA_CATALOG, CoaTemplate


@dataclass
class EnvironmentContext:
    cloud_cover_pct: float = 0.0
    night: bool = False
    seastate: int = 0
    turbidity_high: bool = False
    water_depth_m: float = 20.0
    halocline_depth_m: float = 70.0
    surface_salinity_psu: float = 7.0
    deep_salinity_psu: float = 10.5
    significant_wave_height_m: float = 0.0
    visibility_m: float = 10000.0
    alb_effective_penetration_m: float = 15.0
    wind_speed_10m_ms: float = 0.0
    sea_ice_concentration: float = 0.0
    theater_cloud_mean_pct: float | None = None
    theater_wind_10m_p90_ms: float | None = None

    @classmethod
    def from_alert_payload(cls, payload: dict[str, Any]) -> EnvironmentContext:
        return cls(
            cloud_cover_pct=float(payload.get("cloud_cover_pct", 0)),
            night=bool(payload.get("night", False)),
            seastate=int(payload.get("seastate", 0)),
            turbidity_high=bool(payload.get("turbidity_high", False)),
            water_depth_m=float(payload.get("water_depth_m", 20)),
            halocline_depth_m=float(payload.get("halocline_depth_m", 70)),
            surface_salinity_psu=float(payload.get("surface_salinity_psu", 7.0)),
            deep_salinity_psu=float(payload.get("deep_salinity_psu", 10.5)),
            significant_wave_height_m=float(
                payload.get("significant_wave_height_m", 0)
            ),
            visibility_m=float(payload.get("visibility_m", 10000)),
            alb_effective_penetration_m=float(
                payload.get("alb_effective_penetration_m", 15.0)
            ),
            wind_speed_10m_ms=float(payload.get("wind_speed_10m_ms", 0)),
            sea_ice_concentration=float(payload.get("sea_ice_concentration", 0)),
            theater_cloud_mean_pct=(
                float(payload["theater_cloud_mean_pct"])
                if payload.get("theater_cloud_mean_pct") is not None
                else None
            ),
            theater_wind_10m_p90_ms=(
                float(payload["theater_wind_10m_p90_ms"])
                if payload.get("theater_wind_10m_p90_ms") is not None
                else None
            ),
        )


@dataclass
class CoaScore:
    coa: CoaTemplate
    gates_passed: bool
    gate_fail_reasons: list[str]
    score_latenz: float
    score_entdeckung: float
    score_eskalation: float
    score_kosten: float
    score_total: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "coa_id": self.coa.coa_id,
            "title": self.coa.title,
            "gates_passed": self.gates_passed,
            "gate_fail_reasons": self.gate_fail_reasons,
            "score_latenz": round(self.score_latenz, 4),
            "score_entdeckung": round(self.score_entdeckung, 4),
            "score_eskalation": round(self.score_eskalation, 4),
            "score_kosten": round(self.score_kosten, 4),
            "score_total": round(self.score_total, 4),
        }


def _latenz_score(hours: float) -> float:
    if hours <= 1.0:
        return 1.0
    if hours <= 4.0:
        return 0.85
    if hours <= 8.0:
        return 0.5
    return 0.2


def evaluate_gates(coa: CoaTemplate, env: EnvironmentContext) -> tuple[bool, list[str]]:
    reasons: list[str] = []
    if coa.requires_optical_eo and (env.night or env.cloud_cover_pct > 15):
        reasons.append("EO blocked: night or cloud cover > 15%")
    if getattr(coa, "requires_optical_sat", False) and (
        env.night or env.cloud_cover_pct > 15
    ):
        reasons.append("Optical satellite tasking blocked (DWD ICON cloud/night)")
    if coa.requires_alb_lidar and (
        env.turbidity_high
        or env.water_depth_m > 15
        or env.alb_effective_penetration_m < env.water_depth_m
    ):
        reasons.append(
            "ALB blocked: turbidity, depth > 15m, or penetration "
            f"< {env.water_depth_m:.0f}m"
        )
    if coa.passive_only and env.seastate >= 4:
        reasons.append("Passive track hold weak at seastate >= 4")
    if env.sea_ice_concentration >= 0.15 and (
        coa.passive_only or coa.requires_alb_lidar or coa.requires_heavy_surface
    ):
        reasons.append(
            f"Sea ice concentration {env.sea_ice_concentration:.0%} blocks surface/subsurface COA"
        )
    wind_limit = env.wind_speed_10m_ms
    if env.theater_wind_10m_p90_ms is not None:
        wind_limit = max(wind_limit, env.theater_wind_10m_p90_ms)
    if coa.requires_heavy_surface and wind_limit > 18:
        reasons.append(
            f"Heavy surface sortie limited above 18 m/s wind (map/icon {wind_limit:.1f} m/s)"
        )
    if (
        getattr(coa, "requires_optical_sat", False)
        and env.theater_cloud_mean_pct is not None
        and env.theater_cloud_mean_pct >= 70
        and env.cloud_cover_pct <= 15
    ):
        reasons.append(
            f"Optical sat blocked: theater mean cloud {env.theater_cloud_mean_pct:.0f}%"
        )
    return (len(reasons) == 0, reasons)


def score_coa(
    coa: CoaTemplate,
    env: EnvironmentContext,
    *,
    cost_index_override: float | None = None,
) -> CoaScore:
    passed, reasons = evaluate_gates(coa, env)
    latenz = _latenz_score(coa.first_contact_hours)
    entdeckung = coa.discovery_score
    eskalation = 1.0 - coa.escalation_risk
    idx = cost_index_override if cost_index_override is not None else coa.cost_index
    kosten = 1.0 - idx
    if not passed:
        total = 0.0
    else:
        total = 0.35 * latenz + 0.35 * entdeckung + 0.15 * eskalation + 0.15 * kosten
    return CoaScore(
        coa=coa,
        gates_passed=passed,
        gate_fail_reasons=reasons,
        score_latenz=latenz,
        score_entdeckung=entdeckung,
        score_eskalation=eskalation,
        score_kosten=kosten,
        score_total=total,
    )


def rank_coas(
    env: EnvironmentContext,
    *,
    cost_indices: dict[str, float] | None = None,
) -> list[CoaScore]:
    scored = [
        score_coa(
            c,
            env,
            cost_index_override=(cost_indices or {}).get(c.coa_id),
        )
        for c in COA_CATALOG
    ]
    eligible = [s for s in scored if s.gates_passed]
    eligible.sort(key=lambda s: s.score_total, reverse=True)
    failed = [s for s in scored if not s.gates_passed]
    failed.sort(key=lambda s: s.coa.coa_id)
    return eligible + failed