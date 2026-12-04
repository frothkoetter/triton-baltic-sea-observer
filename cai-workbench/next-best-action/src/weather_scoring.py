"""Score adjustments from DWD ICON weather map theater aggregates."""

from __future__ import annotations

from typing import Any

from .scoring import CoaScore, EnvironmentContext
from .weather_maps import WeatherMapSnapshot, WeatherMapTheaterSummary


def _recompute_total(
    latenz: float,
    entdeckung: float,
    eskalation: float,
    kosten: float,
    passed: bool,
) -> float:
    if not passed:
        return 0.0
    return 0.35 * latenz + 0.35 * entdeckung + 0.15 * eskalation + 0.15 * kosten


def apply_weather_map_scoring(
    ranked: list[CoaScore],
    env: EnvironmentContext,
    weather_map: WeatherMapSnapshot | None,
) -> tuple[list[CoaScore], dict[str, Any]]:
    """Nudge discovery/latency using current map context (deterministic)."""
    audit: dict[str, Any] = {"applied": False, "adjustments": []}
    if weather_map is None:
        return ranked, audit

    th = weather_map.theater
    audit["applied"] = True
    audit["theater_summary"] = th.to_dict()

    updated: list[CoaScore] = []
    for score in ranked:
        latenz = score.score_latenz
        entdeckung = score.score_entdeckung
        eskalation = score.score_eskalation
        kosten = score.score_kosten
        reasons = list(score.gate_fail_reasons)
        notes: list[str] = []

        cid = score.coa.coa_id
        if score.gates_passed:
            if cid == "A" and th.cloud_cover_mean_pct >= 60:
                boost = min(0.08, (th.cloud_cover_mean_pct - 60) / 400)
                entdeckung = min(1.0, entdeckung + boost)
                notes.append(f"SAR priority +{boost:.3f} (theater cloud {th.cloud_cover_mean_pct:.0f}%)")
            if cid == "D" and th.wind_speed_80m_p90_ms >= 12:
                penalty = min(0.06, (th.wind_speed_80m_p90_ms - 12) / 50)
                entdeckung = max(0.0, entdeckung - penalty)
                notes.append(f"UAV penalty -{penalty:.3f} (ICON 80m p90 {th.wind_speed_80m_p90_ms:.1f} m/s)")
            if cid in ("B", "C") and th.optical_blocked_fraction >= 0.85:
                notes.append("Theater mostly optical-blocked on map (already gated if failed)")
            if score.coa.requires_heavy_surface and th.wind_speed_10m_p90_ms > 15:
                latenz = max(0.2, latenz - 0.05)
                notes.append(f"Heavy surface latency -0.05 (wind p90 {th.wind_speed_10m_p90_ms:.1f} m/s)")

        if th.visibility_min_m < 4000 and env.turbidity_high and cid == "C":
            if score.gates_passed:
                entdeckung = max(0.0, entdeckung - 0.04)
                notes.append("ALB discovery -0.04 (map visibility + turbidity)")

        total = _recompute_total(latenz, entdeckung, eskalation, kosten, score.gates_passed)
        updated.append(
            CoaScore(
                coa=score.coa,
                gates_passed=score.gates_passed,
                gate_fail_reasons=reasons,
                score_latenz=latenz,
                score_entdeckung=entdeckung,
                score_eskalation=eskalation,
                score_kosten=kosten,
                score_total=total,
            )
        )
        if notes:
            audit["adjustments"].append({"coa_id": cid, "notes": notes})

    eligible = [s for s in updated if s.gates_passed]
    eligible.sort(key=lambda s: s.score_total, reverse=True)
    failed = [s for s in updated if not s.gates_passed]
    failed.sort(key=lambda s: s.coa.coa_id)
    return eligible + failed, audit


def env_from_theater_summary(
    summary: WeatherMapTheaterSummary,
    env: EnvironmentContext,
) -> dict[str, Any]:
    """Expose map-derived fields for decision record / UI."""
    return {
        "theater_cloud_mean_pct": summary.cloud_cover_mean_pct,
        "theater_optical_blocked_fraction": summary.optical_blocked_fraction,
        "theater_wind_10m_p90_ms": summary.wind_speed_10m_p90_ms,
        "incident_cloud_pct": env.cloud_cover_pct,
    }