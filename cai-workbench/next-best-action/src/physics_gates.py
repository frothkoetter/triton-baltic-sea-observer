"""Deterministic physics gate bundle (CMEMS halocline + DWD ICON + satellite)."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from .env_provider import EnvironmentProvenance, acoustic_layer_assessment
from .satellite_tasking import SatelliteTaskingResult, evaluate_satellite_tasking
from .scoring import EnvironmentContext


@dataclass(frozen=True)
class PhysicsGateBundle:
    sensor_gates: dict[str, Any]
    acoustic_profile: dict[str, Any]
    satellite_tasking: SatelliteTaskingResult
    provenance: EnvironmentProvenance | None
    environment: dict[str, Any]

    def to_dict(self) -> dict[str, Any]:
        return {
            "environment": self.environment,
            "sensor_gates": self.sensor_gates,
            "acoustic_halocline": self.acoustic_profile,
            "satellite_tasking": self.satellite_tasking.to_dict(),
            "environment_provenance": (
                self.provenance.to_dict() if self.provenance else None
            ),
        }


def _evaluate_sensor_physics(env: EnvironmentContext) -> tuple[dict[str, Any], list[str]]:
    from .env_gates import SensorGateResult, evaluate_sensor_gates

    gate = evaluate_sensor_gates(env)
    sat = evaluate_satellite_tasking(env)
    d = gate.to_dict()
    msgs = list(d.get("messages", []))

    if not sat.optical_eo_feasible:
        d["optical_eo_ok"] = False
        msgs.extend(sat.optical_blocked_reasons)
    else:
        d["optical_eo_ok"] = gate.optical_eo_ok

    d["xband_sar_ok"] = sat.xband_sar_feasible
    d["optical_sat_tasking_ok"] = sat.optical_eo_feasible

    # Green ALB penetration bound
    pen = env.alb_effective_penetration_m
    if env.turbidity_high and pen < env.water_depth_m:
        d["alb_ok"] = False
        msgs.append(
            f"ALB blocked: effective green penetration ~{pen:.1f} m "
            f"(turbidity; depth {env.water_depth_m:.0f} m)"
        )

    d["messages"] = msgs
    return d, msgs


def evaluate_physics_gates(
    env: EnvironmentContext,
    env_dict: dict[str, Any],
    provenance: EnvironmentProvenance | None,
) -> PhysicsGateBundle:
    acoustic = acoustic_layer_assessment(env_dict)
    sensor, _ = _evaluate_sensor_physics(env)
    satellite = evaluate_satellite_tasking(env)
    environment_audit = {
        "cloud_cover_pct": env.cloud_cover_pct,
        "night": env.night,
        "seastate": env.seastate,
        "turbidity_high": env.turbidity_high,
        "water_depth_m": env.water_depth_m,
        "halocline_depth_m": env.halocline_depth_m,
        "surface_salinity_psu": env.surface_salinity_psu,
        "significant_wave_height_m": env.significant_wave_height_m,
        "visibility_m": env.visibility_m,
        "alb_effective_penetration_m": env.alb_effective_penetration_m,
    }
    return PhysicsGateBundle(
        sensor_gates=sensor,
        acoustic_profile=acoustic,
        satellite_tasking=satellite,
        provenance=provenance,
        environment=environment_audit,
    )


def apply_satellite_gates_to_coa_reasons(
    coa_id: str,
    requires_optical_eo: bool,
    requires_sar: bool,
    satellite: SatelliteTaskingResult,
) -> list[str]:
    reasons: list[str] = []
    if requires_optical_eo and not satellite.optical_eo_feasible:
        reasons.append("Satellite/optical EO tasking blocked by physics gate")
    if requires_sar is False and coa_id == "B" and not satellite.optical_eo_feasible:
        reasons.append("COA B EO stack blocked — no optical sat pass")
    return reasons