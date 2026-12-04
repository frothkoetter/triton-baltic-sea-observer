"""Physical environment gates for sensors (CMEMS halocline + DWD ICON thresholds)."""

from __future__ import annotations

from dataclasses import dataclass

from .scoring import EnvironmentContext


@dataclass(frozen=True)
class SensorGateResult:
    passive_buoy_ok: bool
    alb_ok: bool
    optical_eo_ok: bool
    acoustic_halocline_ok: bool
    messages: list[str]

    def to_dict(self) -> dict:
        return {
            "passive_buoy_ok": self.passive_buoy_ok,
            "alb_ok": self.alb_ok,
            "optical_eo_ok": self.optical_eo_ok,
            "acoustic_halocline_ok": self.acoustic_halocline_ok,
            "messages": self.messages,
        }


def evaluate_sensor_gates(env: EnvironmentContext) -> SensorGateResult:
    msgs: list[str] = []
    ice = float(getattr(env, "sea_ice_concentration", 0) or 0)
    buoy_ok = env.seastate <= 5 and ice < 0.15
    if not buoy_ok:
        msgs.append("AN/SSQ-955 limited above seastate 5")
    alb_ok = not env.turbidity_high and env.water_depth_m <= 15.0
    if not alb_ok:
        msgs.append("ALB blocked (turbidity or depth > 15m)")
    eo_ok = not env.night and env.cloud_cover_pct <= 15.0
    if not eo_ok:
        msgs.append("Optical EO blocked (night or clouds > 15%)")
    # Shallow water: column may not reach halocline — passive HIDAR still viable surface layer
    acoustic_ok = buoy_ok and (
        env.water_depth_m < env.halocline_depth_m - 5
        or abs(env.deep_salinity_psu - env.surface_salinity_psu) >= 1.5
    )
    if buoy_ok and not acoustic_ok:
        msgs.append(
            "AN/SSQ-955: weak salinity contrast at halocline depth "
            f"({env.halocline_depth_m:.0f} m)"
        )
    if env.turbidity_high and env.alb_effective_penetration_m < 4.0 and alb_ok:
        alb_ok = False
        msgs.append("ALB blocked: green penetration < 4 m under turbidity")
    return SensorGateResult(
        passive_buoy_ok=buoy_ok,
        alb_ok=alb_ok,
        optical_eo_ok=eo_ok,
        acoustic_halocline_ok=acoustic_ok,
        messages=msgs,
    )