"""Satellite collection feasibility gates (optical vs X-band SAR)."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from .scoring import EnvironmentContext


@dataclass(frozen=True)
class SatelliteTaskingResult:
    optical_eo_feasible: bool
    xband_sar_feasible: bool
    optical_blocked_reasons: list[str]
    sar_notes: list[str]

    def to_dict(self) -> dict[str, Any]:
        return {
            "optical_eo_feasible": self.optical_eo_feasible,
            "xband_sar_feasible": self.xband_sar_feasible,
            "optical_blocked_reasons": self.optical_blocked_reasons,
            "sar_notes": self.sar_notes,
        }


def evaluate_satellite_tasking(env: EnvironmentContext) -> SatelliteTaskingResult:
    optical_reasons: list[str] = []
    sar_notes: list[str] = ["X-band SAR all-weather (cloud/rain transparent)."]

    if env.night:
        optical_reasons.append("Night: optical collection not tasked")
    if env.cloud_cover_pct > 15.0:
        optical_reasons.append(
            f"Cloud cover {env.cloud_cover_pct:.0f}% exceeds 15% optical threshold"
        )
    if env.seastate >= 5:
        optical_reasons.append("Seastate >= 5 degrades VNIR geometry correction")

    optical_ok = len(optical_reasons) == 0
    if not optical_ok and env.turbidity_high:
        sar_notes.append("High turbidity — prefer SAR over green ALB/EO stack.")
    if env.seastate >= 4:
        sar_notes.append("Elevated seastate — SAR still primary; match ICEYE wind sea filter.")

    return SatelliteTaskingResult(
        optical_eo_feasible=optical_ok,
        xband_sar_feasible=True,
        optical_blocked_reasons=optical_reasons,
        sar_notes=sar_notes,
    )