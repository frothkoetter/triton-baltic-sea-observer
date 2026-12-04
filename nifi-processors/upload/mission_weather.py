"""Weather degradation for NBA mission execution (NiFi; no workbench imports)."""

from __future__ import annotations

from typing import Any

_CONF_RANK = ("LOW", "MEDIUM", "HIGH")


def physics_bundle_from_parameters(parameters: dict[str, Any] | None) -> dict[str, Any]:
    if not parameters:
        return {}
    block = parameters.get("environment") or {}
    if isinstance(block, str):
        return {}
    if "sensor_gates" in block:
        return block
    return {}


def environment_audit_from_parameters(parameters: dict[str, Any] | None) -> dict[str, Any]:
    bundle = physics_bundle_from_parameters(parameters)
    return dict(bundle.get("environment") or {})


def weather_activation_blocked(
    parameters: dict[str, Any] | None,
    *,
    coa_id: str,
    buoy_count: int,
) -> tuple[bool, list[str]]:
    """True = blocked (do not activate). Mirrors mission_dispatch.weather_gate_for_order."""
    bundle = physics_bundle_from_parameters(parameters)
    if not bundle:
        return False, []
    reasons: list[str] = []
    env = bundle.get("environment") or {}
    gates = bundle.get("sensor_gates") or {}
    seastate = int(env.get("seastate", 0))
    coa = (coa_id or "D").upper()

    if buoy_count > 0 and gates.get("passive_buoy_ok") is False:
        reasons.extend(gates.get("messages") or ["passive buoy deployment blocked by weather"])
    if coa == "D" and seastate >= 4:
        reasons.append("COA D passive track hold weak at seastate >= 4")
    return bool(reasons), reasons


def effective_intercept_speed_kn(nominal_kn: float, env_audit: dict[str, Any]) -> float:
    ss = int(env_audit.get("seastate", 0))
    wind = float(env_audit.get("wind_speed_10m_ms", 0) or 0)
    swh = float(env_audit.get("significant_wave_height_m", 0) or 0)
    factor = 1.0
    if ss >= 6:
        factor *= 0.55
    elif ss >= 5:
        factor *= 0.7
    elif ss >= 4:
        factor *= 0.85
    elif ss >= 3:
        factor *= 0.92
    if wind > 14:
        factor *= 0.9
    if swh > 2.5:
        factor *= 0.88
    return round(max(4.0, nominal_kn * factor), 2)


def degrade_buoy_detection_confidence(confidence: str | None, seastate: int) -> str:
    label = (confidence or "HIGH").upper()
    if label not in _CONF_RANK:
        label = "MEDIUM"
    idx = _CONF_RANK.index(label)
    drop = 0
    if seastate >= 5:
        drop = 2
    elif seastate >= 4:
        drop = 1
    elif seastate >= 3:
        drop = 1 if label == "HIGH" else 0
    new_idx = max(0, idx - drop)
    return _CONF_RANK[new_idx]


def apply_seastate_to_buoy_record(record: dict[str, Any], env_audit: dict[str, Any]) -> None:
    ss = int(env_audit.get("seastate", 0))
    wind = float(env_audit.get("wind_speed_10m_ms", 0) or 0)
    conf = degrade_buoy_detection_confidence(record.get("payload_detectionConfidence"), ss)
    record["payload_detectionConfidence"] = conf
    record["environment_seastate"] = ss
    record["environment_wave_height_m"] = env_audit.get("significant_wave_height_m")
    if ss >= 4:
        notes = record.get("payload_object_notes") or ""
        record["payload_object_notes"] = (
            f"{notes} | Seegang {ss}: erhöhtes Wellen-/Biodetect-Rauschen".strip(" |")
        )
    if wind > 12:
        anomaly = float(record.get("payload_magneticField_anomaly") or 0)
        record["payload_magneticField_anomaly"] = round(anomaly * 1.15, 1)