import sys
from pathlib import Path

_EXTENSIONS_DIR = Path(__file__).resolve().parent
if _EXTENSIONS_DIR.as_posix() not in sys.path:
    sys.path.insert(0, _EXTENSIONS_DIR.as_posix())

from nifiapi.flowfiletransform import FlowFileTransform, FlowFileTransformResult
from nifiapi.properties import PropertyDescriptor, StandardValidators
import io
import os
import json
import random
from datetime import datetime, timezone
from typing import List, Dict, Any, Union

from german_navy_mission_engine import (
    GermanNavyMissionConfig,
    SIMULATION_ROUTE_NAME,
    configure_german_navy_missions,
    load_german_navy_state,
    save_german_navy_state,
    update_german_navy_movements,
)
from marine_fleet_registry import MARINESHIP_STATE_FILE, MARINE_POSITION_DECIMALS, NAME_BY_MMSI

STATE_FILE = MARINESHIP_STATE_FILE
VERSION_STATE_FILE = "/tmp/marineship_version_state.json"
DEFAULT_NUM_SHIPS = 5

OPERATIONAL_STATUS_OPTIONS = ["Fully Operational", "Limited Operational", "Non-Operational"]
SYSTEM_STATUS_OPTIONS = ["All Systems Green", "Minor Sensor Issues", "Major Engine Failure", "Weapon System Offline"]


def generate_ais_message(ship: Dict[str, Any]) -> Dict[str, Union[str, float, int]]:
    dest = ship.get("Destination") or {}
    dest_name = dest.get("name") if isinstance(dest, dict) else str(dest)
    origin = ship.get("OriginPort") or ship.get("HomeBaseName") or dest_name
    if isinstance(origin, dict):
        origin = origin.get("name", dest_name)
    return {
        "MMSI": ship["MMSI"],
        "message_from": ship.get("Name") or NAME_BY_MMSI.get(ship["MMSI"], ship["MMSI"]),
        "Event_Timestamp": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3],
        "Latitude": round(float(ship["Latitude"]), MARINE_POSITION_DECIMALS),
        "Longitude": round(float(ship["Longitude"]), MARINE_POSITION_DECIMALS),
        "Speed": round(float(ship.get("Speed") or 0), 1),
        "Course": round(float(ship.get("Course") or 0), 1),
        "Status": ship.get("Status", "Unknown"),
        "Destination": dest_name,
        "OriginPort": origin,
        "HomeBase": ship.get("HomeBaseName", origin),
        "Phase": ship.get("Phase", ""),
        "Depth": round(float(ship.get("Depth") or 0), 1),
        "Operational_Status": ship.get("Operational_Status", "Fully Operational"),
        "System_Status": ship.get("System_Status", "All Systems Green"),
    }


def _parse_fraction_prop(raw: str | None, default: float) -> float:
    if raw is None or str(raw).strip() == "":
        return default
    return float(raw)


class MarineShipSimulator(FlowFileTransform):
    """German Navy units: home-base missions, Baltic patrol, return, configurable port stay."""

    class Java:
        implements = ["org.apache.nifi.python.processor.FlowFileTransform"]

    class ProcessorDetails:
        version = "1.8.0"
        description = (
            "German Navy (german_navy_fleet): depart naval bases (Kiel, Wilhelmshaven, "
            "Eckernförde, Warnemünde), patrol Baltic / German coast, return and moor. "
            "Tune mission fraction, port stay, and home-port sortie rate for Lagebild tracks."
        )
        dependencies = ["numpy", "pyproj>=3.6.0"]

    NUM_SHIPS = PropertyDescriptor(
        name="Number of Ships",
        description="Anzahl der zu simulierenden Schiffe (z. B. 50 = volle german_navy_fleet).",
        validators=[StandardValidators.POSITIVE_INTEGER_VALIDATOR],
        default_value=str(DEFAULT_NUM_SHIPS),
        required=True,
    )

    MISSION_ELIGIBLE_FRACTION = PropertyDescriptor(
        name="Mission Eligible Fraction",
        description=(
            "Anteil der Einheiten, die nach Init oder Hafenauslauf sofort eine Mission starten (0.05–1.0). "
            "Showcase/Lagebild: 0.65–0.80; realistisch ruhiger: 0.33."
        ),
        validators=[StandardValidators.NUMBER_VALIDATOR],
        default_value="0.65",
        required=True,
    )

    PORT_STAY_DAYS = PropertyDescriptor(
        name="Port Stay Days",
        description="Simulierte Liegedauer im Heimathafen nach Rückkehr (Tage). Showcase: 2; Default alt: 7.",
        validators=[StandardValidators.NUMBER_VALIDATOR],
        default_value="2",
        required=True,
    )

    HOME_PORT_DEPARTURE_PROBABILITY = PropertyDescriptor(
        name="Home Port Departure Probability",
        description=(
            "Pro NiFi-Tick (≈1 h sim) Chance, dass eine idle Einheit in home_port sortiert. "
            "Verhindert dauerhaft festliegende ~67% der Flotte. Showcase: 0.08–0.12."
        ),
        validators=[StandardValidators.NUMBER_VALIDATOR],
        default_value="0.10",
        required=True,
    )

    ANCHOR_PROBABILITY = PropertyDescriptor(
        name="Anchor Probability",
        description="Chance pro Wegpunkt, kurz zu ankern während mission_patrol (0–1).",
        validators=[StandardValidators.NUMBER_VALIDATOR],
        default_value="0.12",
        required=True,
    )

    def __init__(self, **kwargs):
        kwargs.pop("jvm", None)
        super().__init__(**kwargs)
        self.descriptors = [
            self.NUM_SHIPS,
            self.MISSION_ELIGIBLE_FRACTION,
            self.PORT_STAY_DAYS,
            self.HOME_PORT_DEPARTURE_PROBABILITY,
            self.ANCHOR_PROBABILITY,
        ]
        self._version_state = self._load_version_state()

    def getPropertyDescriptors(self):
        return self.descriptors

    def _load_version_state(self) -> Dict[str, Any]:
        if os.path.exists(VERSION_STATE_FILE):
            with open(VERSION_STATE_FILE, "r", encoding="utf-8") as f:
                try:
                    data = json.load(f)
                    return data if isinstance(data, dict) else {}
                except json.JSONDecodeError:
                    return {}
        return {}

    def _save_version_state(self, data: Dict[str, Any]) -> None:
        with open(VERSION_STATE_FILE, "w", encoding="utf-8") as f:
            json.dump(data, f)

    def _mission_config_from_context(self, context) -> GermanNavyMissionConfig:
        return GermanNavyMissionConfig(
            mission_eligible_fraction=_parse_fraction_prop(
                context.getProperty(self.MISSION_ELIGIBLE_FRACTION.name).getValue(), 0.65
            ),
            port_stay_days=_parse_fraction_prop(
                context.getProperty(self.PORT_STAY_DAYS.name).getValue(), 2.0
            ),
            home_port_departure_probability=_parse_fraction_prop(
                context.getProperty(self.HOME_PORT_DEPARTURE_PROBABILITY.name).getValue(), 0.10
            ),
            anchor_probability=_parse_fraction_prop(
                context.getProperty(self.ANCHOR_PROBABILITY.name).getValue(), 0.12
            ),
        ).clamp()

    def transform(self, context, flowFile) -> FlowFileTransformResult:
        try:
            num_ships_val = context.getProperty(self.NUM_SHIPS.name).getValue()
            num_ships = int(num_ships_val) if num_ships_val else DEFAULT_NUM_SHIPS
            mission_cfg = self._mission_config_from_context(context)
            configure_german_navy_missions(mission_cfg)

            mission_fp = mission_cfg.fingerprint()
            prev_num = self._version_state.get("num_ships")
            prev_fp = self._version_state.get("mission_fingerprint")
            if (
                prev_num is None
                or prev_num != num_ships
                or prev_fp != mission_fp
            ):
                self.logger.info(
                    f"Marine re-init: ships {prev_num} -> {num_ships}, mission {prev_fp} -> {mission_fp}"
                )
                if os.path.exists(STATE_FILE):
                    os.remove(STATE_FILE)
                self._version_state = {"num_ships": num_ships, "mission_fingerprint": mission_fp}
                self._save_version_state(self._version_state)

            ships = load_german_navy_state(
                num_ships,
                operational_status_options=OPERATIONAL_STATUS_OPTIONS,
                system_status_options=SYSTEM_STATUS_OPTIONS,
            )
            ships = update_german_navy_movements(ships, rng=random.Random())
            save_german_navy_state(ships)

            output_content = io.StringIO()
            for ship in ships:
                output_content.write(json.dumps(generate_ais_message(ship)) + "\n")

            return FlowFileTransformResult(
                contents=output_content.getvalue().encode("utf-8"),
                attributes={
                    "format": "ndjson",
                    "ship.simulation": "true",
                    "ship.simulation.route": SIMULATION_ROUTE_NAME,
                    "ship.simulation.mission_fraction": str(mission_cfg.mission_eligible_fraction),
                },
                relationship="success",
            )
        except Exception as e:
            self.logger.error(f"Error during marine ship simulation: {e}")
            return FlowFileTransformResult(
                contents=f"Error processing ship simulation: {e}".encode("utf-8"),
                attributes={"error": str(e), "ship.simulation.error": "true"},
                relationship="failure",
            )