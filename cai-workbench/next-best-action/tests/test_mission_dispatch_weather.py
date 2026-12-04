from __future__ import annotations

import os
import unittest

from src.config import Settings
from src.mission_dispatch import (
    build_mission_order,
    validate_order_against_active,
    weather_gate_for_order,
)


class TestMissionDispatchWeather(unittest.TestCase):
    def setUp(self):
        self._prev = os.environ.get("NBA_ENV_PROVIDER")
        os.environ["NBA_ENV_PROVIDER"] = "fixture"

    def tearDown(self):
        if self._prev is None:
            os.environ.pop("NBA_ENV_PROVIDER", None)
        else:
            os.environ["NBA_ENV_PROVIDER"] = self._prev

    def test_greifswald_fixture_blocks_coa_d_at_seastate_four(self):
        incident = {
            "flow_uuid": "wx-flow",
            "latitude": 54.55,
            "longitude": 14.10,
            "approved_coa_id": "D",
            "alert_payload": "{}",
        }
        order = build_mission_order(incident, playbook=None)
        env = order.parameters_json.get("environment") or {}
        self.assertIn("sensor_gates", env)
        self.assertGreaterEqual(int(env.get("environment", {}).get("seastate", 0)), 4)

        ok, reasons = weather_gate_for_order(order)
        self.assertFalse(ok)
        self.assertTrue(any("seastate" in r.lower() for r in reasons))

        ok2, reasons2 = validate_order_against_active(order, [])
        self.assertFalse(ok2)

    def test_combined_coa_a_passes_weather_gate_with_same_fixture(self):
        incident = {
            "flow_uuid": "wx-a",
            "latitude": 54.55,
            "longitude": 14.10,
            "approved_coa_id": "A",
            "alert_payload": '{"target_mmsi":"211234567"}',
        }
        order = build_mission_order(incident)
        ok, _ = weather_gate_for_order(order)
        self.assertTrue(ok)

    def test_attach_uses_settings_env_provider(self):
        settings = Settings()
        settings.env_provider = "fixture"
        incident = {
            "latitude": 54.55,
            "longitude": 14.10,
            "approved_coa_id": "B",
        }
        order = build_mission_order(incident)
        prov = (order.parameters_json.get("environment") or {}).get("environment_provenance") or {}
        self.assertTrue(prov.get("fallback_used") or prov.get("provider_mode") == "fixture")


if __name__ == "__main__":
    unittest.main()