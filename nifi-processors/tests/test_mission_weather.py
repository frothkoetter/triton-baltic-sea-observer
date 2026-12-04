from __future__ import annotations

import json
import sys
import unittest
from pathlib import Path

_UPLOAD = Path(__file__).resolve().parent.parent / "upload"
if _UPLOAD.as_posix() not in sys.path:
    sys.path.insert(0, _UPLOAD.as_posix())

from mission_parallel import activate_mission_from_order, load_runtime_store, orders_to_flowfile_attributes, register_order_in_store  # noqa: E402
from mission_weather import (  # noqa: E402
    effective_intercept_speed_kn,
    weather_activation_blocked,
)


class TestMissionWeather(unittest.TestCase):
    def test_speed_degrades_with_seastate(self):
        self.assertLess(
            effective_intercept_speed_kn(20.0, {"seastate": 4, "significant_wave_height_m": 2.0}),
            20.0,
        )
        self.assertAlmostEqual(
            effective_intercept_speed_kn(20.0, {"seastate": 1}),
            20.0,
        )

    def test_nifi_activate_fails_coa_d_high_seastate(self):
        fixture = Path(__file__).resolve().parents[2] / "cai-workbench/next-best-action/data/env_fixtures/greifswald_adlergrund.json"
        env_block = {
            "environment": {
                "seastate": 4,
                "significant_wave_height_m": 2.1,
                "wind_speed_10m_ms": 12.0,
            },
            "sensor_gates": {"passive_buoy_ok": True, "messages": []},
            "captured_at": "2026-01-01T00:00:00Z",
        }
        order = {
            "mission_id": "msn-wx-1",
            "flow_uuid": "f1",
            "status": "QUEUED",
            "target_latitude": 54.55,
            "target_longitude": 14.10,
            "target_mode": "STATIC_POINT",
            "approved_coa_id": "D",
            "parameters_json": {
                "surface": {"dispatch_units": 0},
                "buoys": {"count": 8},
                "environment": env_block,
            },
        }
        blocked, reasons = weather_activation_blocked(
            order["parameters_json"], coa_id="D", buoy_count=8
        )
        self.assertTrue(blocked)

        store = load_runtime_store(path="/tmp/test_mission_weather_runtime.json")
        store.missions.clear()
        verdict = activate_mission_from_order(store, order)
        self.assertFalse(verdict.ok)
        self.assertEqual(store.missions["msn-wx-1"].status, "FAILED")
        _ = fixture  # anchor fixture path for reviewers

    def test_flowfile_attrs_include_seastate(self):
        store = load_runtime_store()
        order = {
            "mission_id": "msn-attr",
            "flow_uuid": "f2",
            "status": "QUEUED",
            "target_latitude": 54.0,
            "target_longitude": 12.0,
            "approved_coa_id": "A",
            "parameters_json": {
                "environment": {
                    "environment": {"seastate": 3, "significant_wave_height_m": 0.8},
                    "sensor_gates": {},
                },
                "surface": {"dispatch_units": 1},
                "buoys": {"count": 2},
            },
        }
        rec = register_order_in_store(store, order)
        rec.status = "ACTIVE"
        attrs = orders_to_flowfile_attributes(rec)
        self.assertEqual(attrs["mission.seastate"], "3")
        self.assertEqual(attrs["mission.wave_height_m"], "0.8")


if __name__ == "__main__":
    unittest.main()