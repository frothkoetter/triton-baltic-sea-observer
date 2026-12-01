"""Physics gate module: CMEMS fixture + DWD ICON + Greifswald golden path."""

from __future__ import annotations

import unittest
from datetime import datetime, timezone
from pathlib import Path

from src.config import Settings
from src.cost_rates import estimate_coa_cost
from src.env_gates import evaluate_sensor_gates
from src.env_provider import resolve_environment
from src.physics_gates import evaluate_physics_gates
from src.pipeline import run_phase1
from src.scoring import EnvironmentContext, rank_coas


class TestEnvPhysicsGates(unittest.TestCase):
    def test_fixture_merges_halocline_and_seastate(self):
        settings = Settings()
        settings.env_provider = "fixture"
        payload = {"cloud_cover_pct": 10, "seastate": 2}
        when = datetime(2026, 11, 15, 22, 0, tzinfo=timezone.utc)
        merged, prov = resolve_environment(
            payload, 54.55, 14.10, when, settings
        )
        self.assertEqual(prov.provider_mode, "fixture")
        self.assertIn("halocline_depth_m", merged)
        self.assertGreaterEqual(merged["seastate"], 4)
        self.assertTrue(merged.get("night"))

    def test_greifswald_blocks_b_and_c_with_fixture_env(self):
        settings = Settings()
        settings.env_provider = "fixture"
        settings.offline_snapshots = True
        settings.demo_mode = True
        settings.artifacts_dir = Path("/tmp/nba_physics_test")
        settings.phase = 1
        settings.use_bundeswehr_cost_rates = True
        result = run_phase1(settings)
        self.assertEqual(result.best_coa_id, "A")
        self.assertIsNotNone(result.physics_gates)
        self.assertIn("weather_map", result.physics_gates)
        sat = result.physics_gates["satellite_tasking"]
        self.assertFalse(sat["optical_eo_feasible"])
        self.assertTrue(sat["xband_sar_feasible"])

    def test_sensor_gates_adlergrund_turbidity_blocks_alb(self):
        env = EnvironmentContext(
            cloud_cover_pct=82,
            night=True,
            seastate=4,
            turbidity_high=True,
            water_depth_m=18,
            alb_effective_penetration_m=2.8,
            halocline_depth_m=72,
            surface_salinity_psu=7.8,
            deep_salinity_psu=11.2,
        )
        gates = evaluate_sensor_gates(env)
        self.assertFalse(gates.alb_ok)
        self.assertFalse(gates.optical_eo_ok)
        ranked = rank_coas(env)
        failed = {s.coa.coa_id for s in ranked if not s.gates_passed}
        self.assertIn("B", failed)
        self.assertIn("C", failed)

    def test_bundeswehr_cost_ordering(self):
        a = estimate_coa_cost("A")
        d = estimate_coa_cost("D")
        self.assertGreater(a.total_eur, d.total_eur)
        self.assertGreater(a.cost_index, d.cost_index)

    def test_physics_bundle_provenance(self):
        settings = Settings()
        settings.env_provider = "fixture"
        merged, prov = resolve_environment(
            {},
            54.55,
            14.10,
            datetime.now(timezone.utc),
            settings,
        )
        env = EnvironmentContext.from_alert_payload(merged)
        bundle = evaluate_physics_gates(env, merged, prov)
        self.assertIsNotNone(bundle.provenance)
        self.assertTrue(bundle.acoustic_profile.get("an_ssq_955_feasible"))
        self.assertFalse(bundle.satellite_tasking.optical_eo_feasible)


if __name__ == "__main__":
    unittest.main()