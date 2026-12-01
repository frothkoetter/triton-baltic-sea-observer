"""Live Copernicus CMEMS in NBA env + optional full phase-1 pipeline (credentials required)."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from src.cmems_live_probe import (
    ADLERGRUND_LAT,
    ADLERGRUND_LON,
    copernicusmarine_available,
    live_credentials_configured,
)
from src.config import Settings
from src.env_provider import resolve_environment
from src.pipeline import run_phase1

_SKIP = (
    "Set COPERNICUSMARINE_SERVICE_USERNAME/PASSWORD and pip install -r requirements-cmems-live.txt"
)
_CAN = live_credentials_configured() and copernicusmarine_available()


@unittest.skipUnless(_CAN, _SKIP)
class TestNbaLiveCmems(unittest.TestCase):
    def test_resolve_environment_cmems_direct_no_fixture(self) -> None:
        settings = Settings()
        settings.env_provider = "cmems-direct"
        settings.env_fixture_fallback = False
        settings.cmems_direct = True
        payload = {}
        merged, prov = resolve_environment(
            payload, ADLERGRUND_LAT, ADLERGRUND_LON, None, settings
        )
        self.assertFalse(prov.fallback_used)
        self.assertIn("direct", " ".join(prov.notes).lower())
        self.assertIn("significant_wave_height_m", merged)
        self.assertIn("water_depth_m", merged)
        self.assertIn("chlorophyll_mg_m3", merged)
        self.assertGreater(float(merged["water_depth_m"]), 5.0)
        self.assertGreater(float(merged["significant_wave_height_m"]), 0.0)
        self.assertIsNotNone(merged.get("seastate"))

    def test_phase1_pipeline_live_ocean_physics_gates(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            settings = Settings()
            settings.env_provider = "cmems-direct"
            settings.env_fixture_fallback = False
            settings.cmems_direct = True
            settings.weather_map_fixture_fallback = False
            settings.weather_map_enabled = False
            settings.offline_snapshots = True
            settings.demo_mode = True
            settings.phase = 1
            settings.artifacts_dir = Path(tmp) / "artifacts"
            result = run_phase1(settings)
            self.assertIsNotNone(result.physics_gates)
            prov = result.physics_gates.get("environment_provenance") or {}
            notes = " ".join(prov.get("notes") or [])
            self.assertIn("direct", notes.lower())
            self.assertFalse(prov.get("fallback_used", True))
            env_audit = result.physics_gates.get("environment") or {}
            self.assertGreater(float(env_audit.get("significant_wave_height_m", 0)), 0.0)
            self.assertIsNotNone(result.simulations)
            self.assertEqual(len(result.simulations), 4)
            audit = result.artifact_dir / "audit.json"
            self.assertTrue(audit.is_file())