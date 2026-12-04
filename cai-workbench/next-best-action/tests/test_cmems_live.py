"""Live Copernicus Marine integration (skipped unless credentials + toolbox are present)."""

from __future__ import annotations

import unittest

from src.cmems_baltic import normalize_cmems_bundle
from src.cmems_live_probe import (
    ADLERGRUND_LAT,
    ADLERGRUND_LON,
    copernicusmarine_available,
    fetch_baltic_point_bundle,
    live_credentials_configured,
    validate_copernicus_credentials,
)

_SKIP_REASON = (
    "Set COPERNICUSMARINE_SERVICE_USERNAME and COPERNICUSMARINE_SERVICE_PASSWORD "
    "and pip install copernicusmarine (see requirements-cmems-live.txt)"
)
_CAN_RUN_LIVE = live_credentials_configured() and copernicusmarine_available()


@unittest.skipUnless(_CAN_RUN_LIVE, _SKIP_REASON)
class TestCmemsLiveCopernicus(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        if not validate_copernicus_credentials():
            raise unittest.SkipTest("Copernicus credentials invalid")

    def test_fetch_adlergrund_bundle(self) -> None:
        raw = fetch_baltic_point_bundle(ADLERGRUND_LAT, ADLERGRUND_LON)
        self.assertIn("phy", raw)
        self.assertIn("wav", raw)
        self.assertIn("bgc", raw)
        deptho = float(raw["phy"]["deptho"])
        self.assertGreater(deptho, 5.0)
        self.assertLess(deptho, 40.0)
        self.assertGreater(float(raw["wav"]["VHM0"]), 0.0)
        self.assertLess(float(raw["wav"]["VHM0"]), 6.0)
        profile = raw["phy"].get("profile") or []
        self.assertGreater(len(profile), 2)
        so0 = profile[0]["so"]
        self.assertGreater(so0, 3.0)
        self.assertLess(so0, 20.0)
        self.assertGreater(float(raw["bgc"]["chl"]), 0.0)

    def test_normalize_live_bundle_physics_gates(self) -> None:
        raw = fetch_baltic_point_bundle(ADLERGRUND_LAT, ADLERGRUND_LON)
        env = normalize_cmems_bundle(raw)
        self.assertIn("significant_wave_height_m", env)
        self.assertIn("water_depth_m", env)
        self.assertAlmostEqual(env["water_depth_m"], raw["phy"]["deptho"], places=1)
        self.assertIn("turbidity_high", env)
        self.assertIn("surface_salinity_psu", env)
        # Adlergrund: shallow; halocline often outside column (documented gate behaviour)
        self.assertIn("halocline_in_column", env)


class TestCmemsLiveSkippedWithoutEnv(unittest.TestCase):
    @unittest.skipIf(_CAN_RUN_LIVE, "live env configured")
    def test_skips_when_no_credentials(self) -> None:
        self.assertFalse(live_credentials_configured() and copernicusmarine_available())