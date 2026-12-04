"""CMEMS triple-product normalization and layer derivation."""

from __future__ import annotations

import unittest

from src.cmems_baltic import (
    derive_halocline_depth_m,
    normalize_cmems_bundle,
    turbidity_flag,
)


class TestCmemsBaltic(unittest.TestCase):
    def test_normalize_wav_bgc_phy(self):
        raw = {
            "phy": {"deptho": 12.0, "profile": [{"depth_m": 0.5, "so": 7.5, "thetao": 11}, {"depth_m": 11, "so": 7.6, "thetao": 10}]},
            "wav": {"VHM0": 2.3, "VTPK": 7.0},
            "bgc": {"chl": 2.1, "kd": 0.4},
        }
        out = normalize_cmems_bundle(raw)
        self.assertAlmostEqual(out["significant_wave_height_m"], 2.3)
        self.assertAlmostEqual(out["water_depth_m"], 12.0)
        self.assertTrue(out["turbidity_high"])
        self.assertTrue(out["shallow_homogeneous_column"])

    def test_halocline_from_gradient(self):
        profile = [
            {"depth_m": 0.5, "so": 7.0},
            {"depth_m": 30, "so": 7.2},
            {"depth_m": 65, "so": 11.0},
            {"depth_m": 80, "so": 11.2},
        ]
        z = derive_halocline_depth_m(profile)
        self.assertIsNotNone(z)
        assert z is not None
        self.assertGreater(z, 45)
        self.assertLess(z, 75)

    def test_kd_triggers_turbidity(self):
        self.assertTrue(turbidity_flag(chlorophyll_mg_m3=0.5, kd_490=0.5, salinity_delta=0.5))


if __name__ == "__main__":
    unittest.main()