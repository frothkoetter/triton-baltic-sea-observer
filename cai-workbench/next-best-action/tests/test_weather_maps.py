"""Weather map resolution and scoring hooks."""

from __future__ import annotations

import unittest
from datetime import datetime, timezone

from src.config import Settings
from src.scoring import EnvironmentContext, rank_coas
from src.weather_maps import merge_map_into_env, resolve_weather_map
from src.weather_scoring import apply_weather_map_scoring


class TestWeatherMaps(unittest.TestCase):
    def test_fixture_map_samples_incident(self):
        settings = Settings()
        settings.weather_map_enabled = True
        wm = resolve_weather_map(54.55, 14.10, datetime.now(timezone.utc), settings)
        self.assertIsNotNone(wm)
        assert wm is not None
        self.assertGreater(wm.theater.cloud_cover_mean_pct, 70)
        self.assertGreaterEqual(wm.theater.cell_count, 1)
        self.assertIn("theater", " ".join(wm.notes).lower())
        self.assertGreaterEqual(len(wm.cells), 1000)

    def test_theater_fallback_covers_baltic_bbox(self):
        settings = Settings()
        settings.weather_map_enabled = True
        wm = resolve_weather_map(57.0, 18.0, datetime.now(timezone.utc), settings)
        assert wm is not None
        bb = wm.bbox
        self.assertLessEqual(bb.get("south", 99), 54.0)
        self.assertGreaterEqual(bb.get("east", 0), 25.0)

    def test_merge_updates_cloud_cover(self):
        settings = Settings()
        settings.weather_map_enabled = True
        wm = resolve_weather_map(54.55, 14.05, datetime.now(timezone.utc), settings)
        assert wm is not None
        merged = merge_map_into_env({"cloud_cover_pct": 10}, wm.incident_sample)
        self.assertGreater(merged["cloud_cover_pct"], 60)

    def test_scoring_boosts_sar_under_cloudy_theater(self):
        settings = Settings()
        settings.weather_map_enabled = True
        wm = resolve_weather_map(54.55, 14.10, datetime.now(timezone.utc), settings)
        assert wm is not None
        env = EnvironmentContext(
            cloud_cover_pct=88,
            night=True,
            seastate=4,
            turbidity_high=True,
            water_depth_m=18,
            theater_cloud_mean_pct=wm.theater.cloud_cover_mean_pct,
        )
        before = rank_coas(env)[0]
        ranked, audit = apply_weather_map_scoring(rank_coas(env), env, wm)
        after = ranked[0]
        self.assertTrue(audit["applied"])
        self.assertEqual(after.coa.coa_id, "A")
        if before.gates_passed and after.gates_passed:
            self.assertGreaterEqual(after.score_entdeckung, before.score_entdeckung)


if __name__ == "__main__":
    unittest.main()