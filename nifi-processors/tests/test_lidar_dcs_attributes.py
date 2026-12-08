"""LiDAR DCS ingest attributes — classification gate + nearest-country releasable_to."""

import unittest

from lidar_dcs_attributes import (
    LIDAR_MLS_CLASSIFICATIONS,
    ROW_CLASSIFICATION_LEVEL_GEHEIM,
    ROW_CLASSIFICATION_LEVEL_UNCLASSIFIED,
    format_row_releasable_to,
    lidar_dcs_nifi_attributes,
    nearest_stanag_country,
    releasable_to_for_scene,
    row_classification_level_for_lidar,
)


class TestLidarDcsAttributes(unittest.TestCase):
    def test_civilian_gets_unclassified_and_rel(self):
        attrs = lidar_dcs_nifi_attributes(5, 54.5, 12.0)
        self.assertEqual(attrs["dcs.row_classification_level"], str(ROW_CLASSIFICATION_LEVEL_UNCLASSIFIED))
        self.assertEqual(attrs["dcs.mls_applies"], "false")
        self.assertIn("dcs.row_releasable_to", attrs)
        self.assertIn("dcs.row_near_country", attrs)
        self.assertIn("dcs.nearest_land_km", attrs)
        ferry = lidar_dcs_nifi_attributes(4, 54.09, 12.14)
        self.assertEqual(ferry["dcs.row_releasable_to"], "NATO,DEU")

    def test_civilian_level_helper(self):
        self.assertEqual(row_classification_level_for_lidar(1), ROW_CLASSIFICATION_LEVEL_UNCLASSIFIED)
        self.assertEqual(row_classification_level_for_lidar(11), ROW_CLASSIFICATION_LEVEL_UNCLASSIFIED)

    def test_military_gets_geheim_and_rel(self):
        attrs = lidar_dcs_nifi_attributes(6, 54.09, 12.14)
        self.assertEqual(attrs["dcs.row_classification_level"], str(ROW_CLASSIFICATION_LEVEL_GEHEIM))
        self.assertEqual(attrs["dcs.row_releasable_to"], "NATO,DEU")
        self.assertEqual(attrs["dcs.row_near_country"], "DEU")
        self.assertEqual(attrs["dcs.mls_applies"], "true")
        self.assertIn("dcs.nearest_land_km", attrs)

    def test_unclassified_class_zero_protected(self):
        self.assertIn(0, LIDAR_MLS_CLASSIFICATIONS)
        attrs = lidar_dcs_nifi_attributes(0, 59.33, 18.07)
        self.assertEqual(attrs["dcs.row_classification_level"], str(ROW_CLASSIFICATION_LEVEL_GEHEIM))
        self.assertEqual(attrs["dcs.mls_applies"], "true")

    def test_rostock_near_deu(self):
        near, rel = releasable_to_for_scene(54.09, 12.14)
        self.assertEqual(near, "DEU")
        self.assertEqual(rel, "NATO,DEU")

    def test_releasable_to_format_nato_and_one_nation(self):
        self.assertEqual(format_row_releasable_to("swe"), "NATO,SWE")
        self.assertEqual(format_row_releasable_to("POL"), "NATO,POL")

    def test_stockholm_area_near_swe(self):
        self.assertEqual(nearest_stanag_country(59.33, 18.07), "SWE")

    def test_kaliningrad_area_skips_rus_for_releasable(self):
        """Scene near Kaliningrad seed must not set row_releasable_to to NATO,RUS."""
        lat, lon = 54.71, 20.45
        near, rel = releasable_to_for_scene(lat, lon)
        self.assertNotEqual(near, "RUS")
        self.assertNotIn("RUS", rel)
        self.assertTrue(rel.startswith("NATO,"))
        attrs = lidar_dcs_nifi_attributes(6, lat, lon)
        self.assertEqual(attrs["dcs.row_near_country"], near)
        self.assertEqual(attrs["dcs.row_releasable_to"], rel)


if __name__ == "__main__":
    unittest.main()