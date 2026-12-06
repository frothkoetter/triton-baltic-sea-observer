"""LiDAR DCS ingest attributes — classification gate + nearest-country releasable_to."""

import unittest

from lidar_dcs_attributes import (
    LIDAR_MLS_CLASSIFICATIONS,
    format_row_releasable_to,
    lidar_dcs_nifi_attributes,
    nearest_stanag_country,
    releasable_to_for_scene,
)


class TestLidarDcsAttributes(unittest.TestCase):
    def test_civilian_classification_no_dcs_attrs(self):
        self.assertEqual(lidar_dcs_nifi_attributes(5, 54.5, 12.0), {})
        self.assertEqual(lidar_dcs_nifi_attributes(1, 54.5, 12.0), {})

    def test_military_gets_geheim_and_rel(self):
        attrs = lidar_dcs_nifi_attributes(6, 54.09, 12.14)
        self.assertEqual(attrs["dcs.row_classification_level"], "3")
        self.assertEqual(attrs["dcs.row_releasable_to"], "NATO,DEU")
        self.assertEqual(attrs["dcs.row_near_country"], "DEU")
        self.assertEqual(attrs["dcs.mls_applies"], "true")
        self.assertIn("dcs.nearest_land_km", attrs)

    def test_unclassified_class_zero_protected(self):
        self.assertIn(0, LIDAR_MLS_CLASSIFICATIONS)
        self.assertTrue(lidar_dcs_nifi_attributes(0, 59.33, 18.07))

    def test_rostock_near_deu(self):
        near, rel = releasable_to_for_scene(54.09, 12.14)
        self.assertEqual(near, "DEU")
        self.assertEqual(rel, "NATO,DEU")

    def test_releasable_to_format_nato_and_one_nation(self):
        self.assertEqual(format_row_releasable_to("swe"), "NATO,SWE")
        self.assertEqual(format_row_releasable_to("POL"), "NATO,POL")

    def test_stockholm_area_near_swe(self):
        self.assertEqual(nearest_stanag_country(59.33, 18.07), "SWE")


if __name__ == "__main__":
    unittest.main()