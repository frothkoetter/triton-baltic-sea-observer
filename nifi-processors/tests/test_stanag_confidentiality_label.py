"""STANAG 4774 demo label builder + SPIF demo policy."""

import json
import unittest
from pathlib import Path

from stanag_confidentiality_label import (
    SpifPolicy,
    build_confidentiality_label_json,
    classification_for_feed,
    infer_feed_from_nifi_context,
    label_to_compact_json,
    sha256_data_binding,
)


class TestStanagConfidentialityLabel(unittest.TestCase):
    def test_spif_loads_demo_policy(self):
        pol = SpifPolicy.load_demo()
        self.assertEqual(pol.policy_identifier, "urn:nato:policy:triton-baltic-demo")
        self.assertIn("NATO SECRET", pol.classifications.values())
        self.assertGreaterEqual(len(pol.releasable_to), 3)

    def test_classification_per_feed(self):
        self.assertEqual(classification_for_feed("ais_civilian"), "NATO UNCLASSIFIED")
        self.assertEqual(classification_for_feed("das_cable_alarm"), "NATO SECRET")

    def test_build_label_embedded_hash(self):
        body = b'{"mmsi":211123456}'
        label = build_confidentiality_label_json(feed="stanag_operational", payload=body)
        self.assertEqual(label["classification"], "NATO RESTRICTED")
        self.assertEqual(label["binding"]["mode"], "embedded")
        self.assertEqual(label["binding"]["dataHash"], sha256_data_binding(body))
        compact = label_to_compact_json(label)
        parsed = json.loads(compact)
        self.assertEqual(parsed["classification"], "NATO RESTRICTED")

    def test_infer_feed_heuristics(self):
        self.assertEqual(infer_feed_from_nifi_context(alarm_level="ALARM"), "das_cable_alarm")
        self.assertEqual(
            infer_feed_from_nifi_context(route="marine_surveillance"), "ais_naval"
        )
        self.assertEqual(
            infer_feed_from_nifi_context(route="lidar", lidar_unclassified=True),
            "lidar_training",
        )

    def test_demo_spif_file_exists(self):
        repo = Path(__file__).resolve().parents[2]
        spif = repo / "governance" / "spif" / "triton_baltic_demo.spif.xml"
        self.assertTrue(spif.is_file(), msg=str(spif))


if __name__ == "__main__":
    unittest.main()