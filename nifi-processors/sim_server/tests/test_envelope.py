from __future__ import annotations

import sys
import unittest
from pathlib import Path

_ROOT = Path(__file__).resolve().parents[1]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

from triton_sim.nifi_emit import build_envelope  # noqa: E402


class TestEnvelope(unittest.TestCase):
    def test_lidar_envelope_shape(self) -> None:
        env = build_envelope(
            simulator="lidar",
            attributes={"format": "lidar_s3_pointer", "hadoop.file.url": "s3a://b/k.las"},
            body={"s3_uri": "s3a://b/k.las"},
        )
        self.assertEqual(env["schema"], "triton/nifi-ingest/v1")
        self.assertEqual(env["simulator"], "lidar")
        self.assertTrue(env["body"]["s3_uri"].startswith("s3a://"))