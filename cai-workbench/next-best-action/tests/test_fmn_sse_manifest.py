"""FMN Spiral 6 SSE manifest."""

import json
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

from src.fmn_sse_manifest import (
    build_fmn_sse_manifest,
    exercise_state_id,
    export_fmn_sse_manifest,
)
from src.snapshot_bundle import SnapshotBundle, SnapshotRef


class TestFmnSseManifest(unittest.TestCase):
    def _bundle(self) -> SnapshotBundle:
        now = datetime.now(timezone.utc)
        return SnapshotBundle(
            flow_uuid="49d1d9d5-0000-4000-8000-000000000001",
            captured_at=now,
            snapshots=[
                SnapshotRef("ships", 9001, now),
                SnapshotRef("ais_events_ice", 9002, now),
            ],
        )

    def test_exercise_state_id_stable(self):
        b = self._bundle()
        a = exercise_state_id(b.flow_uuid, b)
        b2 = self._bundle()
        self.assertEqual(a, exercise_state_id(b2.flow_uuid, b2))
        self.assertTrue(a.startswith("exercise-state-"))

    def test_build_manifest_schema(self):
        b = self._bundle()
        outcomes = [{"coa_id": "A", "final_discovery": 0.42}, {"coa_id": "B", "final_discovery": 0.38}]
        m = build_fmn_sse_manifest(flow_uuid=b.flow_uuid, bundle=b, coa_outcomes=outcomes)
        self.assertEqual(m["schema"], "fmn-sse-manifest/1")
        self.assertEqual(m["fmnSpiral"], 6)
        self.assertEqual(m["coaRunCount"], 2)
        self.assertTrue(m["cwixObjectives"]["OBJ-144"]["ready"])
        self.assertTrue(m["cwixObjectives"]["OBJ-142"]["ready"])

    def test_export_writes_file(self):
        b = self._bundle()
        with tempfile.TemporaryDirectory() as td:
            out = export_fmn_sse_manifest(
                Path(td),
                flow_uuid=b.flow_uuid,
                bundle=b,
                coa_outcomes=[{"coa_id": "A"}],
            )
            self.assertTrue(out.is_file())
            loaded = json.loads(out.read_text(encoding="utf-8"))
            self.assertEqual(loaded["flowUuid"], b.flow_uuid)


if __name__ == "__main__":
    unittest.main()