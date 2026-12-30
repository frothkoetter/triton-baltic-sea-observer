"""Unit tests for create_scheduled_jobs (no CML network)."""
from __future__ import annotations

import json
import unittest

from cml_v2_common import body_with_environment_for_write
from create_scheduled_jobs import _job_body


class JobBodyEnvironmentTest(unittest.TestCase):
    def test_job_body_uses_env_map(self) -> None:
        body = _job_body(
            {
                "name": "triton-ops-text-incremental",
                "script": "css-analyse/cml_job.py",
                "schedule": "55 * * * *",
                "environment": {"OPS_TEXT_INCREMENTAL_OVERLAP_MINUTES": "5"},
            },
            {"kernel": "python3"},
            runtime_identifier="docker.example/runtime:1",
        )
        self.assertIsInstance(body["environment"], dict)
        self.assertEqual(body["environment"]["OPS_TEXT_INCREMENTAL_OVERLAP_MINUTES"], "5")

    def test_create_payload_keeps_map(self) -> None:
        body = {"name": "x", "environment": {"A": "b"}}
        out = body_with_environment_for_write(body, update=False)
        self.assertEqual(out["environment"], {"A": "b"})

    def test_update_payload_stringifies_env(self) -> None:
        body = {"name": "x", "environment": {"A": "b"}}
        out = body_with_environment_for_write(body, update=True)
        self.assertIsInstance(out["environment"], str)
        self.assertEqual(json.loads(out["environment"]), {"A": "b"})


if __name__ == "__main__":
    unittest.main()