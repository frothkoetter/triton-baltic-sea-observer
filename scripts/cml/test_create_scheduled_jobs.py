"""Unit tests for create_scheduled_jobs (no CML network)."""
from __future__ import annotations

import json
import unittest

from create_scheduled_jobs import _job_body


class JobBodyEnvironmentTest(unittest.TestCase):
    def test_environment_encoded_as_json_string(self) -> None:
        body = _job_body(
            {
                "name": "triton-trino-outliers",
                "script": "cai-workbench/trino-jobs/cml_job.py",
                "schedule": "45 * * * *",
                "environment": {"TRINO_JOB": "outliers"},
            },
            {"kernel": "python3"},
            runtime_identifier="docker.example/runtime:1",
        )
        self.assertIsInstance(body["environment"], str)
        self.assertEqual(json.loads(body["environment"]), {"TRINO_JOB": "outliers"})


if __name__ == "__main__":
    unittest.main()