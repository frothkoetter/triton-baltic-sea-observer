import json
import os
import tempfile
import unittest
from pathlib import Path

from dq_gate import ContractGateError, require_contract_ok


class DqGateTests(unittest.TestCase):
    def setUp(self) -> None:
        self._env = dict(os.environ)

    def tearDown(self) -> None:
        os.environ.clear()
        os.environ.update(self._env)

    def test_gate_off_noop(self) -> None:
        os.environ.pop("DQ_CONTRACT_GATE", None)
        require_contract_ok("uc1")

    def test_missing_artifact_blocks(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            os.environ["DQ_CONTRACT_GATE"] = "1"
            os.environ["DQ_ARTIFACTS_DIR"] = tmp
            with self.assertRaises(ContractGateError) as ctx:
                require_contract_ok("uc2", label="UC2")
            self.assertIn("cml_job.py", str(ctx.exception))

    def test_missing_artifact_allowed_when_configured(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            os.environ["DQ_CONTRACT_GATE"] = "1"
            os.environ["DQ_CONTRACT_GATE_ALLOW_MISSING"] = "1"
            os.environ["DQ_ARTIFACTS_DIR"] = tmp
            require_contract_ok("uc1", label="UC1")

    def test_failed_artifact_blocks_even_with_allow_missing(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            art = Path(tmp) / "latest_uc1.json"
            art.write_text(
                json.dumps({"passed": False, "contract_id": "x", "finished_at": "2026-01-01T00:00:00Z"}),
                encoding="utf-8",
            )
            os.environ["DQ_CONTRACT_GATE"] = "1"
            os.environ["DQ_CONTRACT_GATE_ALLOW_MISSING"] = "1"
            os.environ["DQ_ARTIFACTS_DIR"] = tmp
            with self.assertRaises(ContractGateError):
                require_contract_ok("uc1")


if __name__ == "__main__":
    unittest.main()