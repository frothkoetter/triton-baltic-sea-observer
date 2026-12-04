"""Offline: contract → SQL mapping (no Trino)."""

from __future__ import annotations

import os
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

os.environ.setdefault("TRINO_CATALOG", "iceberg")
os.environ.setdefault("TRINO_SCHEMA", "defense")

from contract_model import contract_path_for_profile, load_contract  # noqa: E402
from trino_checks import _sql_for_rule  # noqa: E402


class ContractSqlTests(unittest.TestCase):
    def test_uc1_generates_sql(self) -> None:
        c = load_contract(contract_path_for_profile(ROOT / "contracts", "uc1"))
        self.assertTrue(c.quality)
        sql = _sql_for_rule(c, c.quality[0])
        self.assertIsNotNone(sql)
        self.assertIn("lagebild", sql.lower())

    def test_uc2_completeness(self) -> None:
        c = load_contract(contract_path_for_profile(ROOT / "contracts", "uc2"))
        rule = c.quality[0]
        sql = _sql_for_rule(c, rule)
        self.assertIsNotNone(sql)
        self.assertIn("mmsi", sql)


if __name__ == "__main__":
    unittest.main()