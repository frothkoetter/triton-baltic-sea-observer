"""CDF NiFi 2.x: every PropertyDescriptor needs description (PutOpenSearchVectorAzure)."""
from __future__ import annotations

import unittest
from pathlib import Path

from nifi2_stubs.manifest import inspect_processor_module

AZURE_PUT = Path(__file__).resolve().parents[1] / "upload" / "PutOpenSearchVectorAzure.py"


class TestPutOpenSearchVectorAzureManifest(unittest.TestCase):
    def test_all_property_descriptors_have_description(self) -> None:
        props = inspect_processor_module(AZURE_PUT)
        missing = [name for name, p in props.items() if not (p.description or "").strip()]
        self.assertEqual(missing, [], f"missing description on: {missing}")


if __name__ == "__main__":
    unittest.main()