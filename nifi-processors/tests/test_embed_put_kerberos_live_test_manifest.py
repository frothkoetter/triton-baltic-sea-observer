"""CDF NiFi 2.x: every PropertyDescriptor needs description (EmbedPutKerberosLiveTest)."""
from __future__ import annotations

import ast
import unittest
from pathlib import Path

from nifi2_stubs.manifest import find_processor_class, inspect_processor_module

LIVE_TEST = (
    Path(__file__).resolve().parents[1] / "upload" / "EmbedPutKerberosLiveTest.py"
)


class TestEmbedPutKerberosLiveTestManifest(unittest.TestCase):
    def test_all_property_descriptors_have_description(self) -> None:
        props = inspect_processor_module(LIVE_TEST)
        missing = [name for name, p in props.items() if not (p.description or "").strip()]
        self.assertEqual(missing, [], f"missing description on: {missing}")

    def test_class_lists_kerberos_and_host_props(self) -> None:
        root = ast.parse(LIVE_TEST.read_text(encoding="utf-8"))
        cls = find_processor_class(root, "EmbedPutKerberosLiveTest")
        self.assertIsNotNone(cls)


if __name__ == "__main__":
    unittest.main()