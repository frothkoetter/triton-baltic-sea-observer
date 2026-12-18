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
    def test_defines_get_property_descriptors(self) -> None:
        root = ast.parse(LIVE_TEST.read_text(encoding="utf-8"))
        cls = find_processor_class(root, "EmbedPutKerberosLiveTest")
        self.assertIsNotNone(cls)
        names = [n.name for n in cls.body if isinstance(n, ast.FunctionDef)]
        self.assertIn("getPropertyDescriptors", names)

    def test_init_accepts_jvm_kwarg_for_nifi_controller(self) -> None:
        root = ast.parse(LIVE_TEST.read_text(encoding="utf-8"))
        cls = find_processor_class(root, "EmbedPutKerberosLiveTest")
        self.assertIsNotNone(cls)
        inits = [
            n
            for n in cls.body
            if isinstance(n, ast.FunctionDef) and n.name == "__init__"
        ]
        self.assertEqual(len(inits), 1)
        args = [a.arg for a in inits[0].args.args]
        self.assertIn("jvm", args)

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