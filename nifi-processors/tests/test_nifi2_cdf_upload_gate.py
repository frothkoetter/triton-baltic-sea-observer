"""Gate NATO RAG / vector Python processors for CDF NiFi 2.x load rules."""
from __future__ import annotations

import ast
import unittest
from pathlib import Path

from nifi2_stubs.manifest import find_processor_class, inspect_processor_module

UPLOAD = Path(__file__).resolve().parents[1] / "upload"

NATO_RAG_PROCESSORS: tuple[tuple[str, str], ...] = (
    ("PutOpenSearchVectorAzure.py", "PutOpenSearchVectorAzure"),
    ("EmbedPutOpenSearchVector.py", "EmbedPutOpenSearchVector"),
    ("EmbedPutKerberosLiveTest.py", "EmbedPutKerberosLiveTest"),
)


class TestNiFi2CdfUploadGate(unittest.TestCase):
    def test_nato_rag_processors_property_descriptors_have_description(self) -> None:
        failures: list[str] = []
        for filename, _ in NATO_RAG_PROCESSORS:
            path = UPLOAD / filename
            props = inspect_processor_module(path)
            missing = [name for name, p in props.items() if not (p.description or "").strip()]
            if missing:
                failures.append(f"{filename}: {missing}")
        self.assertEqual(failures, [], "\n".join(failures))

    def test_nato_rag_processors_define_get_property_descriptors(self) -> None:
        for filename, class_name in NATO_RAG_PROCESSORS:
            path = UPLOAD / filename
            root = ast.parse(path.read_text(encoding="utf-8"))
            cls = find_processor_class(root, class_name)
            self.assertIsNotNone(cls, f"{class_name} in {filename}")
            names = [n.name for n in cls.body if isinstance(n, ast.FunctionDef)]
            self.assertIn(
                "getPropertyDescriptors",
                names,
                f"{filename} must expose getPropertyDescriptors for NiFi UI manifest",
            )

    def test_put_opensearch_vector_azure_self_contained_no_triton_imports(self) -> None:
        """CDF Auto-Loader often syncs only the processor .py from the flow registry."""
        path = UPLOAD / "PutOpenSearchVectorAzure.py"
        root = ast.parse(path.read_text(encoding="utf-8"))
        for node in ast.walk(root):
            if isinstance(node, ast.ImportFrom) and node.module and node.module.startswith("triton_"):
                self.fail(f"PutOpenSearchVectorAzure must not import {node.module}")

    def test_put_opensearch_vector_azure_parses(self) -> None:
        path = UPLOAD / "PutOpenSearchVectorAzure.py"
        ast.parse(path.read_text(encoding="utf-8"))


if __name__ == "__main__":
    unittest.main()