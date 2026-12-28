"""PutCssVector manifest and pure helpers (no cluster, no pip of pymupdf/onnx)."""
from __future__ import annotations

import ast
import importlib.util
import sys
import types
import unittest
from pathlib import Path

from nifi2_stubs.manifest import (
    find_processor_class,
    inspect_processor_module,
    pip_dep_list_satisfies,
    processor_details_dependencies,
    property_descriptors_in_class_list,
)

UPLOAD = Path(__file__).resolve().parents[1] / "upload"
PUT_CSS = UPLOAD / "PutCssVector.py"
STUBS = Path(__file__).resolve().parent / "nifi2_stubs"

REQUIRED_PINS = (
    "pymupdf==2.2.0",
    "openai==3.74.1",
    "opensearch-py==3.2.0",
    "azure-core==1.41.0",
)


def _load_put_css_vector():
    """Import the processor against the NiFi stubs so helper tests can run in CI."""
    if str(STUBS) not in sys.path:
        sys.path.insert(0, str(STUBS))
    if str(UPLOAD) not in sys.path:
        sys.path.insert(0, str(UPLOAD))
    spec = importlib.util.spec_from_file_location("nifiapi.properties", STUBS / "properties_stub.py")
    assert spec is not None and spec.loader is not None
    props = importlib.util.module_from_spec(spec)
    sys.modules["nifiapi.properties"] = props
    spec.loader.exec_module(props)
    props.ExpressionLanguageScope.FLOWFILE_ATTRIBUTES = "FLOWFILE_ATTRIBUTES"
    for name in (
        "NON_EMPTY_VALIDATOR",
        "URL_VALIDATOR",
        "POSITIVE_INTEGER_VALIDATOR",
        "NON_NEGATIVE_INTEGER_VALIDATOR",
        "BOOLEAN_VALIDATOR",
    ):
        if not hasattr(props.StandardValidators, name):
            setattr(props.StandardValidators, name, object())
    flow = types.ModuleType("nifiapi.flowfiletransform")

    class FlowFileTransform:
        def __init__(self, **kwargs):
            pass

    class FlowFileTransformResult:
        def __init__(self, relationship="success", attributes=None, contents=None):
            self.relationship = relationship
            self.attributes = attributes or {}
            self.contents = contents

    flow.FlowFileTransform = FlowFileTransform
    flow.FlowFileTransformResult = FlowFileTransformResult
    sys.modules["nifiapi.flowfiletransform"] = flow
    sys.modules.pop("PutCssVector", None)
    import PutCssVector  # noqa: WPS433 — loaded after stubs

    return PutCssVector


class TestPutCssVectorManifest(unittest.TestCase):
    def test_dependency_pins_include_azure_core(self) -> None:
        root = ast.parse(PUT_CSS.read_text(encoding="utf-8"))
        cls = find_processor_class(root, "PutCssVector")
        self.assertIsNotNone(cls)
        deps = processor_details_dependencies(cls)
        self.assertEqual(deps, list(REQUIRED_PINS))
        for pin in REQUIRED_PINS:
            name = pin.split("==", 1)[0]
            self.assertTrue(pip_dep_list_satisfies(deps, name), name)

    def test_shared_requirements_txt_does_not_install_pymupdf(self) -> None:
        text = (UPLOAD / "requirements.txt").read_text(encoding="utf-8")
        for package in ("pymupdf", "openai", "opensearch-py", "azure-core"):
            for line in text.splitlines():
                stripped = line.strip()
                if not stripped or stripped.startswith("#"):
                    continue
                self.assertNotIn(package, stripped.lower())

    def test_property_descriptors_have_descriptions(self) -> None:
        props = inspect_processor_module(PUT_CSS)
        missing = [name for name, prop in props.items() if not (prop.description or "").strip()]
        self.assertEqual(missing, [])

    def test_opensearch_properties_are_on_the_class_and_listed(self) -> None:
        root = ast.parse(PUT_CSS.read_text(encoding="utf-8"))
        cls = find_processor_class(root, "PutCssVector")
        assert cls is not None
        listed = property_descriptors_in_class_list(cls, root)
        for attr in (
            "HTTP_HOST",
            "INDEX_NAME",
            "USERNAME",
            "PASSWORD",
            "CERTIFICATE_PATH",
            "TEXT_FIELD",
            "VECTOR_FIELD",
            "AZURE_OPENAI_API_KEY",
        ):
            self.assertIn(attr, listed)
        names = [node.name for node in cls.body if isinstance(node, ast.FunctionDef)]
        self.assertIn("getPropertyDescriptors", names)
        self.assertIn("onScheduled", names)

    def test_on_scheduled_calls_create_embedding_service_and_azure_credential(self) -> None:
        src = PUT_CSS.read_text(encoding="utf-8")
        self.assertIn("self.embeddings = create_embedding_service(context)", src)
        self.assertIn("client = _azure_client(", src)
        self.assertIn("from azure.core.credentials import AzureKeyCredential", src)


class TestPutCssVectorHelpers(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.mod = _load_put_css_vector()

    def test_chunk_overlap_covers_the_tail(self) -> None:
        words = " ".join(f"w{i}" for i in range(10))
        chunks = self.mod.chunk_plain_text(words, max_tokens=4, overlap_ratio=0.5)
        self.assertEqual(chunks[0].split(), ["w0", "w1", "w2", "w3"])
        self.assertEqual(chunks[-1].split()[-1], "w9")

    def test_jsonl_round_trip(self) -> None:
        payload = b'{"text":"alpha","metadata":{"chunk_id":"c1"}}\n{"text":"beta","metadata":{}}\n'
        rows = self.mod.parse_jsonl_documents(payload, "chunk_id", "doc.txt")
        self.assertEqual([row["id"] for row in rows], ["c1", "doc.txt-2"])
        self.assertEqual(rows[1]["text"], "beta")

    def test_pdf_magic_and_plain_text_are_distinct(self) -> None:
        self.assertTrue(self.mod.is_pdf_payload(b"%PDF-1.7\n", "notes.txt", ""))
        self.assertFalse(self.mod.looks_like_jsonl(b"plain baltic note\n"))
        self.assertTrue(self.mod.looks_like_jsonl(b'\n{"text":"x"}\n'))

    def test_normalize_strips_deployment_url(self) -> None:
        base, dep, ver = self.mod.normalize_azure_openai_config(
            "https://cemea-demo.openai.azure.com/openai/deployments/embed-large/embeddings?api-version=2024-06-01",
            "",
            "2024-02-01",
        )
        self.assertEqual(base, "https://cemea-demo.openai.azure.com")
        self.assertEqual(dep, "embed-large")
        self.assertEqual(ver, "2024-06-01")

    def test_index_body_is_lucene_cosinesimil(self) -> None:
        body = self.mod.css_index_body(3072, "text", "vector_embedding")
        field = body["mappings"]["properties"]["vector_embedding"]
        self.assertEqual(field["type"], "knn_vector")
        self.assertEqual(field["dimension"], 3072)
        self.assertEqual(field["space_type"], "cosinesimil")
        self.assertEqual(field["method"]["engine"], "lucene")

    def test_azure_client_imports_azure_core(self) -> None:
        try:
            from azure.core.credentials import AzureKeyCredential  # noqa: F401
            from openai import AzureOpenAI  # noqa: F401
        except ImportError:
            self.skipTest("azure-core and openai are not installed in this environment")
        client = self.mod._azure_client(
            "unit-test-key",
            "https://example.openai.azure.com",
            "2024-02-01",
        )
        self.assertIn("example.openai.azure.com", str(client.base_url))
        with self.assertRaises(ValueError):
            self.mod._azure_client("", "https://example.openai.azure.com", "2024-02-01")


if __name__ == "__main__":
    unittest.main()
