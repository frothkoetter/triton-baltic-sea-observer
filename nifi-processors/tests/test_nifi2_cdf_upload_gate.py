"""Gate NATO RAG / vector Python processors for CDF NiFi 2.x load rules."""
from __future__ import annotations

import ast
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

NATO_RAG_PROCESSORS: tuple[tuple[str, str], ...] = (
    ("PutOpenSearchVectorAzure.py", "PutOpenSearchVectorAzure"),
    ("EmbedPutOpenSearchVector.py", "EmbedPutOpenSearchVector"),
    ("EmbedPutKerberosLiveTest.py", "EmbedPutKerberosLiveTest"),
)

# apache/nifi-python-extensions vectorstores/requirements.txt (OpenSearch + LangChain OpenAI path)
UPSTREAM_VECTORSTORE_OPENSEARCH_PIP = (
    "langchain",
    "langchain-community",
    "opensearch-py",
    "openai",
    "tiktoken",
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

    def test_put_opensearch_vector_azure_opensearch_props_on_class_body(self) -> None:
        """NiFi ProcessorInspection walks the processor class — not module-level descriptors."""
        path = UPLOAD / "PutOpenSearchVectorAzure.py"
        root = ast.parse(path.read_text(encoding="utf-8"))
        cls = find_processor_class(root, "PutOpenSearchVectorAzure")
        assert cls is not None

        def descriptor_names_in(node: ast.AST) -> set[str]:
            names: set[str] = set()
            for assign in node.body if isinstance(node, ast.ClassDef) else []:
                if not isinstance(assign, ast.Assign):
                    continue
                if not isinstance(assign.value, ast.Call):
                    continue
                func = assign.value.func
                if isinstance(func, ast.Name) and func.id == "PropertyDescriptor":
                    for target in assign.targets:
                        if isinstance(target, ast.Name):
                            names.add(target.id)
            return names

        module_level = set()
        for node in root.body:
            if isinstance(node, ast.Assign) and isinstance(node.value, ast.Call):
                func = node.value.func
                if isinstance(func, ast.Name) and func.id == "PropertyDescriptor":
                    for target in node.targets:
                        if isinstance(target, ast.Name):
                            module_level.add(target.id)

        on_class = descriptor_names_in(cls)
        for attr in (
            "HTTP_HOST",
            "INDEX_NAME",
            "USERNAME",
            "PASSWORD",
            "CERTIFICATE_PATH",
            "TEXT_FIELD",
            "VECTOR_FIELD",
        ):
            self.assertIn(attr, on_class, f"{attr} must be a class attribute for CDF UI")
            self.assertNotIn(attr, module_level, f"{attr} must not be module-level")

    def test_put_opensearch_vector_azure_get_property_descriptors_lists_opensearch(self) -> None:
        path = UPLOAD / "PutOpenSearchVectorAzure.py"
        root = ast.parse(path.read_text(encoding="utf-8"))
        cls = find_processor_class(root, "PutOpenSearchVectorAzure")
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
        ):
            self.assertIn(attr, listed, f"{attr} must be in property_descriptors for NiFi UI")

    def test_put_opensearch_vector_azure_uses_azure_openai_embeddings_class(self) -> None:
        """Regression: OpenAIEmbeddings+openai_api_type=azure ignored model → ada-002 404."""
        path = UPLOAD / "PutOpenSearchVectorAzure.py"
        src = path.read_text(encoding="utf-8")
        self.assertIn("AzureOpenAIEmbeddings", src)
        self.assertNotIn('openai_api_type="azure"', src)

    def test_put_opensearch_vector_azure_single_init_wires_jvm_holder(self) -> None:
        path = UPLOAD / "PutOpenSearchVectorAzure.py"
        root = ast.parse(path.read_text(encoding="utf-8"))
        cls = find_processor_class(root, "PutOpenSearchVectorAzure")
        assert cls is not None
        inits = [n for n in cls.body if isinstance(n, ast.FunctionDef) and n.name == "__init__"]
        self.assertEqual(len(inits), 1, "duplicate __init__ breaks JvmHolder.jvm injection on CDF NiFi")
        src = ast.unparse(inits[0])
        self.assertIn("JvmHolder", src)

    def test_put_opensearch_vector_azure_discovers_cm_autotls_for_https(self) -> None:
        path = UPLOAD / "PutOpenSearchVectorAzure.py"
        src = path.read_text(encoding="utf-8")
        self.assertIn("/opt/cloudera/AutoTLS/cm-auto-global_cacerts.pem", src)
        self.assertIn("_discover_ca_certificate_path", src)
        self.assertIn("verify_certs", src)
        self.assertIn("_export_jvm_truststore_to_pem", src)

    def test_put_opensearch_vector_azure_pip_deps_match_upstream_vectorstores(self) -> None:
        """Regression: missing tiktoken broke embed_documents at runtime (langchain OpenAI)."""
        path = UPLOAD / "PutOpenSearchVectorAzure.py"
        root = ast.parse(path.read_text(encoding="utf-8"))
        cls = find_processor_class(root, "PutOpenSearchVectorAzure")
        assert cls is not None
        deps = processor_details_dependencies(cls)
        self.assertTrue(deps, "ProcessorDetails.dependencies must be non-empty")
        missing = [pkg for pkg in UPSTREAM_VECTORSTORE_OPENSEARCH_PIP if not pip_dep_list_satisfies(deps, pkg)]
        self.assertEqual(
            missing,
            [],
            f"add to ProcessorDetails.dependencies (upstream vectorstores): {missing}; have {deps}",
        )


if __name__ == "__main__":
    unittest.main()