"""PutCssVector from frothkoetter/nifi-css-embeddings, with NiFi pip pins."""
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
)

UPLOAD = Path(__file__).resolve().parents[1] / "upload"
PUT_CSS = UPLOAD / "PutCssVector.py"
STUBS = Path(__file__).resolve().parent / "nifi2_stubs"

# PutCssVector/requirements.txt in https://github.com/frothkoetter/nifi-css-embeddings
REQUIRED_PINS = (
    "openai==1.58.1",
    "azure-core==1.32.0",
    "langchain==0.1.11",
    "opensearch-py==2.4.2",
)


def _load_put_css_vector():
    """Import PutCssVector against the NiFi stubs.

    Other upload tests install a MagicMock as ``nifiapi`` at import time.
    Replace that before this import so ``nifiapi.documentation`` is a package.
    """
    if str(STUBS) not in sys.path:
        sys.path.insert(0, str(STUBS))
    for name in list(sys.modules):
        if name == "nifiapi" or name.startswith("nifiapi.") or name == "PutCssVector":
            del sys.modules[name]
    import nifiapi.documentation  # noqa: F401 — registers the stub package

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
    file_spec = importlib.util.spec_from_file_location("PutCssVector", PUT_CSS)
    assert file_spec is not None and file_spec.loader is not None
    module = importlib.util.module_from_spec(file_spec)
    sys.modules["PutCssVector"] = module
    file_spec.loader.exec_module(module)
    return module


class TestPutCssVectorManifest(unittest.TestCase):
    def test_dependency_pins_match_nifi_css_embeddings(self) -> None:
        root = ast.parse(PUT_CSS.read_text(encoding="utf-8"))
        cls = find_processor_class(root, "PutCssVector")
        self.assertIsNotNone(cls)
        deps = processor_details_dependencies(cls)
        self.assertEqual(deps, list(REQUIRED_PINS))
        for pin in REQUIRED_PINS:
            name = pin.split("==", 1)[0]
            self.assertTrue(pip_dep_list_satisfies(deps, name), name)

    def test_shared_requirements_txt_stays_empty(self) -> None:
        text = (UPLOAD / "requirements.txt").read_text(encoding="utf-8")
        for package in ("pymupdf", "openai", "opensearch-py", "azure-core", "langchain"):
            for line in text.splitlines():
                stripped = line.strip()
                if not stripped or stripped.startswith("#"):
                    continue
                self.assertNotIn(package, stripped.lower())

    def test_property_descriptors_have_descriptions(self) -> None:
        props = inspect_processor_module(PUT_CSS)
        missing = [name for name, prop in props.items() if not (prop.description or "").strip()]
        self.assertEqual(missing, [])

    def test_properties_list_includes_css_fields(self) -> None:
        root = ast.parse(PUT_CSS.read_text(encoding="utf-8"))
        cls = find_processor_class(root, "PutCssVector")
        assert cls is not None
        listed: list[str] = []
        for node in cls.body:
            if not isinstance(node, ast.Assign):
                continue
            for target in node.targets:
                if isinstance(target, ast.Name) and target.id == "properties" and isinstance(node.value, ast.List):
                    listed = [elt.id for elt in node.value.elts if isinstance(elt, ast.Name)]
        for attr in (
            "EMBEDDINGS_PROVIDER",
            "API_KEY",
            "AZURE_OPENAI_ENDPOINT",
            "HTTP_HOST",
            "KNOX_TOKEN",
            "INDEX_NAME",
            "VECTOR_FIELD",
            "TEXT_FIELD",
        ):
            self.assertIn(attr, listed)
        names = [node.name for node in cls.body if isinstance(node, ast.FunctionDef)]
        self.assertIn("getPropertyDescriptors", names)
        self.assertIn("onScheduled", names)

    def test_on_scheduled_uses_azure_key_credential(self) -> None:
        src = PUT_CSS.read_text(encoding="utf-8")
        self.assertIn("self.embeddings = create_embedding_service(context)", src)
        self.assertIn("from azure.core.credentials import AzureKeyCredential", src)
        self.assertIn("nifi-css-embeddings", src)


class TestPutCssVectorHelpers(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.mod = _load_put_css_vector()

    def test_parse_jsonl_uses_metadata_id(self) -> None:
        payload = '{"text":"alpha","metadata":{"id":"c1"}}\n{"text":"beta","metadata":{"id":"c2"}}\n'
        parsed = self.mod.parse_documents(payload, "id", "doc.txt")
        self.assertEqual(parsed["texts"], ["alpha", "beta"])
        self.assertEqual(parsed["ids"], ["c1", "c2"])

    def test_version_is_upload_build(self) -> None:
        self.assertEqual(self.mod.PutCssVector.ProcessorDetails.version, "1.2.11")

    def test_socmint_tweet_line(self) -> None:
        payload = (
            '{"user_username":"kiel_ferry_cam","tweet":"Routine ferry on time",'
            '"scenario_id":"routine_ferry_traffic","latitude":54.32,'
            '"disinformation_flag":false,"image_recycle_id":null}\n'
        )
        parsed = self.mod.parse_documents(payload, "scenario_id", "socmint.ndjson")
        self.assertEqual(parsed["texts"], ["Routine ferry on time"])
        self.assertEqual(parsed["ids"], ["routine_ferry_traffic"])
        self.assertEqual(parsed["metadatas"][0]["user_username"], "kiel_ferry_cam")
        self.assertEqual(parsed["metadatas"][0]["latitude"], 54.32)
        self.assertNotIn("image_recycle_id", parsed["metadatas"][0])
        self.assertNotIn("tweet", parsed["metadatas"][0])

    def test_chunkdata_partition_value_without_metadata(self) -> None:
        payload = '{"partition_value":"anchor strike","partition_id":"p1","partition_sectionID":"s1"}\n'
        parsed = self.mod.parse_documents(payload, "partition_id", "chunk.json")
        self.assertEqual(parsed["texts"], ["anchor strike"])
        self.assertEqual(parsed["ids"], ["p1"])
        self.assertEqual(parsed["metadatas"][0]["partition_sectionID"], "s1")

    def test_chunkdata_json_array(self) -> None:
        payload = '[{"page_content":"alpha","metadata":{"id":"a"}},{"partition_value":"beta"}]'
        parsed = self.mod.parse_documents(payload, "id", "chunks.json")
        self.assertEqual(parsed["texts"], ["alpha", "beta"])
        self.assertEqual(parsed["ids"][0], "a")
        self.assertTrue(parsed["ids"][1].startswith("chunks.json-2-"))
        self.assertEqual(len(parsed["ids"][1]), len("chunks.json-2-") + 16)

    def test_knox_bulk_is_one_repeatable_post_per_document(self) -> None:
        calls = []

        class _Response:
            def __init__(self, body: bytes) -> None:
                self.status = 200
                self._body = body

            def read(self) -> bytes:
                return self._body

            def __enter__(self):
                return self

            def __exit__(self, *args) -> bool:
                return False

        def opener(request, timeout=None):
            calls.append(request)
            if request.method == "GET":
                return _Response(b"{}")
            return _Response(b'{"errors":false,"items":[{}]}')

        self.mod.write_knox_bulk(
            "https://css.example/triton-css/cdp-proxy-token/opensearch",
            "jwt-token",
            "socialmedia-embeddings",
            "tweet",
            "vector_field",
            ["alpha", "beta"],
            [[0.1, 0.2], [0.3, 0.4]],
            [{"scenario_id": "a"}, {"scenario_id": "b"}],
            ["id-1", "id-2"],
            {"settings": {}},
            opener=opener,
        )
        posts = [call for call in calls if call.method == "POST"]
        self.assertEqual(len(posts), 2)
        self.assertTrue(posts[0].full_url.endswith("/_bulk"))
        body = posts[0].data
        self.assertIsInstance(body, bytes)
        self.assertTrue(body.endswith(b"\n"))
        self.assertIn(b'"tweet":"alpha"', body)
        headers = {name.lower(): value for name, value in posts[0].header_items()}
        self.assertEqual(headers["content-length"], str(len(body)))
        self.assertEqual(headers["connection"], "close")
        self.assertNotIn("transfer-encoding", headers)

    def test_fallback_id_changes_when_the_record_changes(self) -> None:
        first = '{"tweet":"ferry","ts":"t1","metrics_likes":1,"scenario_id":"routine_ferry_traffic"}\n'
        second = '{"tweet":"ferry","ts":"t2","metrics_likes":2,"scenario_id":"routine_ferry_traffic"}\n'
        id_one = self.mod.parse_documents(first, None, "socmint.ndjson")["ids"][0]
        id_two = self.mod.parse_documents(second, None, "socmint.ndjson")["ids"][0]
        id_retry = self.mod.parse_documents(first, None, "socmint.ndjson")["ids"][0]
        self.assertNotEqual(id_one, id_two)
        self.assertEqual(id_one, id_retry)
        self.assertTrue(id_one.startswith("socmint.ndjson-1-"))

    def test_missing_text_names_the_keys(self) -> None:
        with self.assertRaises(ValueError) as caught:
            self.mod.parse_documents('{"filename":"note.pdf","page":1}', None, "x")
        self.assertIn("keys: filename, page", str(caught.exception))


if __name__ == "__main__":
    unittest.main()
