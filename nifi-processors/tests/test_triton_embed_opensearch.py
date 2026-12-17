import json
import unittest
from unittest.mock import patch

from upload.triton_embed_opensearch import (
    bulk_ndjson,
    document_from_record,
    parse_opensearch_jsonl,
)


class TestParse(unittest.TestCase):
    def test_opensearch_jsonl(self) -> None:
        body = (
            '{"text": "a", "metadata": {"chunk_id": "c1", "source_id": "s1"}}\n'
            '{"text": "b", "metadata": {"chunk_id": "c2"}}\n'
        ).encode()
        rows = parse_opensearch_jsonl(body)
        self.assertEqual(len(rows), 2)
        self.assertEqual(rows[0]["text"], "a")


class TestBulk(unittest.TestCase):
    def test_bulk_ndjson(self) -> None:
        doc = document_from_record(
            {"text": "hello", "metadata": {"chunk_id": "id-1", "source_id": "src"}},
            [0.1, 0.2],
            text_field="text",
            vector_field="vector_embedding",
            ranger_role=None,
        )
        raw = bulk_ndjson("idx", [doc])
        lines = raw.decode().strip().split("\n")
        self.assertEqual(len(lines), 2)
        meta = json.loads(lines[0])
        self.assertEqual(meta["index"]["_index"], "idx")
        self.assertEqual(meta["index"]["_id"], "id-1")


class TestSsl(unittest.TestCase):
    def test_ssl_insecure_context(self) -> None:
        import ssl

        from upload.triton_opensearch_kerberos import ssl_context_for_opensearch

        ctx = ssl_context_for_opensearch(ca_certificate_path="", insecure_tls=True)
        self.assertEqual(ctx.verify_mode, ssl.CERT_NONE)

    def test_python_bytes_to_java_uses_byte_array_output_stream(self) -> None:
        from unittest.mock import MagicMock

        from upload.triton_opensearch_kerberos import _python_bytes_to_java_byte_array

        jvm = MagicMock()
        baos = MagicMock()
        jvm.java.io.ByteArrayOutputStream.return_value = baos
        java_arr = object()
        baos.toByteArray.return_value = java_arr
        data = b"\x00\xffhello"

        out = _python_bytes_to_java_byte_array(jvm, data)
        self.assertIs(out, java_arr)
        jvm.java.io.ByteArrayOutputStream.assert_called_once_with(len(data))
        signed_writes = [call.args[0] for call in baos.write.call_args_list]
        self.assertEqual(signed_writes, [0, -1, 104, 101, 108, 108, 111])
        jvm.java.lang.String.assert_not_called()

    def test_is_https_url_connection_uses_class_forname(self) -> None:
        from unittest.mock import MagicMock

        from upload.triton_opensearch_kerberos import _is_https_url_connection

        jvm = MagicMock()
        https_cls = MagicMock()
        https_cls.isInstance.return_value = True
        jvm.java.lang.Class.forName.return_value = https_cls
        conn = object()
        self.assertTrue(_is_https_url_connection(jvm, conn))
        jvm.java.lang.Class.forName.assert_called_once_with(
            "javax.net.ssl.HttpsURLConnection"
        )
        https_cls.isInstance.assert_called_once_with(conn)


class TestAzureNormalize(unittest.TestCase):
    def test_normalize_pasted_embeddings_url(self) -> None:
        from upload.triton_embed_opensearch import normalize_azure_openai_config

        ep = (
            "https://cemea-demo.openai.azure.com/openai/deployments/"
            "cemea-hol-text-embedding-3-large/embeddings?api-version=2024-02-01"
        )
        base, dep, ver = normalize_azure_openai_config(ep, "", "2024-02-01")
        self.assertEqual(base, "https://cemea-demo.openai.azure.com")
        self.assertEqual(dep, "cemea-hol-text-embedding-3-large")
        self.assertEqual(ver, "2024-02-01")


class TestEmbedHttpFallback(unittest.TestCase):
    def test_http_post_json_prefers_jvm(self) -> None:
        from upload import triton_embed_opensearch as te

        jvm = object()
        with patch.object(te, "java_http_post_json", return_value={"ok": True}) as mock_java:
            got = te._http_post_json(
                "https://example.test/embed",
                {"api-key": "k"},
                {"input": ["a"]},
                jvm=jvm,
            )
        self.assertEqual(got, {"ok": True})
        mock_java.assert_called_once()

    def test_embed_azure_http(self) -> None:
        from upload import triton_embed_opensearch as te

        fake = {
            "data": [
                {"index": 0, "embedding": [0.1, 0.2]},
                {"index": 1, "embedding": [0.3, 0.4]},
            ]
        }

        with patch.object(te, "_http_post_json", return_value=fake) as mock_post:
            vecs = te._embed_azure_http(
                ["a", "b"],
                azure_api_key="key",
                azure_endpoint="https://x.openai.azure.com/",
                azure_deployment="dep",
                azure_api_version="2024-02-01",
                expected_dim=2,
            )
        self.assertEqual(len(vecs), 2)
        self.assertEqual(vecs[0], [0.1, 0.2])
        mock_post.assert_called_once()
        self.assertIn("api-key", mock_post.call_args[0][1])


class TestEmbed(unittest.TestCase):
    @patch("upload.triton_embed_opensearch.embed_texts_cloud")
    @patch("triton_opensearch_kerberos.opensearch_ingest_documents")
    def test_ingest(self, mock_ingest, mock_embed) -> None:
        from upload.triton_embed_opensearch import ingest_flowfile_body

        mock_embed.return_value = [[0.0] * 3072]
        mock_ingest.return_value = (
            200,
            {"errors": False},
            "https://os:9200/_bulk?refresh=wait_for",
            42,
        )
        body = b'{"text": "NATO", "metadata": {"chunk_id": "x1", "source_id": "y"}}\n'
        out = ingest_flowfile_body(
            body,
            index="triton_ttyd_nato_rag",
            text_field="text",
            vector_field="vector_embedding",
            api_type="azure",
            api_key="k",
            model="text-embedding-3-large",
            azure_endpoint="https://x.openai.azure.com/",
            azure_deployment="dep",
            azure_api_version="2024-02-01",
            expected_dim=3072,
            host="https://os:9200",
            username="u",
            password="p",
            insecure_tls=True,
            ranger_role=None,
            max_chunks_per_flowfile=0,
        )
        self.assertEqual(out["chunk_count"], 1)
        mock_embed.assert_called_once()


if __name__ == "__main__":
    unittest.main()