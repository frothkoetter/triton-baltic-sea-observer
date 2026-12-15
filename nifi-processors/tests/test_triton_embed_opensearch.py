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


class TestEmbed(unittest.TestCase):
    @patch("upload.triton_embed_opensearch.embed_texts_local")
    def test_ingest_local(self, mock_local) -> None:
        from upload.triton_embed_opensearch import ingest_flowfile_local

        mock_local.return_value = [[0.0] * 768]
        with patch("upload.triton_embed_opensearch.opensearch_bulk") as mock_bulk:
            mock_bulk.return_value = (200, {"errors": False})
            body = b'{"text": "x", "metadata": {"chunk_id": "c1"}}\n'
            out = ingest_flowfile_local(
                body,
                index="idx",
                text_field="text",
                vector_field="vector_embedding",
                model_name="sentence-transformers/all-MiniLM-L6-v2",
                hf_token="",
                expected_dim=768,
                host="https://os:9200",
                username="",
                password="",
                insecure_tls=True,
                ranger_role=None,
                max_chunks_per_flowfile=0,
            )
        self.assertEqual(out["chunk_count"], 1)

    @patch("upload.triton_embed_opensearch.embed_texts_cloud")
    @patch("upload.triton_embed_opensearch.opensearch_bulk")
    def test_ingest(self, mock_bulk, mock_embed) -> None:
        from upload.triton_embed_opensearch import ingest_flowfile_body

        mock_embed.return_value = [[0.0] * 3072]
        mock_bulk.return_value = (200, {"errors": False})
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