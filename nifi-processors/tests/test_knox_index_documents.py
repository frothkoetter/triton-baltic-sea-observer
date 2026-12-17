import json
import unittest
from unittest.mock import MagicMock, patch

from triton_opensearch_kerberos import opensearch_ingest_documents


class TestKnoxIndexDocuments(unittest.TestCase):
    def test_knox_uses_put_doc_not_bulk(self) -> None:
        host = "https://gw/triton-css/cdp-proxy-api/opensearch"
        docs = [
            {
                "_id": "c1",
                "text": "hello",
                "vector_embedding": [0.1, 0.2],
            }
        ]
        with patch(
            "triton_opensearch_kerberos.opensearch_index_documents_basic",
            return_value=(201, {"errors": False, "items": []}),
        ) as mock_idx:
            code, payload, url, nbytes = opensearch_ingest_documents(
                host,
                "triton-index",
                docs,
                username="u",
                password="p",
                ca_certificate_path="",
                insecure_tls=False,
            )
        self.assertEqual(code, 201)
        self.assertFalse(payload.get("errors"))
        self.assertIn("_doc", url)
        mock_idx.assert_called_once()
        self.assertGreater(nbytes, 0)


if __name__ == "__main__":
    unittest.main()