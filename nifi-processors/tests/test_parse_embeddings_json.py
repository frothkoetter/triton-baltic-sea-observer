import unittest

from triton_embed_opensearch import parse_embeddings_json_response


class TestParseEmbeddingsJson(unittest.TestCase):
    def test_empty_body(self) -> None:
        with self.assertRaises(RuntimeError) as ctx:
            parse_embeddings_json_response("  ", http_code=200, url="https://x/")
        self.assertIn("empty body", str(ctx.exception).lower())

    def test_non_json_body(self) -> None:
        with self.assertRaises(RuntimeError) as ctx:
            parse_embeddings_json_response("<html>denied</html>", http_code=200)
        self.assertIn("non-json", str(ctx.exception).lower())


if __name__ == "__main__":
    unittest.main()