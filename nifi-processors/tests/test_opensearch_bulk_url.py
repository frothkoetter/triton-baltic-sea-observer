import unittest

from triton_opensearch_kerberos import (
    normalize_opensearch_host,
    opensearch_bulk_url,
)


class TestOpensearchBulkUrl(unittest.TestCase):
    def test_knox_api_uses_refresh_true(self) -> None:
        host = (
            "https://triton-css-gateway.example/triton-css/cdp-proxy-api/opensearch"
        )
        self.assertIn("refresh=true", opensearch_bulk_url(host))
        self.assertNotIn("wait_for", opensearch_bulk_url(host))

    def test_master_uses_wait_for(self) -> None:
        host = "https://triton-css-master0.example:9200"
        self.assertIn("refresh=wait_for", opensearch_bulk_url(host))

    def test_normalize_strips_bulk_suffix(self) -> None:
        host = (
            "https://gw/triton-css/cdp-proxy-api/opensearch/_bulk"
        )
        self.assertTrue(
            opensearch_bulk_url(host).endswith("/opensearch/_bulk?refresh=true")
        )
        self.assertEqual(
            normalize_opensearch_host(host),
            "https://gw/triton-css/cdp-proxy-api/opensearch",
        )


if __name__ == "__main__":
    unittest.main()