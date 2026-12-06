"""Trino env parsing (TRINO_JDBC_URL / TRINO_SERVER)."""

from __future__ import annotations

import os
import unittest

from trino_endpoint import apply_all_trino_env, parse_jdbc_trino_url


class TestTrinoEndpoint(unittest.TestCase):
    def setUp(self) -> None:
        self._saved = os.environ.copy()

    def tearDown(self) -> None:
        os.environ.clear()
        os.environ.update(self._saved)

    def test_parse_jdbc_normalizes_cdw_triton_host(self) -> None:
        host, port, cat, sch = parse_jdbc_trino_url(
            "jdbc:trino://cdw-triton.dw-triton-cdp-env.example:443/iceberg/defense"
        )
        self.assertTrue(host.startswith("triton-trino."))
        self.assertEqual(port, "443")
        self.assertEqual(cat, "iceberg")
        self.assertEqual(sch, "defense")

    def test_trino_server_jdbc_url_no_crash(self) -> None:
        os.environ.clear()
        os.environ["TRINO_SERVER"] = (
            "jdbc:trino://cdw-triton.dw-triton-cdp-env.a465-9q4k.cloudera.site:443"
        )
        os.environ["TRINO_JDBC_URL"] = (
            "jdbc:trino://cdw-triton.dw-triton-cdp-env.a465-9q4k.cloudera.site:443/iceberg/defense"
        )
        apply_all_trino_env()
        self.assertIn("triton-trino.", os.environ["TRINO_HOST"])
        self.assertEqual(os.environ.get("TRINO_PORT"), "443")

    def test_https_trino_server(self) -> None:
        os.environ.clear()
        os.environ["TRINO_SERVER"] = "https://triton-trino.example.cloudera.site:443"
        apply_all_trino_env()
        self.assertEqual(os.environ["TRINO_HOST"], "triton-trino.example.cloudera.site")
        self.assertEqual(os.environ.get("TRINO_PORT"), "443")


if __name__ == "__main__":
    unittest.main()