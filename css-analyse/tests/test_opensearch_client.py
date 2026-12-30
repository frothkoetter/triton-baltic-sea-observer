"""OpenSearch env alias sync (no cluster)."""
import os
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from opensearch_client import (
    build_opensearch_client,
    sync_opensearch_env_aliases,
)


class OpenSearchEnvTest(unittest.TestCase):
    def test_sync_knox_url_to_opensearch_url(self):
        prev = {k: os.environ.get(k) for k in os.environ if k.startswith("OPENSEARCH")}
        try:
            for k in list(prev):
                if k.startswith("OPENSEARCH"):
                    os.environ.pop(k, None)
            os.environ["OPENSEARCH_KNOX_URL"] = "https://gw/cdp-proxy-api/opensearch/"
            os.environ["OPENSEARCH_KNOX_USER"] = "u"
            os.environ["OPENSEARCH_KNOX_PASSWORD"] = "p"
            os.environ["OPENSEARCH_KNOX_AUTH"] = "basic"
            sync_opensearch_env_aliases()
            self.assertTrue(os.environ["OPENSEARCH_URL"].startswith("https://"))
            self.assertEqual(os.environ["OPENSEARCH_USER"], "u")
            self.assertEqual(os.environ["OPENSEARCH_AUTH"], "basic")
        finally:
            for k in list(os.environ):
                if k.startswith("OPENSEARCH"):
                    os.environ.pop(k, None)
            for k, v in prev.items():
                if v is not None:
                    os.environ[k] = v

    def test_sync_knox_skipped_when_opensearch_host_set(self):
        prev = {k: os.environ.get(k) for k in os.environ if k.startswith("OPENSEARCH")}
        try:
            for k in list(prev):
                if k.startswith("OPENSEARCH"):
                    os.environ.pop(k, None)
            os.environ["OPENSEARCH_HOST"] = "css-master0.example"
            os.environ["OPENSEARCH_KNOX_URL"] = "https://gw/cdp-proxy-api/opensearch/"
            os.environ["OPENSEARCH_KNOX_USER"] = "u"
            os.environ["OPENSEARCH_KNOX_PASSWORD"] = "p"
            os.environ["OPENSEARCH_KNOX_AUTH"] = "basic"
            sync_opensearch_env_aliases()
            self.assertEqual(os.environ["OPENSEARCH_HOST"], "css-master0.example")
            self.assertNotIn("OPENSEARCH_URL", os.environ)
            self.assertNotIn("OPENSEARCH_USER", os.environ)
            self.assertNotIn("OPENSEARCH_AUTH", os.environ)
        finally:
            for k in list(os.environ):
                if k.startswith("OPENSEARCH"):
                    os.environ.pop(k, None)
            for k, v in prev.items():
                if v is not None:
                    os.environ[k] = v

    def test_build_client_rejects_knox_url_without_credentials(self):
        prev = {k: os.environ.get(k) for k in os.environ if k.startswith("OPENSEARCH")}
        try:
            for k in list(prev):
                if k.startswith("OPENSEARCH"):
                    os.environ.pop(k, None)
            os.environ["OPENSEARCH_URL"] = "https://gw/cdp-proxy-api/opensearch/"
            with self.assertRaises(RuntimeError):
                build_opensearch_client()
        finally:
            for k in list(os.environ):
                if k.startswith("OPENSEARCH"):
                    os.environ.pop(k, None)
            for k, v in prev.items():
                if v is not None:
                    os.environ[k] = v

    def test_build_client_rejects_empty_host(self):
        prev = {k: os.environ.get(k) for k in os.environ if k.startswith("OPENSEARCH")}
        try:
            for k in list(prev):
                if k.startswith("OPENSEARCH"):
                    os.environ.pop(k, None)
            with self.assertRaises(RuntimeError):
                build_opensearch_client()
        finally:
            for k in list(os.environ):
                if k.startswith("OPENSEARCH"):
                    os.environ.pop(k, None)
            for k, v in prev.items():
                if v is not None:
                    os.environ[k] = v


if __name__ == "__main__":
    unittest.main()