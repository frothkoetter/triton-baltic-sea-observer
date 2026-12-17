"""Optional live regression against CSS OpenSearch (VPN / CDF host only).

Set EMBEDPUT_LIVE_REGRESSION=1 and Kerberos + OPENSEARCH_HOST — see
scripts/embedput_live_regression.py.
"""

from __future__ import annotations

import os
import unittest

_LIVE = os.environ.get("EMBEDPUT_LIVE_REGRESSION", "").strip() == "1"


@unittest.skipUnless(_LIVE, "set EMBEDPUT_LIVE_REGRESSION=1 for live CSS checks")
class TestEmbedPutLiveRegression(unittest.TestCase):
    def test_kerberos_9200_bulk_3072(self) -> None:
        # Script lives outside upload/; import via path hack for unittest discover.
        import sys
        from pathlib import Path

        scripts = Path(__file__).resolve().parents[1] / "scripts"
        if str(scripts) not in sys.path:
            sys.path.insert(0, str(scripts))
        from embedput_live_regression import run_kerberos_9200_regression

        summary = run_kerberos_9200_regression()
        self.assertEqual(summary["http_status"], 200)
        self.assertIn(":9200", summary["url"])
        self.assertGreaterEqual(summary["bytes"], 20_000)
        self.assertEqual(summary["vector_dim"], 3072)


if __name__ == "__main__":
    unittest.main()