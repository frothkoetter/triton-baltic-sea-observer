#!/usr/bin/env bash
# Run before deploying upload/ to CDF NiFi Python extensions.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
export PYTHONPATH=tests:upload
python3 -m unittest \
  tests.test_nifi2_cdf_upload_gate \
  tests.test_put_opensearch_vector_azure_manifest \
  tests.test_put_css_vector \
  tests.test_embed_put_kerberos_live_test_manifest \
  tests.test_triton_tls_ca \
  tests.test_put_opensearch_vector_azure_tls \
  -q
echo "OK: CDF upload gate passed"