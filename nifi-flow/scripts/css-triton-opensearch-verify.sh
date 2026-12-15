#!/usr/bin/env bash
# Verify OpenSearch access on TRITON CSS from *inside* the cluster (e.g. SSH to master).
# Prereq: kinit -kt my.keytab frothkoetter@SE-SANDB.A465-9Q4K.CLOUDERA.SITE
#
# Usage:
#   export OPENSEARCH_HOST=triton-css-master0.se-sandb.a465-9q4k.cloudera.site
#   bash css-triton-opensearch-verify.sh
#
# Optional admin role patch (PDF Kerberos §7) — requires admin:admin:
#   PATCH_RANGER_ROLE=1 OPENSEARCH_ADMIN_USER=admin OPENSEARCH_ADMIN_PASSWORD=… bash …

set -euo pipefail

OPENSEARCH_HOST="${OPENSEARCH_HOST:-triton-css-master0.se-sandb.a465-9q4k.cloudera.site}"
OPENSEARCH_URL="https://${OPENSEARCH_HOST}:9200"
# Set CURL_EXTRA="" and add --cacert when you have cm-auto-global_cacerts.pem
CURL_EXTRA="${CURL_EXTRA:--k}"

echo "Kerberos ticket:"
klist || { echo "Run kinit first." >&2; exit 1; }

if [[ "${PATCH_RANGER_ROLE:-}" == "1" ]]; then
  AU="${OPENSEARCH_ADMIN_USER:-admin}"
  AP="${OPENSEARCH_ADMIN_PASSWORD:?set OPENSEARCH_ADMIN_PASSWORD}"
  echo "PATCH ranger_authorized_role (admin)…"
  curl $CURL_EXTRA -u "${AU}:${AP}" -X PATCH \
    "${OPENSEARCH_URL}/_plugins/_security/api/roles/ranger_authorized_role" \
    -H 'Content-Type: application/json' \
    -d '[{"op":"add","path":"/cluster_permissions","value":["cluster:monitor/main","cluster:monitor/health"]}]'
  echo
fi

echo "GET / (negotiate)…"
curl $CURL_EXTRA --negotiate -u : "${OPENSEARCH_URL}/"
echo

echo "authinfo (negotiate)…"
curl $CURL_EXTRA --negotiate -u : \
  "${OPENSEARCH_URL}/_plugins/_security/authinfo?pretty"
echo

echo "cluster health (negotiate)…"
curl $CURL_EXTRA --negotiate -u : \
  "${OPENSEARCH_URL}/_cluster/health?pretty"
echo