#!/usr/bin/env bash
# Create triton_ttyd_nato_rag (3072-d Lucene k-NN) on CSS — Kerberos SPNEGO.
# No jq required. Run after kinit on master/VPC (CDSW, edge node).
set -euo pipefail

DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
TEMPLATE="${DIR}/triton_ttyd_nato_rag_index_openai_3072.json"

: "${OPENSEARCH_HOST:?set OPENSEARCH_HOST (e.g. triton-css-master0....cloudera.site)}"
INDEX="${INDEX:-triton_ttyd_nato_rag}"
PORT="${OPENSEARCH_PORT:-9200}"

BODY="$(python3 - "$TEMPLATE" <<'PY'
import json
import sys
from pathlib import Path


def drop_doc(obj):
    if isinstance(obj, dict):
        return {k: drop_doc(v) for k, v in obj.items() if k != "doc"}
    if isinstance(obj, list):
        return [drop_doc(x) for x in obj]
    return obj


d = json.loads(Path(sys.argv[1]).read_text())
print(
    json.dumps(
        {"settings": d["settings"], "mappings": drop_doc(d["mappings"])}
    )
)
PY
)"

CURL=(curl -sS --negotiate -u : -H "Content-Type: application/json")
if [[ -n "${CA_CERTIFICATE_PATH:-}" ]]; then
  CURL+=(--cacert "$CA_CERTIFICATE_PATH")
elif [[ -n "${CA:-}" ]]; then
  CURL+=(--cacert "$CA")
elif [[ "${OPENSEARCH_INSECURE:-}" == "1" ]]; then
  CURL+=(-k)
else
  echo "Set CA_CERTIFICATE_PATH or CA, or OPENSEARCH_INSECURE=1 (dev only)" >&2
  exit 1
fi

URL="https://${OPENSEARCH_HOST}:${PORT}/${INDEX}"
echo "PUT ${URL}"
"${CURL[@]}" -X PUT "$URL" -d "$BODY"
echo