#!/usr/bin/env bash
# Probe Ranger REST via Knox from the CML Application shell (same env as triton-ui).
set -euo pipefail

USER_NAME="${1:-${TRINO_USER:-${DCS_RANGER_USER:-}}}"
if [[ -z "${USER_NAME}" ]]; then
  echo "Usage: probe_ranger_gateway.sh [trino_user]" >&2
  echo "Set TRINO_USER or pass username." >&2
  exit 1
fi

BASE="${RANGER_GATEWAY_URL:-${RANGER_REST_URL:-}}"
if [[ -z "${BASE}" ]]; then
  echo "RANGER_GATEWAY_URL not set" >&2
  exit 1
fi
BASE="${BASE%/}"
if [[ "${BASE}" == */ranger ]]; then BASE="${BASE}/service"; fi

URL="${BASE}/public/v2/api/roles/user/$(python3 -c "import urllib.parse; print(urllib.parse.quote('${USER_NAME}'))")"
TIMEOUT="${RANGER_HTTP_TIMEOUT_MS:-120}"

echo "GET ${URL}"
echo "curl timeout: ${TIMEOUT}s"
set +e
curl -v -m "${TIMEOUT}" -u "${RANGER_USER:?RANGER_USER not set}:${RANGER_PASS:-${RANGER_PASSWORD:-}}" "${URL}"
code=$?
set -e
if [[ "$code" -eq 28 ]]; then
  echo "" >&2
  echo "Diagnose: TCP-Verbindung zum Gateway-Timeout (Egress CML → Datalake)." >&2
  echo "RANGER_HTTP_TIMEOUT_MS erhöhen hilft hier nicht — Netzwerk/Firewall prüfen." >&2
fi
exit "$code"