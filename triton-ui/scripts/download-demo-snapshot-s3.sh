#!/usr/bin/env bash
# Download S3 bytes referenced by live-snapshot JSON (LiDAR, DAS, SITREP PDFs).
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
export NVM_DIR="${NVM_DIR:-$ROOT/.nvm}"

resolve_node() {
  if [[ -f "$ROOT/.node-bin" ]]; then
    local saved
    saved="$(tr -d '\n' < "$ROOT/.node-bin")"
    [[ -x "$saved" ]] && echo "$saved" && return
  fi
  if [[ -x "$ROOT/.node-runtime/bin/node" ]]; then
    echo "$ROOT/.node-runtime/bin/node"
    return
  fi
  if [[ -s "$NVM_DIR/nvm.sh" ]]; then
    # shellcheck source=/dev/null
    source "$NVM_DIR/nvm.sh"
    nvm use 20 2>/dev/null || nvm use default 2>/dev/null || true
    command -v node && return
  fi
  command -v node
}

if ! command -v aws >/dev/null 2>&1; then
  echo "aws CLI not found (required)." >&2
  exit 1
fi

NODE="$(resolve_node)"

# Trino + S3 prefixes (SITREP_S3_PREFIX, S3_WORKLOAD_*, …) from common CML paths.
set -a
for envf in "../cdw-analyse/.env.trino.local" "../.env.local" ".env.local"; do
  if [[ -f "$envf" ]]; then
    # shellcheck disable=SC1090
    source "$envf"
  fi
done
set +a

exec "$NODE" scripts/download-demo-snapshot-s3.mjs "$@"