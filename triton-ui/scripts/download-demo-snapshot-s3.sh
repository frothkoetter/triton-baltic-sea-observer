#!/usr/bin/env bash
# Download S3 bytes referenced by live-snapshot JSON (LiDAR, DAS, SITREP PDFs).
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
# shellcheck source=scripts/lib/resolve-node.sh
source "$ROOT/scripts/lib/resolve-node.sh"

if ! command -v aws >/dev/null 2>&1; then
  echo "aws CLI not found (required)." >&2
  exit 1
fi

NODE="$(triton_resolve_node "$ROOT")"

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