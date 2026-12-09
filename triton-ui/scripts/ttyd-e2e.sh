#!/usr/bin/env bash
# CML Session: Node is not on PATH — use same resolution as run-node-server.sh / cdsw-build.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
# shellcheck source=scripts/lib/resolve-node.sh
source "$ROOT/scripts/lib/resolve-node.sh"
NODE="$(triton_resolve_node "$ROOT")"
[[ -f scripts/ttyd-e2e.mjs ]] || { echo "Missing scripts/ttyd-e2e.mjs — git pull main" >&2; exit 1; }
[[ -f .env.trino.local ]] 2>/dev/null && set -a && source ../cdw-analyse/.env.trino.local 2>/dev/null || true
set -a
[[ -f ../cdw-analyse/.env.trino.local ]] && source ../cdw-analyse/.env.trino.local
[[ -f .env.trino.local ]] && source .env.trino.local
set +a
export TRINO_SCHEMA="${TRINO_SCHEMA:-defense}"
export TRINO_CONNECT_SCHEMA="${TRINO_CONNECT_SCHEMA:-defense}"
export LAGEBILD_DATA_ENGINE="${LAGEBILD_DATA_ENGINE:-auto}"

exec "$NODE" scripts/ttyd-e2e.mjs "$@"