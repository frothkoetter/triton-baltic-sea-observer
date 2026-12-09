#!/usr/bin/env bash
# Capture live Trino rows for demo mode (CML or local laptop with Trino env).
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
# shellcheck source=scripts/lib/resolve-node.sh
source "$ROOT/scripts/lib/resolve-node.sh"
NODE="$(triton_resolve_node "$ROOT")"

[[ -f ../cdw-analyse/.env.trino.local ]] && set -a && source ../cdw-analyse/.env.trino.local && set +a
exec "$NODE" scripts/capture-live-snapshot.mjs "$@"