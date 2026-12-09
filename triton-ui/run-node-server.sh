#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "$0")" && pwd)"
cd "$ROOT"
# shellcheck source=scripts/lib/resolve-node.sh
source "$ROOT/scripts/lib/resolve-node.sh"

if [[ -z "${CDSW_APP_PORT:-}" && -z "${CDSW_READONLY_PORT:-}" ]]; then
  PORT="${API_PORT:-8090}"
else
  PORT="${CDSW_APP_PORT:-$CDSW_READONLY_PORT}"
fi
export CDSW_APP_PORT="$PORT"
export API_PORT="$PORT"
export NODE_ENV="${NODE_ENV:-production}"

if ! NODE_BIN="$(triton_resolve_node "$ROOT")"; then
  echo "FATAL: node not found. In a Session run: cd $ROOT && bash cdsw-build.sh" >&2
  echo "  checked: .node-bin .node-runtime .nvm PATH=$PATH" >&2
  ls -la "$ROOT/.node-runtime/bin" 2>&1 || true
  ls -la "$NVM_DIR" 2>&1 | head -5 || true
  exit 1
fi

if [[ ! -f "$ROOT/dist/index.html" ]]; then
  echo "dist/ missing — run: bash cdsw-build.sh" >&2
  exit 1
fi

if ! grep -rq "das-spectrogram-canvas" "$ROOT/dist/assets/"*.js 2>/dev/null; then
  echo "WARN: dist/ is an old bundle (no DAS spectrogram/audio). Run: bash cdsw-build.sh" >&2
  echo "      Or: git pull origin main (dist/ is committed on main from 0.2.3+)" >&2
fi

echo "Node $("$NODE_BIN" -v) starting on CDSW port ${PORT} (bin=$NODE_BIN)"
exec "$NODE_BIN" "$ROOT/server/index.js"