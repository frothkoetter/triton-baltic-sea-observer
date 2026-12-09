# shellcheck shell=bash
# Resolve Node binary for triton-ui wrapper scripts (CML + local laptop).
# Usage: source this file, then NODE="$(triton_resolve_node "$ROOT")" || exit 1

triton_resolve_node() {
  local root="$1"
  if [[ -z "$root" ]]; then
    echo "triton_resolve_node: root directory required" >&2
    return 1
  fi

  local bin=""

  if [[ -f "$root/.node-bin" ]]; then
    local saved
    saved="$(tr -d '\r\n' < "$root/.node-bin")"
    if [[ -n "$saved" && -x "$saved" ]]; then
      echo "$saved"
      return 0
    fi
  fi

  if [[ -x "$root/.node-runtime/bin/node" ]]; then
    echo "$root/.node-runtime/bin/node"
    return 0
  fi

  # Prefer PATH (Homebrew / system node) on developer laptops.
  bin="$(command -v node 2>/dev/null || true)"
  if [[ -n "$bin" && -x "$bin" ]]; then
    echo "$bin"
    return 0
  fi

  # CML / project-local nvm (only when shipped under triton-ui/.nvm).
  if [[ -s "$root/.nvm/nvm.sh" ]]; then
  # shellcheck source=/dev/null
    export NVM_DIR="$root/.nvm"
    # shellcheck source=/dev/null
    source "$NVM_DIR/nvm.sh"
    nvm use 20 >/dev/null 2>&1 || nvm use default >/dev/null 2>&1 || true
    bin="$(command -v node 2>/dev/null || true)"
    if [[ -n "$bin" && -x "$bin" ]]; then
      echo "$bin"
      return 0
    fi
  fi

  echo "ERROR: node not found under $root (.node-bin, .node-runtime, PATH, .nvm)" >&2
  echo "  Local: install Node 20+ or run: node scripts/capture-live-snapshot.mjs" >&2
  echo "  CML: bash cdsw-build.sh" >&2
  return 1
}