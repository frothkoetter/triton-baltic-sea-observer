#!/usr/bin/env bash
# Load CML project/application env (gitignored local file) and run Ranger Knox probe.
# Usage: bash scripts/cml/probe_ranger_from_env.sh [env-file] [trino_user]
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
ENV_FILE="${1:-$ROOT/scripts/cml/triton-project.env.local}"
USER_NAME="${2:-}"

if [[ ! -f "$ENV_FILE" ]]; then
  echo "Env file not found: $ENV_FILE" >&2
  echo "Copy scripts/cml/triton-project.env.example → triton-project.env.local" >&2
  exit 1
fi

# shellcheck disable=SC1090
set -a
source "$ENV_FILE"
set +a

if [[ -z "$USER_NAME" ]]; then
  USER_NAME="${TRINO_USER:-${DCS_RANGER_USER:-}}"
fi

exec bash "$ROOT/scripts/cml/probe_ranger_gateway.sh" "$USER_NAME"