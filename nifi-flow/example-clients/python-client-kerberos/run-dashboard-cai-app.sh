#!/usr/bin/env bash
# Wrapper for CAI Application "Script" field (bash entrypoint).
set -euo pipefail
DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
exec python3 "$DIR/cai_dashboard_application.py"