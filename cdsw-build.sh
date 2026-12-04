#!/usr/bin/env bash
# Cloudera AI model/experiment builds run /home/cdsw/cdsw-build.sh (project root).
# Per-component scripts live under cai-workbench/*; this hook installs both classifier deps.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")" && pwd)"
for d in cai-workbench/lidar-vessel-classifier cai-workbench/das-cable-classifier; do
  if [[ -f "$ROOT/$d/cdsw-build.sh" ]]; then
    echo "=== ${d} ==="
    bash "$ROOT/$d/cdsw-build.sh"
  fi
done