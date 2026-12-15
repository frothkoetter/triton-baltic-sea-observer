#!/usr/bin/env bash
# CDSW sets PIP_USER=1; venv installs must use --no-user (see README).
set -euo pipefail
cd "$(dirname "$0")"
export PIP_USER=0
python3 -m pip install --no-user -r requirements.txt