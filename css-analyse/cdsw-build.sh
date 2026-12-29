#!/usr/bin/env bash
# Once per CML project session — installs css-analyse ingest deps (sentence-transformers, trino, opensearch-py).
set -euo pipefail
ROOT="$(cd "$(dirname "$0")" && pwd)"
cd "$ROOT"
if python3 -c "import torch" 2>/dev/null; then
  pip install -r requirements.txt
else
  echo "Installing CPU torch first (large download)…" >&2
  pip install 'torch>=2.2.0,<3' --index-url https://download.pytorch.org/whl/cpu
  pip install -r requirements.txt
fi