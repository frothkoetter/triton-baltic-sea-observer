#!/usr/bin/env bash
# Example: deploy standalone TTYD RAG ingest (separate from proj_triton_showcase).
# Replace CRNs, paths, and NiFi version to match your CDF project.
set -euo pipefail
REPO_ROOT="$(cd "$(dirname "$0")/.." && pwd)"

cdp df create-deployment \
  --service-crn 'CHANGEME_DF_SERVICE_CRN' \
  --flow-version-crn 'CHANGEME_FLOW_CRN:proj_triton_nato_rag/v.1' \
  --deployment-name 'proj_triton_nato_rag' \
  --project-crn 'CHANGEME_DF_PROJECT_CRN' \
  --cfm-nifi-version '2.6.0.4.12.0.2-1' \
  --no-auto-start-flow \
  --cluster-size 'name=EXTRA_SMALL' \
  --static-node-count 1 \
  --no-auto-scaling-enabled \
  --custom-python-configuration "file://${REPO_ROOT}/nifi-flow/triton-custom-python-config.json" \
  --parameter-groups "file://${REPO_ROOT}/nifi-flow/triton-parameter-groups.json" \
  --parameter-groups "file://${REPO_ROOT}/nifi-flow/nato-rag-parameter-groups.json"