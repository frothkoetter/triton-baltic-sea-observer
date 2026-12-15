#!/usr/bin/env bash
# Cloudera AI Workbench — Application entrypoint (Option 2).
# Registers with project Application on port LOCAL_PORT (default 5601).
#
# Application settings in CAI UI:
#   Name: opensearch-dashboards
#   Subdomain: opensearch-dashboards (or auto)
#   Port: 5601  (must match LOCAL_PORT)
#   Command: /home/cdsw/nifi-flow/example-clients/python-client-kerberos/run-dashboard-cai-app.sh
#
# Secrets/env on the project/session (not in git):
#   SSH_IDENTITY, SSH_USER, SSH_JUMP_HOST, DASHBOARD_HOST, OPENSEARCH_INSECURE=1
set -euo pipefail
DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
export LOCAL_BIND="${LOCAL_BIND:-0.0.0.0}"
export LOCAL_PORT="${LOCAL_PORT:-5601}"
exec python3 "$DIR/dashboard_tunnel_smoke.py" --keep-alive --bind-host "$LOCAL_BIND" --local-port "$LOCAL_PORT"