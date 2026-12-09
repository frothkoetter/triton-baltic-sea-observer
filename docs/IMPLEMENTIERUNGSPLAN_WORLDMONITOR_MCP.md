# World Monitor MCP — Triton integration

**Reference:** [World Monitor MCP overview](https://www.worldmonitor.app/docs/mcp-overview) · endpoint `https://worldmonitor.app/mcp`

## Role in Triton

| Layer | Responsibility |
|-------|----------------|
| **Trino / Iceberg** | Authoritative Baltic AIS, sanctions lists, pipelines, NBA, LiDAR metadata |
| **Semantica MCP** | Ontology, KG, business rules, `record_decision` |
| **World Monitor MCP** | External OSINT: country risk, global sanctions pressure, chokepoints, news/corroboration |

**Rule:** Ontology → SQL (Trino) → synthesize. World Monitor runs in **synthesize** (and hybrid golden paths), never replaces MMSI-level SQL.

## Phase 0 (docs & dev wiring)

- This document
- `.cursor/mcp.json.example` — `worldmonitor` URL for Cursor OAuth
- `WORLDMONITOR_API_KEY` in `triton-ui/.env.example` (CML Application secret, `wm_…`)

## Phase 1 (server bridge)

- `triton-ui/server/agent-worldmonitor-mcp.js` — Streamable HTTP JSON-RPC, file cache, quota-safe caps
- `GET /api/agents/worldmonitor/status`
- TTYD: `worldmonitor` block on `/api/agents/ttyd/ask` when hybrid golden examples match
- Golden examples: `gq_wm_sanctions_baltic_lage`, `gq_wm_chokepoint_pipeline_context`

## Configuration

| Variable | Purpose |
|----------|---------|
| `WORLDMONITOR_API_KEY` | Server-side `X-WorldMonitor-Key` (never expose to browser) |
| `WORLDMONITOR_MCP_URL` | Default `https://worldmonitor.app/mcp` |
| `WORLDMONITOR_CACHE_TTL_SEC` | File cache TTL (default 3600) |
| `WORLDMONITOR_MAX_CALLS_PER_ASK` | Per TTYD turn (default 2) |

## Classification

All WM payloads are **third-party OSINT**. Display with **NATO UNCLASSIFIED // TRAINING** and do not send Ranger identities or classified row exports to WM.

## Phase 2+ (planned)

- TTYD UI strip with tool citations
- Demo cache bundle under `server/data/wm-cache/`
- NBA COA enrich (async, cached `get_country_risk`)