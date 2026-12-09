# Vorschlag: Triton als MCP-Server (Daten- & Ontologie-APIs)

Stand: Dezember 2026 · Repo: **triton-baltic-sea-observer**

**Ziel:** Cursor, Claude, Grok, Factory und interne Agenten können **dieselben read-mostly Daten** wie die NATO-UI nutzen — ohne Browser, ohne TTYD-Orchestrierung. Triton bleibt **Source of Truth** für `iceberg.defense`; der MCP-Server ist eine **dünne Tool-Schicht** über bestehende Server-Module (`triton-ui/server/*`, `queries.js`, `agent-kg.js`).

**Referenz-Muster im Ökosystem:** [Semantica MCP](https://docs.getsemantica.ai/reference/mcp_server/) (Ontologie), [iceberg-mcp-server-trino](https://github.com/dipankarmazumdar/iceberg-mcp-server-trino) (Snapshots/SQL), [World Monitor MCP](https://www.worldmonitor.app/docs/mcp-overview) (Streamable HTTP + OAuth) — Triton MCP soll **ergänzen**, nicht ersetzen.

---

## 1. Abgrenzung (Scope)

### Sinnvoll als MCP-Tools

| Domäne | Begründung |
|--------|------------|
| Lagebild-KPIs, AIS, Tracks, Flotten | Agenten brauchen strukturierte Lage ohne UI |
| Analysen (Fleet, RUS, Sanctions, Violations, Buoys, Outliers) | Vorgefertigte Aggregat-SQL, bereits validiert |
| Infrastruktur (Häfen, Pipelines, Observation Areas) | Kontext für Pipeline-/Area-Fragen |
| NBA **Lesen** (Incidents, COA, Governance, Decision Record) | HITL-Kontext für Operator-Agenten |
| Ontologie / KG / JC3IEDM **Lesen** | Mapping SQL ↔ KDM ohne TTYD |
| Allowlisted **kg-sql** | Ein Tool pro Query-ID = sicherer als freies SQL |
| LiDAR/DAS **Metadaten** | Katalog + kleine Previews (begrenzt) |
| SITREP **Index** (nicht PDF-Binary) | Metadaten für UC1 |
| Health / Data mode / DQ | Betriebs- & Demo-Transparenz |
| Semantica graph-summary / search-graph | Falls nicht separater Semantica-MCP genutzt wird |

### Bewusst **nicht** im ersten MCP-Server

| Ausgeschlossen | Warum |
|----------------|--------|
| **`POST /api/agents/ttyd/ask`** | Multi-Agent-Pipeline, NL→SQL, Synthesizer — bleibt UI/eigener Agent-Flow |
| **`POST /api/agents/ttyd/e2e`**, `ttyd/resolve` | Golden-Example-Playground |
| **`POST /api/agents/chat`** | CrewAI/LLM-Bridge, hohe Kosten, unprompted writes |
| **`POST /api/nba/.../approve`** | HITL-Schreibaktion — nur mit separatem `mcp:write`-Tier + Audit |
| **`POST /api/query`** | Ad-hoc SQL — **kein** freies SQL; nur `kg-sql/:id/run` |
| Große Binaries | SITREP-PDF, volle LAS/HDF5 — stattdessen URI + optional presigned flow |
| S3-Keys / Trino-Passwörter in Tool-Args | Nur Server-seitige Env |

---

## 2. Zielarchitektur

```mermaid
flowchart TB
  subgraph clients [MCP Clients]
    Cursor[Cursor / Claude]
    Agent[Agent SDK / Factory]
  end

  subgraph triton_mcp [triton-mcp-server]
    MCP[MCP transport stdio oder HTTP]
    Router[Tool router + JSON schema]
    Auth[API key / OAuth optional]
  end

  subgraph existing [Bestehend triton-ui server]
    Q[queries.js + predefined handlers]
    KG[agent-kg.js]
    NBA[nba-*.js]
    Mode[data-mode.js]
    Val[sql-validator read-only]
  end

  subgraph data [Daten]
    Trino[(iceberg.defense)]
    Sample[live-snapshot / sample-data]
    Files[Ontology JSON / S3 bridges]
  end

  clients --> MCP
  MCP --> Router
  Router --> Q
  Router --> KG
  Router --> NBA
  Router --> Mode
  Q --> Trino
  Q --> Sample
  KG --> Files
```

**Implementierungsort (Vorschlag):** neues Paket `triton-mcp/` im Repo (Python FastMCP oder Node `@modelcontextprotocol/sdk`), das **importiert/refactored** gemeinsame Logik aus `triton-ui/server` — nicht HTTP-Loopback zur laufenden UI, um Doppel-Latenz zu vermeiden.

**Alternative (schneller MVP):** stdio-Server ruft `http://127.0.0.1:${API_PORT}` mit internem Service-Token — nur für CML-Session, nicht für Production.

---

## 3. Transport & Deployment

| Variante | Einsatz | Auth |
|----------|---------|------|
| **stdio** | Cursor lokal, `uvx triton-mcp` | Env: `TRINO_*`, `TRITON_MCP_API_KEY` optional |
| **Streamable HTTP** | CML Application neben UI, `https://…/mcp` | Bearer + PKCE (später) oder API-Key Header |
| **Sidecar im UI-Prozess** | Ein Node-Prozess, zwei Ports — optional Phase 3 | Gleiche Secrets wie Application |

Empfehlung **Phase 1:** **Python FastMCP** (konsistent mit NBA `mcp_snapshot_bundle.py`, Semantica, Ranger-MCP) mit **subprocess zu Node** nur wenn nötig; langfristig **shared query module** (extract `runPredefinedQuery(key, filters)` aus Express-Handlern).

---

## 4. Tool-Katalog (Vorschlag)

Naming: `triton_<domain>_<action>`. Jedes Tool: `outputSchema`, optional `jmespath` im Argument (wie World Monitor) für große Tabellen.

### 4.1 System & Datenmodus

| Tool | REST-Äquivalent | Parameter |
|------|-----------------|-----------|
| `triton_health` | `GET /api/health` | — |
| `triton_version` | `GET /api/version` | — |
| `triton_data_quality` | `GET /api/data-quality` | — |
| `triton_list_datasets` | `GET /api/datasets` | — |
| `triton_list_tables` | `GET /api/tables` | — |

### 4.2 Lagebild & Bewegung

| Tool | REST | Parameter |
|------|------|-----------|
| `triton_get_kpis` | `/api/kpis` | — |
| `triton_list_ais` | `/api/ais` | filter: flags, vessel_types, ship_names (wie UI) |
| `triton_get_position_tracks` | `/api/position-tracks` | `tracks` (ais:mmsi, deu_fleet:…), `hours` |
| `triton_list_fleet_positions` | `/api/fleet-positions` | `side`: deu \| rus |
| `triton_list_vessel_outliers` | `/api/vessel-outliers` | — |
| `triton_list_gps_jammer_events` | `/api/gps-jammer-events` | `hours` optional |
| `triton_socmint_feed` | `/api/socmint/feed` | — |
| `triton_weather_map_current` | `/api/nba/weather-map/current` | bbox optional |

### 4.3 Analysen (Aggregat)

| Tool | REST |
|------|------|
| `triton_analytics_fleet` | `/api/analyses/fleet` |
| `triton_analytics_fleet_messages` | `/api/analyses/fleet-analytics` |
| `triton_analytics_rus_fleet` | `/api/analyses/rus-fleet` |
| `triton_analytics_sanctions` | `/api/analyses/sanctions` |
| `triton_analytics_sanctioned` | `/api/analyses/sanctioned-analytics` |
| `triton_analytics_violations` | `/api/analyses/violations` |
| `triton_analytics_restricted` | `/api/analyses/restricted-analytics` |
| `triton_analytics_vessel_outliers` | `/api/analyses/vessel-outlier-analytics` |
| `triton_analytics_surveillance` | `/api/analyses/surveillance` |
| `triton_analytics_buoys` | `/api/analyses/buoy-analytics` |
| `triton_analytics_ais` | `/api/analyses/ais-analytics` |

### 4.4 Infrastruktur & Räume

| Tool | REST |
|------|------|
| `triton_list_observation_areas` | `/api/observation-areas` |
| `triton_ostsee_infrastructure` | `/api/ostsee-infrastructure` |
| `triton_proximity_alerts` | `/api/proximity-alerts` |

### 4.5 LiDAR / DAS / SITREP (metadaten-first)

| Tool | REST | Limits |
|------|------|--------|
| `triton_lidar_list_scans` | `/api/lidar/scans` | — |
| `triton_lidar_points_preview` | `/api/lidar/points` | `max_points`, `hadoop_file_url` |
| `triton_das_list_segments` | `/api/das-cable/segments` | — |
| `triton_das_preview_meta` | `/api/das-cable/preview` | kein WAV default |
| `triton_sitrep_list_reports` | `/api/sitrep/reports` | — |

### 4.6 NBA (read-only)

| Tool | REST |
|------|------|
| `triton_nba_list_incidents` | `/api/nba/incidents` |
| `triton_nba_coa_runs` | `/api/nba/incidents/{flowUuid}/coa-runs` |
| `triton_nba_governance_bundle` | `…/governance-bundle` |
| `triton_nba_decision_record` | `…/decision-record` |
| `triton_nba_semantica_record` | `…/semantica-record` |
| `triton_nba_rules_playbook` | `/api/nba/rules-playbook` |

### 4.7 Ontologie & Evidence (ohne TTYD)

| Tool | REST |
|------|------|
| `triton_ontology_map` | `/api/agents/ontology-map` |
| `triton_business_rules` | `/api/agents/business-rules` |
| `triton_kg_graph_slice` | `/api/agents/kg-graph` + query params |
| `triton_kg_sql_catalog` | `/api/agents/kg-sql` |
| `triton_kg_sql_run` | `POST /api/agents/kg-sql/:queryId/run` |
| `triton_jc3iedm_summary` | `/api/agents/jc3iedm/summary` |
| `triton_jc3iedm_search_classes` | `/api/agents/jc3iedm/classes?q=` |
| `triton_jc3iedm_physical_map` | `/api/agents/jc3iedm/physical-map` |
| `triton_semantica_graph_summary` | `/api/agents/semantica/graph-summary` |
| `triton_semantica_search_graph` | `/api/agents/semantica/search-graph` |
| `triton_nato_glossary` | `/api/agents/nato-glossary` |

**`describe_tool`-Äquivalent:** ein Meta-Tool `triton_describe_tool(name)` mit statischem Manifest aus OpenAPI-ähnlicher JSON im Repo (Versionierung mit UI).

---

## 5. MCP Resources (optional, read-only)

| URI template | Inhalt |
|--------------|--------|
| `triton://ontology/baltic` | `baltic_ontology.json` |
| `triton://mapping/trino` | `baltic_trino_mapping.json` |
| `triton://kg/triton-defense` | gekürzter `triton_defense_graph.json` |
| `triton://jc3iedm/index` | Klassen-Index (ohne 2.9k Volltext) |
| `triton://golden-examples/catalog` | `kdm_defense_classes.json` **nur IDs + description_de** (kein TTYD-Runner) |
| `triton://health/freshness` | `dataSource`, `liveSnapshot`, `warehouseProbeError` |

Resources ersetzen keine Tools bei großen Resultsets; sie sind für **Kontext-Prefetch** durch Agenten.

---

## 6. Prompts / Skills (kurz)

| Prompt | Zweck |
|--------|--------|
| `baltic_lagebild_brief` | Reihenfolge: kpis → ais sample → outliers → nba open |
| `sanctions_evidence_pack` | kg_sql_run `ttyd_sanctioned_latest_ais` + analytics_sanctions |
| `infrastructure_watch` | ostsee_infrastructure + observation_areas |

Keine Prompts, die implizit TTYD oder `approve` auslösen.

---

## 7. Sicherheit & Governance

| Thema | Vorschlag |
|-------|-----------|
| **Klassifikation** | Tool-Beschreibungen: *NATO UNCLASSIFIED // TRAINING*; LiDAR/DAS mit DCS-Hinweis |
| **Ranger / DCS** | MCP läuft mit **dieselbe Trino-Identität** wie UI-Application; keine Bypass-Tools |
| **Rate limits** | Default `limit`/`row_cap` pro Tool (25–300); AIS/Tracks strenger |
| **Audit** | Log: `tool`, `args_hash`, `row_count`, `dataSource`, `principal` |
| **Writes** | Phase 2+ optional: `triton_nba_approve` mit `mcp:write` + `flow_uuid` + `coa_id` + reason |
| **Secrets** | `TRITON_MCP_API_KEY` nur Gateway; Trino/S3 nur serverseitig |

---

## 8. Verhältnis zu bestehenden MCP-Servern

```text
Cursor session
├── iceberg-mcp-server-trino   → Snapshots, Tabellen-Gesundheit, ggf. SQL (defense)
├── semantica-triton           → record_decision, SHACL, KG-Writes
├── ranger-mcp / marketplace   → DCS Lab Bootstrap
└── triton-mcp (NEU)           → Showcase-Daten & Lagebild wie UI (kuratiert)
```

**Division of labour:**

- **Iceberg MCP:** Low-level Iceberg/Trino für Data Engineers.
- **Semantica MCP:** Ontologie-Lebenszyklus & Entscheidungsprovenienz.
- **Triton MCP:** **Produkt-API** der Baltic Observer Demo (semantisch benannte Tools, gleiche Filter wie UI).

TTYD bleibt: *Frage stellen → Mapper/SQL/Synthesizer in einem Call* — bewusst **nicht** als ein Mega-Tool exportieren (Halluzinations- und Kostenrisiko).

---

## 9. Umsetzungsphasen

| Phase | Lieferung | Aufwand (technisch) |
|-------|-----------|---------------------|
| **P0** | Dieses Dokument + `triton-mcp/README.md` + Tool-Manifest JSON (kein Code) | Klein |
| **P1** | stdio FastMCP: `health`, `kpis`, `ais`, `kg_sql_catalog` + `kg_sql_run`, `nba_list_incidents` | Mittel — 6 Tools, Node-Refactor minimal |
| **P2** | Vollständiger Lagebild+Analysen-Block; einheitliche Filter-Args; Tests gegen sample mode | Mittel |
| **P3** | LiDAR/DAS/SITREP meta; JC3IEDM search; Resources | Mittel |
| **P4** | HTTP transport hinter CML; API-Key; `.cursor/mcp.json.example` Eintrag `triton-baltic` | Größer (Auth, TLS) |
| **P5** | Optional write-Tools (NBA approve) + Semantica record_decision Proxy | Governance-Gate |

---

## 10. Technische Refactor-Empfehlung (vor P1)

1. **`triton-ui/server/api-handlers/`** — Express-Routen werden dünne Wrapper um `export async function getAis(filters, ctx)`.
2. **`QueryContext`** — `{ dataMode, trinoUser, sampleBundle }` aus `data-mode.js`.
3. **`triton-mcp/src/tools/*.py`** — ruft gemeinsame JS via `node -e` oder migriert SQL nach `cdw-analyse/` shared lib.

Ohne Schritt 1 droht doppelte Pflege von SQL und Sample-Fallback.

---

## 11. Erfolgskriterien

- Cursor-Agent listet `triton_kg_sql_run("ttyd_sanctioned_latest_ais")` und erhält **dieselben Spalten** wie UI-Evidence-Button.
- Demo ohne Trino: alle P1-Tools liefern `source: sample-snapshot` konsistent zu `/api/health`.
- Kein Tool akzeptiert Rohtext-SQL.
- TTYD-Tab bleibt unverändert; kein MCP-Tool heißt `ttyd_ask`.

---

## 12. Nächster Schritt

Nach Freigabe: **P0+P1** als PR — Paket `triton-mcp/`, Manifest, sechs Tools, Eintrag in `.cursor/mcp.json.example`, Smoke-Test mit `npx @modelcontextprotocol/inspector` (stdio).

Verwandte Docs: [`UI_OVERVIEW.md`](../triton-ui/docs/UI_OVERVIEW.md), [`AGENT_SEMANTICA_KG.md`](./AGENT_SEMANTICA_KG.md), [`IMPLEMENTIERUNGSPLAN_ONTOLOGY_AGENTIC_TTYD.md`](./IMPLEMENTIERUNGSPLAN_ONTOLOGY_AGENTIC_TTYD.md), [`MCP_CURSOR_SETUP.md`](../cai-workbench/next-best-action/docs/MCP_CURSOR_SETUP.md).