# Triton NATO UI — data & main views

The app is a single-page application (`#hash` routes) backed by **Express** (`server/index.js`) and warehouse bridges (**Trino** preferred, **Impala** fallback, **embedded sample** when offline). Status bar: **DATA FEED OK** vs **SAMPLE DATA** (`GET /api/health`), plus **Data Quality** score from CML contract artifacts (`GET /api/data-quality`).

![Main views overview](./images/ui-main-views-overview.svg)

## Navigation map

| Zone (hash) | Label | Primary purpose |
|-------------|-------|-----------------|
| *(default)* | **Lagebild** | Operational map + KPIs + 24h tracks |
| `#analysen` | **Analysen** | Aggregated analytics (fleet, buoys, RUS, AIS, sanctions, restricted) |
| `#lidar` | **LiDAR** | Scan catalog + point-cloud preview (S3 LAS/LAZ) |
| `#das` | **Acoustic Sensors** | Segment catalog + map; **Label** = `threat_class` (GT) or `predicted_threat_type` (CML); spectrogram/audio (S3 HDF5 or demo) — [`docs/DAS_NIFI_AND_UI_FORMAT.md`](../../docs/DAS_NIFI_AND_UI_FORMAT.md) |
| `#sitrep` | **SITREP** | UC1 NATO PDF/text from S3 (`LAGEBILD_S3_PREFIX`); includes **SOCMINT** (`SocialMedia` lagebild rows) + dedicated IE section |
| `#agents` | **Agenten** | CrewAI chat apps + Semantica ontology (`#sql` redirects here) |
| `#nba` | **NBA HITL** | Next Best Action incidents, COA matrix, decision recorder |

Shared **Filter Rail** (multi-select: AIS flag, vessel type, ship name; **DEU / RUS fleet** units) applies to **Lagebild** map, 24h tracks, and **Analysen** AIS panels.

---

## Agenten console

| Endpoint | Purpose |
|----------|---------|
| `GET /api/agents/apps` | Lage-Analyst, COA-Berater, Semantica-Kurator |
| `GET /api/agents/ontology` | `baltic_ontology.json` concepts + rulebook refs |
| `GET /api/agents/kg-graph` | Full Semantica KG; optional `?q=`, `?center=`, `?depth=`, `?limit=` for subgraph |
| `GET /api/agents/kg-graph/node/:id` | Inspector metadata + related kg-sql catalog entries |
| `GET /api/agents/kg-graph/edge/:id` | Edge relation + mapping source hint |
| `GET /api/agents/kg-sql` | Allowlisted evidence query catalog |
| `POST /api/agents/kg-sql/:id/run` | Run one curated SELECT (Trino or sample) |
| `POST /api/agents/chat` | `{ app_id, messages[] }` → Python `chat_bridge.py` (CrewAI / LLM / offline) |
| `GET /api/agents/business-rules` | NATO business rules + `baltic_trino_mapping.json` entity map |
| `GET /api/agents/ttyd` | Golden examples + TTYD catalog |
| `POST /api/agents/ttyd/ask` | 3-agent pipeline (mapper → SQL → synthesizer); `rag_citations` when RAG enabled |
| `GET /api/agents/ttyd/rag/search` | NATO/STANAG chunk retrieval (`q`, `limit`, `source_id`) |
| `GET /api/agents/ttyd/rag/status` | RAG corpus stats + pgvector/embedding env flags |

Ontology path: `cai-workbench/next-best-action/data/baltic_ontology.json`. Override with `TRITON_ONTOLOGY_PATH`. KG/SQL: [`docs/AGENT_SEMANTICA_KG.md`](../../docs/AGENT_SEMANTICA_KG.md). RAG ingest: NiFi → pgvector ([`nifi-processors/docs/NATO_RAG_NIFI.md`](../../nifi-processors/docs/NATO_RAG_NIFI.md)); runtime env: [`server/README_TTYD_RAG.md`](../server/README_TTYD_RAG.md).

---

## 1 · Lagebild (main situation picture)

**Goal:** One Baltic operations picture — who is where, what is anomalous, where infrastructure and restricted areas are, and where NBA cases sit.

### Header KPIs (`GET /api/kpis`)

| KPI | Warehouse | Meaning |
|-----|-----------|---------|
| Data Quality | `GET /api/data-quality` | UC1/UC2 contract score (%); CML `data-contract-dq/artifacts/latest_*.json` or demo bundle |
| Maritime Lageberichte gesamt | `maritime_surveillance_reports` | STANAG situation reports (SITREP, POSREP, **SOCINT/INTREP**, …) |
| Outliers | `vessel_outliers` (24h, severity ≥ 70) | High AIS anomalies (`/api/kpis` field `alerts`) |
| NBA Incidents | `nba_incidents` | NBA case count (`GET /api/nba/incidents`; tile opens **#nba**) |

### Map layers (toggles)

| Layer | API / table | Content |
|-------|-------------|---------|
| AIS Live | `/api/ais` | Latest AIS positions (`ships` / live AIS view) |
| DEU / RUS Fleet | `/api/fleet-positions` | `german_navy_fleet` + `rus_fleet` positions |
| AIS Outliers | `/api/vessel-outliers` | `vessel_outliers` (Trino detection job) |
| GPS jammer | `/api/gps-jammer-events` | `gps_jammer_events` (NiFi GpsJammer) · fallback `lagebild` `GPS_Jammer` |
| SOCMINT | `/api/socmint/feed` | `social_media_messages`, `threat_hot_tiles`, `socmint_tile_sketches`, `gps_jammer_events` (overlay) · Bing zoom-11 tiles **coastal/maritime only** (no inland grid) |
| DWD ICON weather | `/api/nba/weather-map/current` | Cloud/wind grid on Lagebild (`DwdIconWeatherOverlay`) · lat/lon cells filtered **coastal/maritime** (same band as SOCMINT, `SOCMINT_COAST_BAND_KM`) · **Server-Cache** default 15 min (`NBA_WEATHER_MAP_CACHE_TTL_SEC`) · **Client-Refresh** while layer on (same interval); `?refresh=1` bypasses cache |
| Route tracks 24h · Zeitachse | `/api/position-tracks?tracks=ais:{mmsi},deu_fleet:{mmsi}` | Klick auf AIS / Blue / Red (max. 5): pro Objekt MMSI-Abfrage, ohne Filter-Rail-Namen-Join; Zeitregler |
| AIS Outliers (Analysen) | `/api/analyses/vessel-outlier-analytics` | `vessel_outliers` 24h — KPI, Typ/Severity, hourly, Tabelle |
| Restricted Areas | `/api/observation-areas` | Tier-A `observation_areas` (EMODnet military) |
| Pipelines & Cables | `/api/ostsee-infrastructure` | `ostsee_infrastruktur`, `ostsee_pipelines` |
| NBA incidents | `/api/nba/incidents` | Markers → click opens **#nba** for `flow_uuid` |
| Sanctions overlay | AIS join | Sanctioned flag on tracks |

### Below the map

- **Position tracks** mini-map (when enabled): same track bundle as layer above.

**Integration:** Feeds UC1 situation-awareness indirectly (same `defense` schema); SITREP escalation can spawn NBA (`sitrep_escalation`).

---

## 2 · Analysen — Buoys tab

**Goal:** MAD/buoy sensor analytics for dark-vessel and classification workflows.

| Panel | API | Source tables |
|-------|-----|----------------|
| Map | `/api/analyses/buoy-analytics` | `buoy_data` (+ aggregations) |
| KPI / time series / scatter | same payload | Detection counts, confidence, types |

**Buoy map:** `BuoyAnalyticsMap` — geographic buoy positions and linked metrics.

Other **Analysen** tabs (same page, for context):

- **Fleet** — DE fleet analytics  
- **RUS Fleet** — `rus_fleet`, restricted-area presence  
- **AIS** — filtered AIS analytics  
- **Sanctions** — sanctioned vessel analytics  
- **Restricted Areas** — tracks in Tier-A AOIs (`observation_areas`)

---

## 3 · LiDAR

**Goal:** Inspect geospatial LiDAR captures tied to vessel / grid box workflows.

| UI block | API | Backend |
|--------|-----|---------|
| Scan table | `GET /api/lidar/scans` | Metadata from warehouse + sample fallback |
| DAS segments | `GET /api/das-cable/segments` | `das_cable_spectrogram_metadata` (limit 1500) + sample fallback |
| DAS spectrogram + audio | `GET /api/das-cable/preview?…` · **`GET /api/das-cable/wav?…`** | `das-h5-bridge.py` (HDF5 in S3; **≤10 s** WAV + downsampled spectrogram) |
| Point preview | `GET /api/lidar/points?...` | `lidar-las-bridge.py` reads LAS/LAZ from **S3** (`S3_WORKLOAD_*`, optional prefix allowlist) |
| Map | `LidarMap` | Scan footprint / bbox |

Requires S3 credentials on CML for live clouds; otherwise sample scans.

---

## 4 · NBA HITL (`#nba`)

**Goal:** Human approval of **Course of Action (COA)** for incidents produced by `cai-workbench/next-best-action`.

| UI block | API | Trino / artifacts |
|----------|-----|-------------------|
| Incident list | `/api/nba/incidents` | `nba_incidents` |
| COA matrix | `/api/nba/incidents/:uuid/coa-runs` | `nba_coa_runs` or `decision_record_json` |
| Decision recorder (9 §) | `/api/nba/incidents/:uuid/decision-record` | JSON sections 1–9 (lage, data pin, sim, scenario matrix, red/blue, …) |
| Approve | `POST .../approve` | Updates `approved_coa_id`, status |
| Phase 7 / 8 links | governance-bundle, semantica-record | `governance_bundle.json`, `semantica_record.json` |

**Lagebild link:** NBA layer shows incidents on the map; selection stores `flow_uuid` and navigates to HITL.

**Demo mode:** No `TRINO_*` → embedded `nba-sample.js` + bundled decision record (see root `.env.default` and README).

---

## Data integration diagram

```mermaid
flowchart TB
  subgraph ui [Triton NATO UI]
    LB[Lagebild]
    AN[Analysen / Buoys]
    LD[LiDAR]
    NBA[NBA HITL]
  end
  subgraph api [Express API]
    Q[queries.js / nba.js / impala.js]
  end
  subgraph wh [iceberg.defense]
    AIS[ais_events_ice / ships]
    VO[vessel_outliers]
    OA[observation_areas]
    BU[buoy_data]
    NI[nba_incidents]
  end
  subgraph ext [External]
    S3[S3 LAS / SITREP PDF]
  end
  LB --> Q
  AN --> Q
  LD --> Q
  NBA --> Q
  Q --> AIS
  Q --> VO
  Q --> OA
  Q --> BU
  Q --> NI
  LD --> S3
```

---

## Performance (live Trino)

See **[API_LATENCY.md](./API_LATENCY.md)** and `scripts/bench-api-latency.mjs`.

## Related docs

- App deploy & env: [`../README.md`](../README.md)  
- CML env template: [`../../.env.default`](../../.env.default)  
- NBA pipeline: [`../../cai-workbench/next-best-action/README.md`](../../cai-workbench/next-best-action/README.md)  
- Outlier fill: [`../../cdw-analyse/README_outlier_detection_trino.md`](../../cdw-analyse/README_outlier_detection_trino.md)