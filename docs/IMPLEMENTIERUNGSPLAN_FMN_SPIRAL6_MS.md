# Implementierungsplan: Federated Mission Networking (FMN) Spiral 6 — M&S und Single Synthetic Environment

Stand: Dezember 2026 · Repository: **Triton Baltic Sea Observer**  
Verwandte Pläne: [NBA UC2](../cai-workbench/next-best-action/IMPLEMENTIERUNGSPLAN.md) · [C2SIM](./IMPLEMENTIERUNGSPLAN_C2SIM_TRITON.md) · [Data Labelling STANAG](./IMPLEMENTIERUNGSPLAN_DATA_LABELLING_STANAG.md) · [Mission SAP](./IMPLEMENTIERUNGSPLAN_MISSION_SAP.md)

---

## 1. Executive Summary — FMN und Triton

**Federated Mission Networking (FMN)** (NATO ACT / ACO) zielt auf **„Day Zero Interoperability“** zwischen nationalen Systemen in Koalitionseinsätzen: gemeinsame Dienste, Profile und Testobjekte über Spiralen releases.

| Spiral | Relevanz für Triton |
| :---- | :---- |
| **Spiral 5** (Spezifikation Ende 2023) | Erstmalige Einbindung **mobiler Kräfte am taktischen Edge** — Vorbild für getrennte Trino-Rollen, eingeschränkte Lagebild-Feeds, STANAG-4774-Labels am Edge (siehe Data-Labelling-Plan). |
| **Spiral 6** (finale Spezifikation **6. November 2025**) | Schwerpunkt **Multi-Domain Operations (MDO)**, **Modelling & Simulation (M&S)** und **Multi-Data-Lake-Planung** — direkter Anknüpfungspunkt für Triton als **nationaler Data Lake** + **NBA-Wargaming**. |

**Kernidee für den Showcase:** Triton liefert bereits eine **Red-vs.-Blue-Simulationsengine** (`sim_adapter.py`) auf **eingefrorenen Iceberg-Snapshots** (`snapshot_bundle.py`, `FOR VERSION AS OF`). Ein **FMN-konformer M&S-Adapter** koppelt diese Engine an **C2SIM** (koalitionär, C2/BML-Ebene) und optional **HLA** / **MSaaS** (hochauflösende Federates), um ein **Single Synthetic Environment (SSE)** für **Course of Action Analysis** und **Wargaming** in alliierten Planungsübungen (z. B. **NATO CWIX**) zu ermöglichen — ohne die Lakehouse-Wahrheit in `iceberg.defense` zu ersetzen.

```mermaid
flowchart TB
  subgraph fmn [FMN Spiral 6 — M&S fabric]
    SSE[Single Synthetic Environment]
    C2SIM[C2SIM Server SISO-019]
    HLA[HLA Federate optional]
    MSaaS[MSaaS / VR-Forces optional]
    C2SIM <--> SSE
    HLA <--> SSE
    MSaaS <--> SSE
  end

  subgraph triton [Triton — national lake + NBA]
    Snap[Snapshot-Bündel Iceberg]
    Sim[sim_adapter Red vs Blue]
    NBA[NBA COA Matrix + HITL]
    NiFi[NiFi live sim optional]
    Ice[iceberg.defense]
    Snap --> Sim --> NBA
    NiFi --> Ice
    Snap -.-> Ice
  end

  subgraph adapter [FMN M&S Adapter — neu]
    Man[fmn_sse_manifest + export]
    Br[C2SIM MSaaS Bridge]
    Sim --> Man
    Snap --> Man
    Man --> Br
    Br <--> SSE
  end
```

---

## 2. FMN Spiral 6 M&S — was Triton beitragen kann

### 2.1 Rollen im koalitionären M&S-Verbund

| Rolle | Beschreibung | Triton-Komponente |
| :---- | :---- | :---- |
| **National Data Lake** | Autoritative Lage + Historie, Multi-Domain Feeds | CDP Iceberg `defense.*`, NiFi Ingestion |
| **Lage-Fixierung für Wargaming** | Reproduzierbarer Ausgangszustand | `nba_incident_snapshots` + `SnapshotBundle` |
| **Lightweight M&S Federate** | COA-Scoring, ETA, Red-Doctrine-Replay | `sim_adapter.py` |
| **C2SIM-Interoperabilität** | CWIX / Partner C2-Clients | [C2SIM-Plan](./IMPLEMENTIERUNGSPLAN_C2SIM_TRITON.md) Rolle B/C |
| **SSE Manifest** | Maschinenlesbare Beschreibung „welche Simulation auf welchem Snapshot“ | `fmn_sse_manifest.py` (DL-FMN-0) |
| **Label / Policy** | Datenfreigabe koalitionär | STANAG 4774/4778 + SPIF (FMN-gated Export) |

Triton ist **nicht** Ersatz für nationales C2 oder Full-Fidelity HLA — es ist der **datengetriebene nationale Federate**, der in Übungen **join**t, wenn Snapshot + SSE-Manifest freigegeben sind.

### 2.2 M&S-Standards in FMN-Kontext (Praxis NATO-Übungen)

| Standard / Dienst | Auflösung / Zeit | Triton-Nutzung |
| :---- | :---- | :---- |
| **C2SIM** (SISO-STD-019) | C2/BML, niedrige Abtastfrequenz | ReportBody/OrderBody Spiegel aus Snapshot-Tracks; Initialization aus Fleet-Registries |
| **HLA** (IEEE 1516) | DIS-ähnlich, feingranular | Optional **Gateway-Federate** nur wenn MSaaS/HLA Pflicht — nicht MVP |
| **MSaaS** | Gehostete Simulatoren (Cloud) | **MSaaS-Adapter** nimmt SSE-Manifest + Parquet/Mat-Tabellen als Szenario-Input |
| **MSDL / SISO** | Szenario-Init | Export aus Greifswald-Registries → `C2SIMInitialization` |

**CWIX-Testlinie (Referenz):** Spiral-6-M&S-Integration wurde in NATO-Übungskontext mit Zielen wie **OBJ-142 bis OBJ-144** (Single Environment / M&S Interoperability — Bezeichnung in Übungsdokumentation, im Repo als **Akzeptanz-IDs** für Demo-Tests `test_fmn_cwix_objectives.py` geplant) erprobt. Triton mappt:

| CWIX-Objekt (Demo) | Akzeptanz in Triton |
| :---- | :---- |
| OBJ-142 | Externer Client kann **SSE-Manifest** lesen und Zeitstempel/Snapshot-IDs validieren |
| OBJ-143 | **C2SIM Report** aus materialisiertem Track (oder Mirror) innerhalb SLA |
| OBJ-144 | **COA-Replay** (zwei Doctrine-Läufe) liefert vergleichbare Metriken im Manifest |

---

## 3. Architektur: Iceberg-Snapshot als „immutable exercise state“

NBA hat **keine Iceberg-Branches** — stattdessen:

```sql
SELECT … FROM iceberg.defense.ships
FOR VERSION AS OF <snapshot_id_aus_bündel>;
```

**FMN-Relevanz:**

1. **Multi-Data-Lake:** Partner teilen nicht zwingend Live-JDBC — sie erhalten **Manifest + (optional) exportierte Mat-Tabellen / Parquet** + **C2SIM Initialization** unter SPIF-Freigabe.
2. **SSE:** Alle Federates referenzieren dieselbe `exercise_state_id` (= `flow_uuid` + Snapshot-Bündel-Hash).
3. **Edge (Spiral 5):** Downsampler exportiert nur UNCLASSIFIED/RESTRICTED Subset aus Materialized Tables — kein roher SECRET-DAS-Feed.

### 3.1 Kanonisches SSE-Manifest (FMN-Demo-Profil)

Implementiert in `cai-workbench/next-best-action/src/fmn_sse_manifest.py`:

| Feld | Bedeutung |
| :---- | :---- |
| `schema` | `fmn-sse-manifest/1` |
| `fmnSpiral` | `6` |
| `exerciseStateId` | SHA-256 über Snapshot-IDs + `flow_uuid` |
| `snapshotBundle` | Liste `{table, snapshot_id, committed_at}` |
| `simulationEngine` | `triton-sim-adapter/red-vs-blue` |
| `coaRuns` | Referenz auf `coa_matrix.json` / `SimOutcome` |
| `interopTargets` | `c2sim`, `msaas-stub`, `hla-stub` |
| `cwixObjectives` | `OBJ-142` … `OBJ-144` Readiness-Flags |

Artefakt-Pfad: `artifacts/nba/<flow_uuid>/fmn_sse_manifest.json`

### 3.2 C2SIM / MSaaS-Adapter (Schichten)

```mermaid
sequenceDiagram
  participant NBA as run_nba.py
  participant Sim as sim_adapter
  participant Man as fmn_sse_manifest
  participant Br as fmn_ms_bridge
  participant C2 as C2SIM Server
  participant M as MSaaS optional

  NBA->>Sim: replay COAs on pinned snapshots
  Sim->>Man: outcomes + bundle
  Man->>Man: write fmn_sse_manifest.json
  NBA->>Br: export if FMN_MS_EXPORT=1
  Br->>C2: Initialization + ReportBodies
  Br->>M: POST scenario package Parquet
```

| Modul | Phase | Ort |
| :---- | :---- | :---- |
| `fmn_sse_manifest.py` | **DL-FMN-0** | Manifest bauen/persistieren |
| `fmn_ms_bridge.py` | **DL-FMN-1** | C2SIM HTTP stub + Track-JSON → ReportBody |
| NiFi `c2sim-gateway` | **DL-FMN-1** | Live Mirror (parallel C2SIM-Plan CG-1) |
| `msaas_scenario_export.py` | **DL-FMN-2** | `nba_mat_*` → S3 scenario bundle |
| HLA Gateway | **DL-FMN-3** | nur bei Übungsanforderung |

**Feature-Flags (Env):**

| Variable | Werte | Default |
| :---- | :---- | :---- |
| `NBA_FMN_MODE` | `off` \| `sse-only` \| `c2sim` \| `full` | `off` |
| `FMN_MS_EXPORT` | `0`/`1` | `0` |
| `NBA_C2SIM_MODE` | wie C2SIM-Plan | `off` |
| `FMN_SSE_SPIF_RULE` | SPIF feed rule id | `rule-stanag-ops` |

---

## 4. Integration NBA (Use Case 2)

### Phase 9 — FMN Spiral 6 M&S (neu)

| Aufgabe | Details |
| :---- | :---- |
| Manifest nach Simulation | `pipeline.py` ruft `export_fmn_sse_manifest` wenn `NBA_FMN_MODE != off` |
| Decision Record §10 | `fmn_sse_manifest.json` in `governance_bundle.json` referenzieren |
| HITL | UI-Badge „FMN SSE exported“ + Download-Link (analog governance-bundle) |
| Materialize | `NBA_MATERIALIZE=1` empfohlen für MSaaS-Export (stabiler Parquet-Pfad) |
| C2SIM | `NBA_FMN_MODE=c2sim` setzt `NBA_C2SIM_MODE=mirror` wenn nicht explizit gesetzt |

**Keine Änderung an Live-Lagebild-Pfad:** FMN-Export ist **opt-in** pro Incident nach HITL.

Detaillierte Phasenliste: Abschnitt 6 in [`../cai-workbench/next-best-action/IMPLEMENTIERUNGSPLAN.md`](../cai-workbench/next-best-action/IMPLEMENTIERUNGSPLAN.md).

---

## 5. Multi-Data-Lake und Data Labelling

FMN Spiral 6 verlangt planbare **Datenflüsse zwischen nationalen Lakes**:

| Triton → Partner | Mechanismus |
| :---- | :---- |
| Szenario-Metadaten | SSE-Manifest (REST/S3) |
| Tracks / Lage | Parquet aus `nba_mat_<flow>_<table>` oder C2SIM Reports |
| Policy | STANAG 4774 Label auf jedem Export-Objekt (max Classification im Bündel) |
| Lineage | Atlas: `nba_incident` → exportierte Datasets |

Downgrade verboten: Export-Pipeline validiert, dass Partner-Package-Label ≥ max(Snapshot-Tabellen-Labels).

---

## 6. Phasenplan FMN

### DL-FMN-0 — SSE-Manifest (dieser Sprint)

| Deliverable | Ort |
| :---- | :---- |
| Manifest-Builder | `src/fmn_sse_manifest.py` |
| Tests | `tests/test_fmn_sse_manifest.py` |
| Dokumentation | dieses Dokument |

**Akzeptanz:** Greifswald-Test-Flow erzeugt `fmn_sse_manifest.json` mit `exerciseStateId` stabil über Re-Runs.

### DL-FMN-1 — C2SIM + CWIX OBJ-142/143

| Aufgabe | Details |
| :---- | :---- |
| `fmn_ms_bridge.py` | Track-JSON → ReportBody Batch |
| OpenC2SIM Docker | Wie C2SIM-Plan CG-1 |
| Integrationstest | Manifest + mindestens ein Report akzeptiert |

### DL-FMN-2 — MSaaS Szenario-Package

| Aufgabe | Details |
| :---- | :---- |
| Parquet-Bundle unter `artifacts/nba/<uuid>/msaas/` | ships + ais_events Slice |
| API-Stub dokumentiert | OpenAPI Snippet in `docs/fmn_msaas_export.openapi.yaml` (geplant) |

### DL-FMN-3 — HLA / Full SSE (optional)

| Aufgabe | Details |
| :---- | :---- |
| RTI-Gateway | Nur Übungsbedarf |
| Zeitmanagement | C2SIM als Master Clock MVP |

### DL-FMN-4 — Edge + Spiral 5

| Aufgabe | Details |
| :---- | :---- |
| Edge-Exportfilter | UNCLASSIFIED/RESTRICTED Views |
| FMN Service profile checklist | Runbook CDP Ranger + Labels |

---

## 7. Abnahme-Workflow (Planungsübung / CWIX-Demo)

| Schritt | Akteur | Aktion |
| :---- | :---- | :---- |
| 1 | Operator | NBA-Greifswald-Alert, Snapshot-Bündel |
| 2 | CML | `run_nba.py --phase 7` + `NBA_FMN_MODE=sse-only` |
| 3 | Kommandeur | HITL approve COA |
| 4 | Pipeline | `fmn_sse_manifest.json` + PROV-Bundle |
| 5 | FMN-Export | `NBA_FMN_MODE=c2sim` → Reports an C2SIM |
| 6 | Partner | Liest Manifest, validiert OBJ-142 |
| 7 | MSaaS (optional) | Lädt Parquet-Szenario, fein-granulare Simulation |
| 8 | Audit | Decision Record + governance + `exerciseStateId` |

---

## 8. Risiken & Nicht-Ziele

| Risiko | Mitigation |
| :---- | :---- |
| FMN-Vollzertifizierung | Profil `triton-baltic-demo`; keine Behauptung offizieller NATO-Zertifizierung |
| Doppel-Federate (NiFi live + Snapshot replay) | `exercise_mode=pinned` im Manifest; Live nur mit Flag |
| HLA-Komplexität | DL-FMN-3 optional; C2SIM+MSaaS zuerst |
| Klassifikationsleck bei Export | SPIF + Ranger vor `FMN_MS_EXPORT` |

**Nicht-Ziele:** Nationales FMN-Portal; Ersatz für ACO FMN Test Harness; Produktions-HLA-RTI im Repo.

---

## 9. Glossar

| Begriff | Bedeutung |
| :---- | :---- |
| **FMN** | Federated Mission Networking |
| **SSE** | Single Synthetic Environment |
| **MSaaS** | Modelling & Simulation as a Service |
| **MDO** | Multi-Domain Operations |

---

## 10. Änderungshistorie

| Version | Inhalt |
| :---- | :---- |
| 2026-12 | Erstfassung FMN Spiral 6 M&S; DL-FMN-0 Manifest; Verknüpfung NBA Phase 9 |