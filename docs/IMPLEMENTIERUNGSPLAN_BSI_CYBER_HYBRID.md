# Implementierungsplan: BSI-Lagebericht & CERT-Bund-Advisories in Triton

Stand: Dezember 2026 · Repository: **Triton Baltic Sea Observer**  
Verwandte Pläne: [UC2 NBA](../cai-workbench/next-best-action/IMPLEMENTIERUNGSPLAN.md) · [UC1 Lagebild](../cai-workbench/situation-awareness/README.md) · [Ontologie & Business Rules](./ONTOLOGY_BUSINESS_RULES.md) · [Agent Semantica KG](./AGENT_SEMANTICA_KG.md) · [NATO UI](../triton-ui/docs/UI_OVERVIEW.md)

---

## 1. Executive Summary

Triton ist für **hybride Bedrohungen** im Ostseeraum bereits strukturell vorbereitet: **GPS-Jamming** (`gps_jammer_events`, `lagebild` `GPS_Jammer`), **DAS-Unterseekabel** (`das_cable_spectrogram_metadata`, NBA `das_cable_threat`), **kritische Hafenlogistik** (`baltic_sea_harbours`, Proximity/Geofencing), **RAG-fähige Agenten** (`cai-rag/`, `agent-console/`) und **stündliches Lagebild** (UC1 SITREP).

Der **BSI-Lagebericht** (jährlich, strategisch) und **CERT-Bund/BSI-Warnungen** (tagesaktuell, taktisch) werden als **zweite Wissens- und Korrelationsschicht** eingebunden — ohne die bestehende NiFi→Iceberg→Trino-Pipeline zu ersetzen.

| Ebene | Quelle | Rolle in Triton |
| :---- | :---- | :---- |
| **Strategisch** | BSI-Lagebericht (PDF/HTML, jährlich) | RAG-Korpus + J2/J6-SITREP-Kontext + Ontologie-Taxonomie |
| **Taktisch** | CERT-Bund RSS/JSON, BSI-C advisories | Iceberg `defense.bsi_cyber_advisories` + NBA-Scoring + UI-Layer |
| **Operativ** | Eigene Sensoren (AIS, DAS, LiDAR, SOCMINT) | Unverändert; Korrelation **zu** BSI-Kategorien |

**Integrationsprinzip:** Physische Events bleiben in `iceberg.defense.*`; BSI-Wissen liefert **Einordnung, COA-Erweiterungen und Meldeketten** — kein Ersatz für Nachweise aus Trino.

---

## 2. Ist-Stand im Repository (validiert)

| # | Bereich | Pfad | Relevanz für BSI |
| :-- | :---- | :---- | :---- |
| 1 | RAG-Korpus (statisch) | [`cai-rag/`](../cai-rag/) (`doc/`, `meldungen/`) | Erweiterbar um BSI-Chunks; in README als RAG-Speicher dokumentiert |
| 2 | Agenten | [`cai-workbench/agent-console/`](../cai-workbench/agent-console/), UI `#agents` | `lage-analyst`, `coa-advisor`; KG + Business Rules, **RAG-Anbindung noch zu implementieren** |
| 3 | UC1 SITREP | [`cai-workbench/situation-awareness/`](../cai-workbench/situation-awareness/) | Stündlicher CML-Job, `lagebild`→LLM→PDF; J-Struktur / ADatP-03 (siehe Repo-Stand auf `main`) |
| 4 | UC2 NBA | [`cai-workbench/next-best-action/`](../cai-workbench/next-best-action/) | Alerts: `gps_jammer`, `das_cable_threat`, `sitrep_escalation`, …; `rules_playbook.json`, HITL |
| 5 | Ontologie | [`ontology/`](../ontology/), [`cdw-analyse/ontology/`](../cdw-analyse/ontology/) | Objekttypen, `GPSElectronicWarfareIndicator` in `defense_business_rules.yaml` |
| 6 | NiFi | [`nifi-processors/upload/`](../nifi-processors/upload/) (`gpsjammer.py`, `DasCableAcousticSimulator.py`, `MessengerSimulator.py`) | Muster für neuen Feed-Processor |
| 7 | Lagebild-View | Trino `iceberg.defense.lagebild` | Union aus Häfen, Outliers, GPS, DAS, SOCMINT |

---

## 3. Zielarchitektur

```mermaid
flowchart TB
  subgraph sources [Externe Quellen]
    BSI_Y[BSI-Lagebericht PDF/HTML]
    CERT[CERT-Bund / BSI RSS JSON]
  end

  subgraph ingest [Einarbeitung]
    Chunk[Chunking + YAML Frontmatter]
    NiFiBSI[NiFi bsi_advisory_ingest.py]
    Kafka[Kafka optional]
    IceBSI[iceberg.defense.bsi_cyber_advisories]
  end

  subgraph knowledge [Wissen]
    RAG[cai-rag/bsi/ chunks + index manifest]
    Vec[Optional: embedding index on CML]
  end

  subgraph runtime [Laufzeit]
    UC1[UC1 situation-awareness]
    UC2[UC2 NBA scoring + COA]
    Agents[agent-console RAG retrieve]
    UI[triton-ui Lagebild / Agents / NBA]
  end

  subgraph semantic [Semantik]
    Ont[ontology CyberHybridThreatIndicator]
    KG[baltic_ontology.json + rules]
  end

  BSI_Y --> Chunk --> RAG
  CERT --> NiFiBSI --> Kafka --> IceBSI
  IceBSI --> UC1
  IceBSI --> UC2
  RAG --> Agents
  RAG --> UC1
  IceBSI --> Ont
  Ont --> KG
  UC1 --> UI
  UC2 --> UI
  Agents --> UI
```

---

## 4. Integration #1 — RAG-Wissensbasis (`cai-rag/`)

### 4.1 Ziel

CrewAI-/LLM-Agenten (**Lage-Analyst**, **COA-Berater**) können maritime Anomalien (AIS-Ausfall Greifswald, DAS-CUI, Jamming-Geohash) mit **BSI-Erkenntnissen zu hybriden Angriffsmustern** verknüpfen.

### 4.2 Lieferobjekte

| Objekt | Pfad | Inhalt |
| :---- | :---- | :---- |
| Korpus-Verzeichnis | `cai-rag/bsi/lagebericht/` | Chunks als `.md` oder `.json` |
| Manifest | `cai-rag/bsi/manifest.json` | `chunk_id`, `source`, `chapter`, `tags[]`, `valid_from` |
| Chunking-Skript | `cai-rag/scripts/chunk_bsi_lagebericht.py` | PDF/HTML → Abschnitte (KRITIS, Häfen, GNSS, APT) |
| Retrieval-Modul | `cai-workbench/agent-console/src/bsi_rag.py` | Top-k Chunks nach Alert-Tags / User-Query |
| Env | `TRITON_RAG_ROOT`, `TRITON_RAG_BSI_ENABLED=1` | Pfad + Feature-Flag |

**Chunk-Schema (JSON-Beispiel):**

```json
{
  "chunk_id": "bsi-2025-kritis-maritime-03",
  "title": "Kritische Infrastrukturen — Maritimer Sektor",
  "tags": ["KRITIS", "port", "hybrid", "GNSS", "ostsee"],
  "text": "…",
  "citations": ["BSI-Lagebericht 2025, Kap. …"],
  "classification": "oeffentlich"
}
```

**Prioritäre BSI-Kapitel für Ostsee-Demo:**

- Kritische Infrastrukturen / KRITIS (Häfen, LNG, Pipeline-Landestationen)
- Maritimer Sektor / Hafen-OT
- GNSS-Störungen, Spoofing, PNT-Abhängigkeiten
- Staatlich gesteuerte APT / Aufklärung kritischer Sektoren
- Sabotage / physische Angriffe auf Leitungsinfrastruktur (Brücke zu DAS)

### 4.3 Anbindung Agent Console

| Schritt | Datei | Änderung |
| :-- | :-- | :-- |
| A1 | `agent-console/src/crew_runtime.py` | Vor LLM-Antwort: `retrieve_bsi_context(alert_tags, query)` |
| A2 | `agent-console/src/apps.py` | System-Prompt: „Zitiere BSI-Chunk-IDs; keine Meldepflicht behaupten ohne Regel BR-*“ |
| A3 | `triton-ui/server/agent-chat.js` | Optional `context_tags` aus letztem NBA-Alert |
| A4 | Tests | `agent-console/tests/test_bsi_rag.py` — Fixture-Chunks, deterministisches Matching |

### 4.4 Rechtliches / OPSEC

- Nur **öffentlich** veröffentlichte BSI/CERT-Texte committen (kein internes Lagebild).
- Chunk-Metadaten: URL, Abrufdatum, SHA-256 des Quell-PDF.
- UI-Kennzeichnung: „Auszug BSI-Lagebericht (öffentlich), kein amtliches Lagebild“.

**Akzeptanz:** Frage im Tab **Agenten** zu „GPS Jamming + DAS Greifswald“ liefert mindestens einen BSI-Chunk mit Tag `GNSS` oder `KRITIS`.

---

## 5. Integration #2 — UC1 Lageberichte (`situation-awareness/`)

### 5.1 Ziel

Stündlicher SITREP erhält einen Abschnitt **„Cyber & Hybrid Threat Context (BSI)“** (empfohlen: Unter **J2 D. INFORMATION ENVIRONMENT** oder **J6 A. COMMS** plus dediziertes **ANNEX — BSI**), wenn Trigger im Stundenfenster aktiv sind.

### 5.2 Trigger (aus `df_used` / `lagebild`)

| Trigger-ID | Datenquelle | Bedingung |
| :-- | :-- | :-- |
| `T-GNSS` | `Data_Source='GPS_Jammer'` oder `gps_jammer_events` Join | ≥1 Event im ORDOC-Fenster |
| `T-DAS` | `DAS_Cable` / `predicted_threat_type` ∈ {`cui_sabotage_tap`, `anchor_drag`} | severity-Filter analog NBA |
| `T-KRITIS-PORT` | Hafen + `AIS_Outlier` Sev≥3 oder `area_violation` | Hafen in DE-KRITIS-Liste (Konfig) |
| `T-SOCMINT-IW` | `SocialMedia` + `DISINFORMATION` | OSINT ohne Sensor-Korrelation |

### 5.3 Implementierung

| Schritt | Modul | Aufgabe |
| :-- | :-- | :-- |
| B1 | `src/bsi_context.py` (neu) | `select_bsi_snippets(triggers, advisories_df, rag_chunks)` |
| B2 | `src/prompts.py` | Prompt-Block: BSI-Auszüge + Anweisung NATO-J-Gliederung |
| B3 | `src/report_pdf.py` | Optional hervorgehobener Rahmen „BSI CONTEXT“ |
| B4 | `src/pipeline.py` | Nach Trino-Load: `load_bsi_advisories(hour_window)` + RAG top-3 |
| B5 | CML | `LAGEBILD_BSI_CONTEXT=1`, `LAGEBILD_BSI_RAG_ROOT=…` |

**Datenfluss pro Stunde:**

1. `load_lagebild_dataframe` → `classify_triggers(df_used)`
2. Wenn leer: kurzer Satz „No BSI contextual triggers in period“ (kein LLM-Halluzination)
3. Sonst: statische RAG-Chunks + letzte N Zeilen `bsi_cyber_advisories` per Keyword-Match
4. LLM fasst nur gelieferte Snippets zusammen

**Akzeptanz:** PDF enthält bei simuliertem Jamming+ DAS im Sample-CSV einen BSI-Absatz mit Chunk-ID oder Advisory-`guid`.

---

## 6. Integration #3 — NBA-Katalog & Scoring (`next-best-action/`)

### 6.1 Ziel

BSI-konforme **Melde- und Reaktionsketten** als COAs; **Risiko-Score-Boost** bei Korrelation (z. B. `das_cable_threat` + `gps_jammer`).

### 6.2 Ontologie & Regeln

| Artefakt | Pfad | Erweiterung |
| :-- | :-- | :-- |
| Konzepte | `data/baltic_ontology.json` | `bsi_kritis_reporting`, `bsi_nationales_it_lagezentrum`, `ot_scada_verification` |
| Business Rules | `data/baltic_business_rules.json` | `BR-BSI-KRITIS-007`, `BR-BSI-MELDE-008` (Showcase-Paraphrase öffentlicher Pflichten) |
| Playbook | `data/rules_playbook.json` | Neue COA-Flags: `coa_notify_bsi`, `coa_ot_scada_scan` |
| COA-Katalog | `data/coa_catalog.json` (falls vorhanden) oder Python-Katalog | Beschreibung + Preconditions |

**Beispiel-Szenario Greifswald / Seekabel:**

```
IF alert_type IN (das_cable_threat) AND correlated gps_jammer IN same geohash/6
THEN risk_score += BSI_HYBRID_BONUS (env, default 15)
AND unlock COA: notify_national_csirt, verify_port_ot_segment
```

### 6.3 Code-Hooks

| Schritt | Datei | Änderung |
| :-- | :-- | :-- |
| C1 | `src/alert_detector.py` | `correlate_hybrid_bundle()` → `hybrid_bundle: bool` im Payload |
| C2 | `src/coa_scoring.py` / Scoring-Modul | Gewichtung + BSI-Faktor aus `bsi_cyber_advisories.severity` |
| C3 | `src/playbook.py` | Gates für neue COAs bei `hybrid_bundle` |
| C4 | `triton-ui` NBA HITL | Tooltip mit BSI-Regel-ID + Advisory-Link |
| C5 | Tests | `tests/test_bsi_hybrid_scoring.py` |

**Akzeptanz:** Demo-Incident mit DAS+CUI + GPS-Jammer schlägt **mindestens eine** BSI-bezogene COA vor und erhöht Score gegenüber Einzel-Alert.

---

## 7. Integration #4 — Ontologie (`ontology/`)

### 7.1 Neues Konzept

Erweiterung in [`ontology/triton_defense_ontology.yaml`](../ontology/triton_defense_ontology.yaml) und Spiegelung in Semantica-Export:

```yaml
- apiName: CyberHybridThreatIndicator
  displayName: Cyber-hybrid threat indicator (BSI-aligned)
  description: Links physical sensor events to BSI threat taxonomy.
  properties:
    - apiName: bsiThreatCategory
      type: string
      enum: [Hybride_Bedrohung, KRITIS_Stoerung, APT_Aufklaerung, GNSS_Stoerung, Sabotage_Leitungsinfra]
    - apiName: sourceEventType
      type: string
      description: e.g. gps_jammer, das_cable_threat, port_proximity
    - apiName: bsiAdvisoryId
      type: string
    - apiName: confidence
      type: double
```

**Link-Types** in `ontology/graph.yaml`:

- `GPSElectronicWarfareIndicator` —`correlatesWith`→ `CyberHybridThreatIndicator`
- `DasCableSpectrogramAsset` —`indicates`→ `CyberHybridThreatIndicator`
- `BalticSeaHarbour` —`exposedTo`→ `CyberHybridThreatIndicator`

### 7.2 CDV / RDF

| Schritt | Pfad | Aufgabe |
| :-- | :-- | :-- |
| D1 | `cdw-analyse/ontology/build_triton_defense_graph.py` | Knoten `CyberHybridThreatIndicator` |
| D2 | `cai-workbench/next-best-action/data/baltic_trino_mapping.json` | Mapping → `bsi_cyber_advisories`, `lagebild` |
| D3 | `docs/ONTOLOGY_BUSINESS_RULES.md` | Abschnitt BSI-Regeln |

**Akzeptanz:** Semantica-Export enthält Klasse + mindestens eine Kante von `gps_jammer` zu BSI-Kategorie.

---

## 8. Integration #5 — Dynamischer Live-Feed (`nifi-processors/`)

### 8.1 Ziel

Jährlicher Bericht (**statisch** in RAG) + **stündlich/täglich** CERT-Bund/BSI-Advisories in Iceberg.

### 8.2 NiFi-Processor (neu)

Vorbild: [`MessengerSimulator.py`](../nifi-processors/upload/MessengerSimulator.py) (Struktur), [`gpsjammer.py`](../nifi-processors/upload/gpsjammer.py) (Ereignissemantik).

| Komponente | Spezifikation |
| :-- | :-- |
| Skript | `nifi-processors/upload/bsi_advisory_ingest.py` |
| Schedule | NiFi CRON `0 15 * * * ?` (stündlich :15) oder täglich 06:00 |
| Quellen | CERT-Bund RSS, BSI-C Warnfeed (konfigurierbare URL-Liste) |
| Filter | Keywords: `maritim`, `GNSS`, `GPS`, `OT`, `SCADA`, `Kritische Infrastruktur`, `Seekabel` |
| Output | FlowFile JSON → Kafka Topic `defense.bsi.advisories` → Iceberg Sink |

### 8.3 DDL Iceberg

Neu in `cdw-analyse/` (Name an bestehende DDL-Konvention anpassen):

```sql
CREATE TABLE IF NOT EXISTS iceberg.defense.bsi_cyber_advisories (
  advisory_id     VARCHAR,
  source_feed     VARCHAR,  -- cert_bund_rss | bsi_csaint
  published_at    TIMESTAMP(6) WITH TIME ZONE,
  ingested_at     TIMESTAMP(6) WITH TIME ZONE,
  title           VARCHAR,
  summary         VARCHAR,
  severity        VARCHAR,  -- low | medium | high | critical
  cve_ids         ARRAY(VARCHAR),
  tags            ARRAY(VARCHAR),
  link_url        VARCHAR,
  content_sha256  VARCHAR,
  bsi_category    VARCHAR   -- mapped taxonomy
)
```

**Lagebild-Erweiterung (optional Phase 3):** View `lagebild_bsi` als LEFT JOIN advisory auf `harbour_name`/Region — nur wenn Advisory-Geo oder Tag-Match.

### 8.4 UI

| View | Änderung |
| :-- | :-- |
| Lagebild FilterRail | Badge „BSI Advisory (24h)“ |
| `#agents` | Sidebar letzte Advisories (`GET /api/bsi/advisories?hours=24`) |
| Neue API | `triton-ui/server/bsi-advisories.js` + Trino-Query |

**Akzeptanz:** Nach Processor-Lauf sichtbar in Trino + mindestens ein UI-Hinweis in 24h-Fenster.

---

## 9. Phasenplan & Abhängigkeiten

| Phase | Inhalt | Dauer (relativ) | Abhängigkeiten |
| :-- | :-- | :-- | :-- |
| **0** | Rechtliche Klärung, Quellen-URLs, Beispiel-PDF in DEV-only | — | — |
| **1** | RAG: Chunking + `manifest.json` + `bsi_rag.py` + Agent-Tests | Klein | Phase 0 |
| **2** | DDL `bsi_cyber_advisories` + NiFi-Ingest + Trino-Smoke | Mittel | CDW-Deploy |
| **3** | UC1 Trigger + Prompt + PDF-ANNEX | Mittel | Phase 1–2 |
| **4** | NBA Scoring + COAs + HITL-Tooltips | Mittel | Phase 2, Ontologie-Entwurf |
| **5** | Ontologie + CDV + Semantica-Export | Klein | Phase 4 |
| **6** | UI Advisories-API + Lagebild-Badge | Klein | Phase 2 |

```mermaid
flowchart LR
  P0[Phase 0 Legal]
  P1[Phase 1 RAG]
  P2[Phase 2 NiFi DDL]
  P3[Phase 3 UC1]
  P4[Phase 4 NBA]
  P5[Phase 5 Ontology]
  P6[Phase 6 UI]
  P0 --> P1
  P0 --> P2
  P1 --> P3
  P2 --> P3
  P2 --> P4
  P1 --> P4
  P4 --> P5
  P2 --> P6
```

**Empfohlene PR-Reihenfolge (kleine Diffs):**

1. `feat/bsi-rag-corpus` — nur `cai-rag/` + Retrieval-Unit-Tests  
2. `feat/bsi-advisory-ddl-nifi` — DDL + Processor + Trino-Testskript  
3. `feat/uc1-bsi-sitrep-context` — UC1  
4. `feat/nba-bsi-coas` — UC2  
5. `feat/ontology-cyber-hybrid` — YAML + JSON seeds  
6. `feat/ui-bsi-advisories` — triton-ui  

---

## 10. Konfiguration (Umgebungsvariablen)

| Variable | Komponente | Zweck |
| :-- | :-- | :-- |
| `TRITON_RAG_ROOT` | Agent / UC1 | Default: Repo-Root `cai-rag/` |
| `TRITON_RAG_BSI_ENABLED` | Agent | RAG ein/aus |
| `LAGEBILD_BSI_CONTEXT` | UC1 CML | BSI-Abschnitt im SITREP |
| `BSI_ADVISORY_FEEDS` | NiFi | JSON-Liste von Feed-URLs |
| `NBA_BSI_HYBRID_BONUS` | UC2 | Score-Inkrement (Integer) |
| `KRITIS_HARBOUR_YAML` | UC1/NBA | Liste deutscher Häfen für Trigger |

Dokumentation ergänzen in: [`cai-workbench/situation-awareness/.env.example`](../cai-workbench/situation-awareness/.env.example), [`scripts/cml/triton-project.env.example`](../scripts/cml/triton-project.env.example).

---

## 11. Tests & Nachweise

| Ebene | Kommando / Artefakt |
| :-- | :-- |
| RAG | `python -m unittest cai-workbench/agent-console/tests/test_bsi_rag.py` |
| UC1 | `situation-awareness/tests/test_bsi_context.py` (Trigger-Klassifikation) |
| NBA | `next-best-action/tests/test_bsi_hybrid_scoring.py` |
| NiFi | `nifi-processors/tests/test_bsi_advisory_ingest.py` (HTTP-Mock) |
| E2E Demo | Greifswald + DAS threat + GPS jamming → elevated NBA score + SITREP BSI annex |

Walkthrough: Screenshot Lagebild-Badge + NBA COA + SITREP-PDF-Ausschnitt (`walkthrough-artifacts` Skill).

---

## 12. Risiken & Mitigation

| Risiko | Mitigation |
| :-- | :-- |
| LLM erfindet Meldepflichten | Nur vorab geladene Chunks; feste Formulierung „Showcase — keine Rechtsberatung“ |
| Feed-Ausfall / Rate-Limit | NiFi Retry + letzter erfolgreicher Stand in Iceberg; UC1 nur RAG statisch |
| Schema-Drift CERT-Bund | Parser-Versionierung + `content_sha256` Dedupe |
| Jahresbericht veraltet | `valid_from`/`valid_to` im Manifest; Advisory-Feed für Aktualität |
| Protobuf/CrewAI auf CML | RAG auch im `TRITON_AGENT_MODE=llm` Pfad ohne CrewAI — siehe [CML_CREWAI_INSTALL](./CML_CREWAI_INSTALL.md) |

---

## 13. Nächste konkrete Schritte (Sprint 0)

1. BSI-Lagebericht (öffentliche Fassung) lokal ablegen → `chunk_bsi_lagebericht.py` ausführen → PR **Phase 1**.  
2. DDL-Review mit [`cdw-analyse/TRINO_SETUP_RUNBOOK.md`](../cdw-analyse/TRINO_SETUP_RUNBOOK.md) → Tabelle anlegen.  
3. Stub `bsi_advisory_ingest.py` mit Recorded-HTTP-Fixture (kein Live-Netz in CI).  
4. Ticket UC1: `classify_triggers()` gegen [`sample_lagebild.csv`](../cai-workbench/data/lagebild/sample_lagebild.csv).  
5. README-Root: Link auf dieses Dokument (siehe Projekt-README).

---

*Showcase / Training — NATO UNCLASSIFIED. BSI-Texte nur in der jeweils veröffentlichten Form verwenden; nationale Meldeverfahren im Einsatz über behördliche Kanäle, nicht über Triton automatisieren.*