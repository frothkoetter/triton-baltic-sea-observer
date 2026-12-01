# Implementierungsplan: BSI-Lagebericht & CERT-Bund-Advisories in Triton

Stand: Dezember 2026 · Repository: **Triton Baltic Sea Observer**  
Verwandte Pläne: [UC2 NBA](../cai-workbench/next-best-action/IMPLEMENTIERUNGSPLAN.md) · [UC1 Lagebild](../cai-workbench/situation-awareness/README.md) · [Ontologie & Business Rules](./ONTOLOGY_BUSINESS_RULES.md) · [Agent Semantica KG](./AGENT_SEMANTICA_KG.md) · [NATO UI](../triton-ui/docs/UI_OVERVIEW.md)  
Live-Feed-Probe (Feldmapping): [BSI_FEED_PROBE_2026-12-01.md](./BSI_FEED_PROBE_2026-12-01.md)

---

## 1. Executive Summary

Triton ist für **hybride Bedrohungen** im Ostseeraum bereits strukturell vorbereitet: **GPS-Jamming** (`gps_jammer_events`, `lagebild` `GPS_Jammer`), **DAS-Unterseekabel** (`das_cable_spectrogram_metadata`, NBA `das_cable_threat`), **kritische Hafenlogistik** (`baltic_sea_harbours`, Proximity/Geofencing), **Agenten mit Semantica-KG** (`agent-console/`, UI `#agents`) und **stündliches Lagebild** (UC1 SITREP).

Der **BSI-Lagebericht** (jährlich, strategisch) und **CERT-Bund/BSI-Warnungen** (tagesaktuell, taktisch) werden als **zweite Wissens- und Korrelationsschicht** eingebunden — **ohne** Integration in das Modul **`cai-rag/`** (bewusst out of scope) und ohne die bestehende NiFi→Iceberg→Trino-Pipeline zu ersetzen.

| Ebene | Quelle | Rolle in Triton |
| :---- | :---- | :---- |
| **Strategisch** | BSI-Lagebericht (PDF/HTML, jährlich) | Einmaliger/normalisierter Eintrag in `bsi_cyber_advisories` (Feed-Typ `bsi_lagebericht`) + Ontologie-Taxonomie; Kontext für UC1/NBA per Trino |
| **Taktisch** | CERT-Bund RSS/JSON, BSI-C advisories | Iceberg `defense.bsi_cyber_advisories` + NBA-Scoring + UI-Layer |
| **Operativ** | Eigene Sensoren (AIS, DAS, LiDAR, SOCMINT) | Unverändert; Korrelation **zu** BSI-Kategorien |

**Integrationsprinzip:** Physische Events bleiben in `iceberg.defense.*`; BSI-Wissen liefert **Einordnung, COA-Erweiterungen und Meldeketten** — kein Ersatz für Nachweise aus Trino. Agentenantworten stützen sich auf **KG, Business Rules und Advisory-Zeilen**, nicht auf RAG-Chunks.

**Nicht im Scope:** `cai-rag/`, Embedding-Indizes, `bsi_rag.py`, CrewAI-Retrieval.

---

## 2. Ist-Stand im Repository (validiert)

| # | Bereich | Pfad | Relevanz für BSI |
| :-- | :---- | :---- | :---- |
| 1 | Agenten | [`cai-workbench/agent-console/`](../cai-workbench/agent-console/), UI `#agents` | `lage-analyst`, `coa-advisor`; KG + Business Rules; optional Advisory-Snippets per Trino/API |
| 2 | UC1 SITREP | [`cai-workbench/situation-awareness/`](../cai-workbench/situation-awareness/) | Stündlicher CML-Job, `lagebild`→LLM→PDF; J-Struktur / ADatP-03 (Repo-Stand `main`) |
| 3 | UC2 NBA | [`cai-workbench/next-best-action/`](../cai-workbench/next-best-action/) | Alerts: `gps_jammer`, `das_cable_threat`, `sitrep_escalation`, …; `rules_playbook.json`, HITL |
| 4 | Ontologie | [`ontology/`](../ontology/), [`cdw-analyse/ontology/`](../cdw-analyse/ontology/) | Objekttypen, `GPSElectronicWarfareIndicator` in `defense_business_rules.yaml` |
| 5 | NiFi | [`nifi-processors/upload/`](../nifi-processors/upload/) (`gpsjammer.py`, `DasCableAcousticSimulator.py`, `MessengerSimulator.py`) | Muster für neuen Feed-Processor |
| 6 | Lagebild-View | Trino `iceberg.defense.lagebild` | Union aus Häfen, Outliers, GPS, DAS, SOCMINT |

---

## 3. Zielarchitektur

```mermaid
flowchart TB
  subgraph sources [Externe Quellen]
    BSI_Y[BSI-Lagebericht PDF/HTML]
    CERT[CERT-Bund / BSI RSS JSON]
  end

  subgraph ingest [Einarbeitung]
    NiFiBSI[NiFi bsi_advisory_ingest.py]
    Kafka[Kafka optional]
    IceBSI[iceberg.defense.bsi_cyber_advisories]
  end

  subgraph runtime [Laufzeit]
    UC1[UC1 situation-awareness]
    UC2[UC2 NBA scoring + COA]
    Agents[agent-console KG + rules]
    UI[triton-ui Lagebild / Agents / NBA]
  end

  subgraph semantic [Semantik]
    Ont[ontology CyberHybridThreatIndicator]
    KG[baltic_ontology.json + rules]
  end

  BSI_Y -->|einmalig / jährlich| NiFiBSI
  CERT --> NiFiBSI
  NiFiBSI --> Kafka --> IceBSI
  IceBSI --> UC1
  IceBSI --> UC2
  IceBSI --> Agents
  IceBSI --> Ont
  Ont --> KG
  UC1 --> UI
  UC2 --> UI
  Agents --> UI
```

---

## 4. Integration #1 — UC1 Lageberichte (`situation-awareness/`)

### 4.1 Ziel

Stündlicher SITREP erhält einen Abschnitt **„Cyber & Hybrid Threat Context (BSI)“** (empfohlen: Unter **J2 D. INFORMATION ENVIRONMENT** oder **J6 A. COMMS** plus dediziertes **ANNEX — BSI**), wenn Trigger im Stundenfenster aktiv sind.

### 4.2 Trigger (aus `df_used` / `lagebild`)

| Trigger-ID | Datenquelle | Bedingung |
| :-- | :-- | :-- |
| `T-GNSS` | `Data_Source='GPS_Jammer'` oder `gps_jammer_events` Join | ≥1 Event im ORDOC-Fenster |
| `T-DAS` | `DAS_Cable` / `predicted_threat_type` ∈ {`cui_sabotage_tap`, `anchor_drag`} | severity-Filter analog NBA |
| `T-KRITIS-PORT` | Hafen + `AIS_Outlier` Sev≥3 oder `area_violation` | Hafen in DE-KRITIS-Liste (Konfig) |
| `T-SOCMINT-IW` | `SocialMedia` + `DISINFORMATION` | OSINT ohne Sensor-Korrelation |

### 4.3 Implementierung

| Schritt | Modul | Aufgabe |
| :-- | :-- | :-- |
| B1 | `src/bsi_context.py` (neu) | `select_bsi_snippets(triggers, advisories_df)` — nur Trino-Zeilen |
| B2 | `src/prompts.py` | Prompt-Block: Advisory-Titel/Summary + NATO-J-Gliederung |
| B3 | `src/report_pdf.py` | Optional hervorgehobener Rahmen „BSI CONTEXT“ |
| B4 | `src/pipeline.py` | Nach Trino-Load: `load_bsi_advisories(hour_window)` |
| B5 | CML | `LAGEBILD_BSI_CONTEXT=1` |

**Datenfluss pro Stunde:**

1. `load_lagebild_dataframe` → `classify_triggers(df_used)`
2. Wenn leer: kurzer Satz „No BSI contextual triggers in period“ (kein LLM-Halluzination)
3. Sonst: passende Zeilen aus `bsi_cyber_advisories` (Keyword/Tag-Match auf Trigger)
4. LLM fasst **nur** gelieferte Advisory-Texte zusammen

**Akzeptanz:** PDF enthält bei simuliertem Jamming + DAS im Sample-CSV einen BSI-Absatz mit `advisory_id` aus Iceberg.

---

## 5. Integration #2 — NBA-Katalog & Scoring (`next-best-action/`)

### 5.1 Ziel

BSI-konforme **Melde- und Reaktionsketten** als COAs; **Risiko-Score-Boost** bei Korrelation (z. B. `das_cable_threat` + `gps_jammer`).

### 5.2 Ontologie & Regeln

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

### 5.3 Code-Hooks

| Schritt | Datei | Änderung |
| :-- | :-- | :-- |
| C1 | `src/alert_detector.py` | `correlate_hybrid_bundle()` → `hybrid_bundle: bool` im Payload |
| C2 | `src/coa_scoring.py` / Scoring-Modul | Gewichtung + BSI-Faktor aus `bsi_cyber_advisories.severity` |
| C3 | `src/playbook.py` | Gates für neue COAs bei `hybrid_bundle` |
| C4 | `triton-ui` NBA HITL | Tooltip mit BSI-Regel-ID + Advisory-Link |
| C5 | Tests | `tests/test_bsi_hybrid_scoring.py` |

**Akzeptanz:** Demo-Incident mit DAS+CUI + GPS-Jammer schlägt **mindestens eine** BSI-bezogene COA vor und erhöht Score gegenüber Einzel-Alert.

---

## 6. Integration #3 — Ontologie (`ontology/`)

### 6.1 Neues Konzept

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

### 6.2 CDV / RDF

| Schritt | Pfad | Aufgabe |
| :-- | :-- | :-- |
| D1 | `cdw-analyse/ontology/build_triton_defense_graph.py` | Knoten `CyberHybridThreatIndicator` |
| D2 | `cai-workbench/next-best-action/data/baltic_trino_mapping.json` | Mapping → `bsi_cyber_advisories`, `lagebild` |
| D3 | `docs/ONTOLOGY_BUSINESS_RULES.md` | Abschnitt BSI-Regeln |

**Akzeptanz:** Semantica-Export enthält Klasse + mindestens eine Kante von `gps_jammer` zu BSI-Kategorie.

---

## 7. Integration #4 — Dynamischer Live-Feed (`nifi-processors/`)

### 7.1 Ziel

**Jährlicher** Lagebericht und **stündlich/täglich** CERT-Bund/BSI-Advisories landen in **einer** Iceberg-Tabelle; UC1, UC2, Agenten und UI lesen ausschließlich daraus (kein RAG).

### 7.2 NiFi-Processor (neu)

Vorbild: [`MessengerSimulator.py`](../nifi-processors/upload/MessengerSimulator.py) (Struktur), [`gpsjammer.py`](../nifi-processors/upload/gpsjammer.py) (Ereignissemantik).

| Komponente | Spezifikation |
| :-- | :-- |
| Skript | `nifi-processors/upload/bsi_advisory_ingest.py` |
| Schedule | NiFi CRON `0 15 * * * ?` (stündlich :15) oder täglich 06:00; Lagebericht: manueller Run oder jährlicher Parameter |
| Quellen | CERT-Bund RSS, BSI-C Warnfeed; optional `source_feed=bsi_lagebericht` für kapitalweise Summary-Zeilen |
| Filter | Keywords: `maritim`, `GNSS`, `GPS`, `OT`, `SCADA`, `Kritische Infrastruktur`, `Seekabel` |
| Output | FlowFile JSON → Kafka Topic `defense.bsi.advisories` → Iceberg Sink |

### 7.3 DDL Iceberg

Neu in `cdw-analyse/` (Name an bestehende DDL-Konvention anpassen):

```sql
CREATE TABLE IF NOT EXISTS iceberg.defense.bsi_cyber_advisories (
  advisory_id     VARCHAR,
  source_feed     VARCHAR,  -- cert_bund_rss | bsi_csaint | bsi_lagebericht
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

**Lagebild-Erweiterung (optional):** View `lagebild_bsi` als LEFT JOIN advisory auf `harbour_name`/Region — nur wenn Advisory-Geo oder Tag-Match.

### 7.4 UI

| View | Änderung |
| :-- | :-- |
| Lagebild FilterRail | Badge „BSI Advisory (24h)“ |
| `#agents` | Optional Advisory-Snippets aus API (kein RAG) |
| Neue API | `triton-ui/server/bsi-advisories.js` + Trino-Query |

**Akzeptanz:** Nach Processor-Lauf sichtbar in Trino + mindestens ein UI-Hinweis in 24h-Fenster.

---

## 8. Phasenplan & Abhängigkeiten

| Phase | Inhalt | Dauer (relativ) | Abhängigkeiten |
| :-- | :-- | :-- | :-- |
| **0** | Rechtliche Klärung, Quellen-URLs, öffentliche Texte nur in Iceberg | — | — |
| **1** | DDL `bsi_cyber_advisories` + NiFi-Ingest + Trino-Smoke | Mittel | CDW-Deploy, Phase 0 |
| **2** | UC1 Trigger + Prompt + PDF-ANNEX | Mittel | Phase 1 |
| **3** | NBA Scoring + COAs + HITL-Tooltips | Mittel | Phase 1, Ontologie-Entwurf |
| **4** | Ontologie + CDV + Semantica-Export | Klein | Phase 3 |
| **5** | UI Advisories-API + Lagebild-Badge | Klein | Phase 1 |

```mermaid
flowchart LR
  P0[Phase 0 Legal]
  P1[Phase 1 NiFi DDL]
  P2[Phase 2 UC1]
  P3[Phase 3 NBA]
  P4[Phase 4 Ontology]
  P5[Phase 5 UI]
  P0 --> P1
  P1 --> P2
  P1 --> P3
  P1 --> P5
  P3 --> P4
```

**Empfohlene PR-Reihenfolge (kleine Diffs):**

1. `feat/bsi-advisory-ddl-nifi` — DDL + Processor + Trino-Testskript  
2. `feat/uc1-bsi-sitrep-context` — UC1  
3. `feat/nba-bsi-coas` — UC2  
4. `feat/ontology-cyber-hybrid` — YAML + JSON seeds  
5. `feat/ui-bsi-advisories` — triton-ui  

---

## 9. Konfiguration (Umgebungsvariablen)

| Variable | Komponente | Zweck |
| :-- | :-- | :-- |
| `LAGEBILD_BSI_CONTEXT` | UC1 CML | BSI-Abschnitt im SITREP |
| `BSI_ADVISORY_FEEDS` | NiFi | JSON-Liste von Feed-URLs |
| `NBA_BSI_HYBRID_BONUS` | UC2 | Score-Inkrement (Integer) |
| `KRITIS_HARBOUR_YAML` | UC1/NBA | Liste deutscher Häfen für Trigger |

Dokumentation ergänzen in: [`cai-workbench/situation-awareness/.env.example`](../cai-workbench/situation-awareness/.env.example), [`scripts/cml/triton-project.env.example`](../scripts/cml/triton-project.env.example).

---

## 10. Tests & Nachweise

| Ebene | Kommando / Artefakt |
| :-- | :-- |
| UC1 | `situation-awareness/tests/test_bsi_context.py` (Trigger-Klassifikation) |
| NBA | `next-best-action/tests/test_bsi_hybrid_scoring.py` |
| NiFi | `nifi-processors/tests/test_bsi_advisory_ingest.py` (HTTP-Mock) |
| E2E Demo | Greifswald + DAS threat + GPS jamming → elevated NBA score + SITREP BSI annex |

Walkthrough: Screenshot Lagebild-Badge + NBA COA + SITREP-PDF-Ausschnitt (`walkthrough-artifacts` Skill).

---

## 11. Risiken & Mitigation

| Risiko | Mitigation |
| :-- | :-- |
| LLM erfindet Meldepflichten | Nur vorab geladene **Advisory-Zeilen** im Prompt; Disclaimer „Showcase — keine Rechtsberatung“ |
| Feed-Ausfall / Rate-Limit | NiFi Retry + letzter erfolgreicher Stand in Iceberg |
| Schema-Drift CERT-Bund | Parser-Versionierung + `content_sha256` Dedupe |
| Jahresbericht veraltet | `source_feed=bsi_lagebericht` mit `published_at`; taktische Feeds für Aktualität |
| Agenten ohne RAG | Kurze Advisory-Liste per Trino in Agent-Prompt (`format_advisory_context`) |

---

## 12. Nächste konkrete Schritte (Sprint 0)

1. DDL-Review mit [`cdw-analyse/TRINO_SETUP_RUNBOOK.md`](../cdw-analyse/TRINO_SETUP_RUNBOOK.md) → Tabelle anlegen.  
2. Stub `bsi_advisory_ingest.py` mit Recorded-HTTP-Fixture (kein Live-Netz in CI).  
3. Ticket UC1: `classify_triggers()` gegen [`sample_lagebild.csv`](../cai-workbench/data/lagebild/sample_lagebild.csv).  
4. Optional: jährliche Lagebericht-Summary-Zeilen manuell als Seed-SQL in `bsi_cyber_advisories` (Dev).  

---

*Showcase / Training — NATO UNCLASSIFIED. BSI-Texte nur in der jeweils veröffentlichten Form verwenden; nationale Meldeverfahren im Einsatz über behördliche Kanäle, nicht über Triton automatisieren.*