# Implementierungsplan: Data Labelling (STANAG 4774/4778, SPIF, ADatP-5636, Apache Atlas)

Stand: Dezember 2026 · Repository: **Triton Baltic Sea Observer**  
Verwandte Pläne: [C2SIM](./IMPLEMENTIERUNGSPLAN_C2SIM_TRITON.md) · [Mission SAP](./IMPLEMENTIERUNGSPLAN_MISSION_SAP.md) · [NBA Governance](../cai-workbench/next-best-action/IMPLEMENTIERUNGSPLAN.md) · [NiFi STANAG](../nifi-processors/upload/README.md) · [Ontologie](../ontology/README.md)

---

## 1. Executive Summary

Triton transportiert heute **fachliche** Klassifikationen (LAS-Punktklassen, DAS-`threat_class`, AIS-`Risk Classification`, STANAG-Nachrichteninhalte) und **Governance-Artefakte** (NBA Phase 7 PROV-Bundle), aber **keine** formalisierte **Vertraulichkeits-Metadatenlabels** nach **STANAG 4774** mit **SPIF-gestützter** Erzeugung/Prüfung und **STANAG-4778-Bindung** an Datenobjekte. Auf der CDP-Seite fehlt die durchgängige Kette **Atlas Lineage → Tag-Propagation → Ranger TagSync (TBAC / Spaltenmaskierung)** für den `defense`-Katalog.

**Ziel:** Datenzentrisches Schutzmodell (**ADatP-5636** zusammen mit ACP-240, ADatP-5674) im Showcase verankern:

| Schicht | Mechanismus | Triton-Bezug |
| :---- | :---- | :---- |
| Policy | **SPIF** (XMLSPIF v2.1/v3.0) | Demo-Policy `governance/spif/triton_baltic_demo.spif.xml` |
| Label-Syntax | **STANAG 4774** (XML/JSON) | Python-Hilfsmodul `nifi-processors/upload/stanag_confidentiality_label.py` |
| Binding | **STANAG 4778** (encapsulating / embedded / detached) | NiFi-Subflow + S3-Sidecar / Kafka-Header |
| Lakehouse | **Apache Atlas** + Iceberg-Scanner | CDP Data Catalog, `defense.*` |
| Enforcement | **Ranger TagSync** | TBAC + Maskierung auf Trino/Impala/Hive |

**Abgrenzung zum Ist:** `lidar.classification` und `payload_object_classification` sind **Sensor-/Objekttypen**, keine NATO-Vertraulichkeitslabels. NBA `governance_bundle.json` ist **Provenance/Audit**, kein Ersatz für 4774/4778.

---

## 2. Normative Bausteine (Kurzreferenz)

### 2.1 STANAG 4774 — Confidentiality Metadata Label Syntax

Maschinenlesbare Labels mit u. a.:

- **PolicyIdentifier** — NATO, national oder Koalition (OID/URI)
- **Classification** — z. B. `NATO UNCLASSIFIED`, `NATO RESTRICTED`, `NATO SECRET`, `COSMIC TOP SECRET`
- **Category** / **Qualifier** — ergänzende Markierungen
- **ReleasableTo** — Freigabemarkierungen (Länder-/Organisationsfreigaben)
- **Portion marking** — granulare Auszeichnung auf Teilbereichsebene (Text/Binary-Segmente)

Triton-Lieferformat für Streaming/Lakehouse: **JSON** (4774-konformes Profil); Archiv/AAR optional **XML**.

### 2.2 SPIF — Security Policy Information File

SPIF definiert die **erlaubten** Klassifikationen, Kategorien und **Kompositionsregeln** (welche Markierungen dürfen kombiniert werden). Labels werden **nur** aus SPIF-Einträgen abgeleitet; Validierung vor Publish.

### 2.3 STANAG 4778 — Metadata Binding Mechanism

Bindet Label (+ optional weitere Security-Metadaten) **formal** an die Nutzdaten:

| Modus | Einsatz in Triton |
| :---- | :---- |
| **Embedded** | FlowFile-Attribute, Kafka-Record-Header, Felder in NDJSON-Zeilen |
| **Encapsulating** | Wrapper-Container (JSON-Envelope um Payload in Kafka) |
| **Detached** | Sidecar `.label.json` neben LAS/HDF5 in S3; Referenz über `hadoop_file_url` |

**BDO (Binding Data Object):** Vererbungsregeln — Kind-Objekte (Iceberg-Partition, abgeleitete Flink-Sinks) **dürfen Label nicht absenken**; Aggregation nimmt **Maximum** der Input-Labels.

**Kryptografische Bindung (Showcase):** Demo mit **SHA-256** über kanonische Nutzdaten + Label-JSON und optionalem **JWS**-Stub; Produktion: HSM/PKI gemäß nationaler Vorgabe.

### 2.4 ADatP-5636

Ergänzt das **datenzentrische** Schutzmodell: Schutz folgt dem **Datenobjekt** durch Ingestion, Transformation und Auswertung — passend zu NiFi → Iceberg → Trino/CDV/CML.

---

## 3. Ist-Analyse Triton

```mermaid
flowchart LR
  subgraph ingest [Ingestion — heute]
    AIS[AIS Simulator]
    LID[LidarSimulator]
    DAS[DasCableAcousticSimulator]
    STG[StanagMessageGenerator]
  end
  subgraph meta [Metadaten — fachlich]
    RISK[Risk Classification UpdateAttribute]
    LAS[lidar.classification]
    DAST[das.threat_class]
    MSG[message_type / stanag.*]
  end
  subgraph store [Speicher]
    K[Kafka]
    S3[S3 LAS/HDF5]
    ICE[Iceberg defense.*]
  end
  AIS --> RISK --> K
  LID --> LAS --> S3
  DAS --> DAST --> S3
  STG --> MSG --> K
  K --> ICE
  S3 --> ICE
```

| Datenstrom | NiFi-Einstieg | Relevante Attribute/Spalten | Vertraulichkeitslabel heute |
| :---- | :---- | :---- | :---- |
| AIS | `ShipSimulationRoutesGemini.py` | `risk.*` nach **Risk Classification** | ❌ |
| LiDAR | `LidarSimulator.py` | `lidar.*`, Iceberg `classification` | ❌ (nur LAS-Klasse) |
| DAS | `DasCableAcousticSimulator.py` | `das.*`, `threat_class` | ❌ |
| STANAG | `STANAGSimulator.py` | `message_*`, NDJSON | ❌ |
| NBA / CML | `governance_export.py` | PROV, SHA-256 Artefakte | ❌ (Audit, nicht 4774) |

**Flow-Exporte:** `nifi-flow/proj_triton-version-11.json`, `proj_triton_showcase-version-2.json` — **Risk Classification** nur im AIS-Zweig.

---

## 4. Soll-Architektur

```mermaid
flowchart TB
  subgraph policy [Policy layer]
    SPIF[SPIF Demo Policy]
    VAL[Label validate / compose]
  end
  subgraph nifi [NiFi — Confidentiality Labelling PG]
    MAP[Feed → default classification map]
    LBL[stanag_confidentiality_label]
    B78[4778 bind embedded / detached]
  end
  subgraph stream [Streaming & Lake]
    K[Kafka headers + envelope optional]
    S3[S3 object + .label.json]
    ICE[Iceberg + label columns]
  end
  subgraph gov [CDP Governance]
    AT[Apache Atlas classifications]
    LIN[Lineage propagation]
    RG[Ranger TagSync TBAC]
  end
  SPIF --> VAL --> LBL
  MAP --> LBL --> B78
  B78 --> K
  B78 --> S3
  B78 --> ICE
  ICE --> AT --> LIN --> RG
```

### 4.1 Kanonisches Label-JSON (Zwischenschema)

Siehe Implementierung `build_confidentiality_label_json()` in `stanag_confidentiality_label.py`. Pflichtfelder für Triton-Pipelines:

| Feld | Beispiel (Demo) |
| :---- | :---- |
| `confidentialityLabelVersion` | `4774:2021` (Profilkennung Showcase) |
| `policyIdentifier` | `urn:nato:policy:triton-baltic-demo` |
| `classification` | `NATO RESTRICTED` |
| `releasableTo` | `["DEU", "POL", "NLD"]` |
| `portionMarkings` | optional bei STANAG-Textblöcken |
| `binding` | `{ "mechanism": "4778", "mode": "embedded", "dataHash": "sha256:…" }` |

Iceberg-Empfehlung: Spalten `conf_label_json` (STRING), `conf_classification` (denormalisiert für Ranger/Atlas), `conf_policy_id`, `conf_label_hash` — oder nur Sidecar + Atlas-Tag ohne DDL bis DL-2.

### 4.2 SPIF → Feed-Mapping (Demo-Policy)

| Feed | Default `classification` | Begründung Showcase |
| :---- | :---- | :---- |
| AIS zivil | `NATO UNCLASSIFIED` | Öffentlich-ähnliche Bewegungsdaten |
| AIS / Marine mit `side=BLUE` Mission | `NATO RESTRICTED` | Militärische Aufklärung |
| LiDAR (klassifiziertes Ziel) | `NATO RESTRICTED` | Aufklärungsprodukt |
| LiDAR „unclassified“ Demo-Flag | `NATO UNCLASSIFIED` | Schulungs-LAS |
| DAS ALARM (`das.alarm.level`) | `NATO SECRET` | Kritische Infrastruktur / Seekabel |
| STANAG POSREP/SITREP | `NATO RESTRICTED` | Ops Lage |
| STANAG MEDREP / LOGREQ | `NATO RESTRICTED` | Optional höher bei SPIF-Regel |

Regeln werden in SPIF als **classification items** + **rule sets** gepflegt; NiFi **Label Feed Profile** Property wählt SPIF-Rule-ID pro Process Group.

### 4.3 STANAG 4778 pro Artefakttyp

| Artefakt | Binding | Speicherort |
| :---- | :---- | :---- |
| Kafka NDJSON (AIS, STANAG) | **Embedded** — Feld `confidentialityLabel` pro Record | Topic + Iceberg Sink |
| LAS Punktwolke | **Detached** — `{basename}.label.json` | Gleicher S3-Prefix wie `.las` |
| DAS HDF5 | **Detached** oder **Embedded** Metadatengruppe (v2) | S3 + `das_cable_spectrogram_metadata.conf_label_hash` |
| Iceberg Snapshot | **BDO-Vererbung** | Atlas Classification auf Tabelle + Spalten-Tags |

**Matrix-/XMPP-Binding-Profil:** Für STANAG-Messaging optional zweites Profil (Label in XMPP-Envelope); Showcase priorisiert **Kafka + Lakehouse**.

---

## 5. Apache Atlas & Ranger (CDP)

### 5.1 Atlas

1. **Iceberg-Integration** — Catalog-Scanner für `defense`-Tabellen (Cloudera: Atlas Hive/Iceberg-Bridge).
2. **Typisierte Entitäten** — `hive_table`, `iceberg_table`, `kafka_topic`, `s3_object` (falls Connector).
3. **Classifications** — Atlas-Tags spiegeln `conf_classification`, z. B. `NATO_RESTRICTED`, `NATO_SECRET` (Naming ohne Leerzeichen für Ranger).
4. **Lineage** — NiFi → Kafka → Flink → Iceberg-Prozesslinien; **propagation** auf Downstream-Tabellen (aggregiertes Label = Max).

### 5.2 Ranger TagSync

1. Tag-Definitionen an SPIF/4774-Klassen koppeln.
2. **TBAC** — Policies „nur UNCLASSIFIED“ vs. „RESTRICTED+ cleared“ für Trino-Rollen `triton_analyst`, `triton_command`.
3. **Spaltenmaskierung** — z. B. `mmsi`, `geo_position_*` bei SECRET-Sinks maskieren; LiDAR-Metadaten ohne Rohtrack.

**Abnahme Showcase:** Benutzer ohne Tag `NATO_SECRET` erhält **keinen** Zugriff auf `das_cable_spectrogram_metadata`-Zeilen mit Alarm-Segment + korrekte Maskierung in CDV/Trino.

---

## 6. NiFi-Umsetzung (konkret)

### 6.1 Neue Process Group: `confidentiality-labelling`

Einfügen **downstream** der Generatoren, **upstream** von PutKafka / PutCDPObjectStore / PutDatabaseRecord:

| Schritt | Processor / Modul | Funktion |
| :---- | :---- | :---- |
| 1 | `ExecuteScript` / Python **ConfidentialityLabel** (geplant) oder `UpdateAttribute` + EL | SPIF-Rule-ID, Feed-Profil |
| 2 | `stanag_confidentiality_label.py` | JSON-Label bauen, SPIF validieren, Hash berechnen |
| 3 | **UpdateAttribute** | `conf.label.json`, `conf.classification`, `conf.data.hash` |
| 4 | **AttributesToJSON** (merge) | Embedded in Content oder Header-Map |
| 5 | Detached | **MergeContent** Sidecar + **PutS3Object** `.label.json` |

**Bibliothek (DL-0):** `nifi-processors/upload/stanag_confidentiality_label.py`  
**Demo-SPIF:** `governance/spif/triton_baltic_demo.spif.xml`  
**Tests:** `nifi-processors/tests/test_stanag_confidentiality_label.py`

### 6.2 Processor-Anpassungen (optional DL-1+)

| Processor | Änderung |
| :---- | :---- |
| `StanagMessageGenerator` | Property `Apply Confidentiality Label` → ruft Label-Builder, NDJSON-Feld |
| `LidarSimulator` | Attribute `conf.*` + Sidecar-Flag |
| `DasCableAcousticSimulator` | Höheres Default-Label bei `ALARM` |
| `ShipSimulationRoutesGemini` | SPIF-Rule von `risk.tier` abhängig |

Flow-Export nach Änderung: `nifi-flow/proj_triton-version-*.json` versionieren.

---

## 7. Ontologie & UI

| Artefakt | Aktion |
| :---- | :---- |
| `ontology/triton_defense_ontology.yaml` | Object-Property `confidentialityClassification` (getrennt von `classification`) |
| `ontology/mappings/*` | NiFi-Attribute `conf.classification` → Iceberg-Spalte |
| `triton-ui` | Badge in LiDAR/DAS-Detail (nur wenn Trino-Spalte vorhanden); **kein** Label-Leak in öffentlichen Demo-Samples |

NBA **governance_bundle** erweiterbar um Referenz `confidentialityLabelHash` (DL-3) — Verknüpfung Audit ↔ 4778.

---

## 8. Phasenplan

### DL-0 — Referenz & Tests (aktueller Sprint)

| Aufgabe | Deliverable |
| :---- | :---- |
| SPIF-Demo-Policy | `governance/spif/triton_baltic_demo.spif.xml` |
| Label-Bibliothek + Unit-Tests | `stanag_confidentiality_label.py` |
| Dieses Dokument | Abnahme Architektur |

**Akzeptanz:** `pytest nifi-processors/tests/test_stanag_confidentiality_label.py` grün; Beispiel-Label validiert gegen Demo-SPIF.

### DL-1 — NiFi Embedded Labels

| Aufgabe | Details |
| :---- | :---- |
| PG `confidentiality-labelling` in Showcase-Flow | AIS + STANAG NDJSON |
| Kafka Record Header `Confidentiality-Label` | Consumer Flink dokumentieren |
| Iceberg DDL optional `conf_*` Spalten | Migration in `cdw-analyse/` |

**Akzeptanz:** Trino `SELECT conf_classification FROM defense.ais_events_ice LIMIT 1` liefert SPIF-konformen Wert.

### DL-2 — Detached Binding (S3)

| Aufgabe | Details |
| :---- | :---- |
| Sidecar `.label.json` für LiDAR/DAS | Put-Reihenfolge: Daten → Hash → Label → Sidecar |
| Metadaten-Tabelle | `conf_label_hash`, URL Sidecar |

**Akzeptanz:** UI/Trino Join: LAS-URL + Label-JSON konsistent (Hash).

### DL-3 — Atlas Lineage + Tag-Propagation

| Aufgabe | Details |
| :---- | :---- |
| Atlas Classification Import (API/Script) | `scripts/governance/atlas_sync_conf_labels.py` (geplant) |
| Lineage-Regeln Max-Classification | Dokumentiert in Runbook |

**Akzeptanz:** Atlas zeigt Tag auf `defense.lidar_simulation_metadata` und abgeleiteter View.

### DL-4 — Ranger TBAC

| Aufgabe | Details |
| :---- | :---- |
| TagSync Job | Tags aus Atlas |
| Trino-Policies | Analyst vs. Command-Rolle |
| CDV Dataset | Respektiert Warehouse-Rolle |

**Akzeptanz:** Negativtest — SECRET-Zeile verweigert für UNCLASSIFIED-Rolle.

---

## 9. Risiken & Nicht-Ziele

| Risiko | Mitigation |
| :---- | :---- |
| SPIF/4774-Vollkonformität vs. Demo | Klare Profilkennung `triton-baltic-demo`; externes PKI nur DL-4+ |
| Doppel-Labeling (Ranger + Iceberg RLS) | Eine führende Quelle: NiFi → Atlas → Ranger |
| Performance NiFi (Hash großer LAS) | Hash über Metadaten + S3-ETag; voller Datei-Hash async |
| Verwechslung LAS-`classification` vs. 4774 | Ontologie + Spaltenprefix `conf_*` |

**Nicht-Ziele (Showcase):** Vollständiges nationales SPIF; COSMIC-Produktion; automatische Portion-Markierung in Freitext STANAG ohne NLP; öffentliche Freigabe klassifizierter Daten.

---

## 10. Glossar

| Begriff | Bedeutung |
| :---- | :---- |
| **TBAC** | Tag-Based Access Control (Ranger) |
| **SPIF** | Security Policy Information File |
| **BDO** | Binding Data Object (4778-Vererbung) |
| **Portion marking** | Teilbereichs-Auszeichnung innerhalb eines Dokuments |

---

## 11. Änderungshistorie

| Version | Inhalt |
| :---- | :---- |
| 2026-12 | Erstfassung aus Architekturvorschlag Data Labelling; DL-0 Bibliothek + SPIF-Demo |