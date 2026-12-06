# Implementierungsplan: Datenzentrierte Sicherheit (DCS) nach NATO-DCS-Architektur auf Triton / CDP

Stand: Dezember 2026 · Repository: **Triton Baltic Sea Observer**  
Normatives Zielbild: **NATO DCS Architektur- und Implementierungskonzept** (Apache Atlas + Apache Ranger, STANAG 4774/4778, C-M(2002)49) — Projektdokument, Grundlage dieses Plans.  
Verwandte Pläne: [**LiDAR DCS E2E (Pilot)**](./IMPLEMENTIERUNGSPLAN_DCS_LIDAR_E2E.md) · [NBA UC2](../cai-workbench/next-best-action/IMPLEMENTIERUNGSPLAN.md) · [Mission SAP](./IMPLEMENTIERUNGSPLAN_MISSION_SAP.md) · [NATO UI](../triton-ui/docs/UI_OVERVIEW.md) · [Ontology / Business Rules](./ONTOLOGY_BUSINESS_RULES.md)

## 1. Executive Summary

Triton betreibt heute ein **gemeinsames Lakehouse** (`iceberg.defense`: AIS, Flotten, STANAG-Surveillance, Buoys, LiDAR-Metadaten, NBA) mit **einheitlichem Lesezugriff** über Trino/Impala und die **triton-ui**-API — **ohne** MLS, Releasability, Mission Caveats oder DQ-Gates auf Plattformebene.

Dieser Plan beschreibt die **schrittweise Einführung datenzentrierter Sicherheit (DCS)** gemäß NATO-DCS-Konzept:

1. **Ingress/Egress** — STANAG 4778 an der Datenkante (NiFi), Extraktion 4774 + DQ in Spalten und Atlas-Tags.  
2. **Governance** — Vier Atlas-Classifications (`NATO_CLASSIFICATION`, `NATO_RELEASABILITY`, `NATO_MISSION`, `NATO_DATA_QUALITY`) inkl. Lineage-Propagation.  
3. **Enforcement** — Ranger Tag-Policies (Deny-First, High-Water-Mark), Row-Level Filter und Column Masking über **cm_trino** und **cm_hive** (Impala); RAZ für direkten Object-Storage.

**Leitprinzip:** Policies werden **einmal in Ranger** definiert und **an jeder Engine** durchgesetzt. Die **triton-ui** konsumiert Trino **mit Endnutzer-Identität** (kein technischer Superuser für Lagebild), damit Masking und RLS nicht umgangen werden.

**Scope-Abgrenzung (Betrieb):** **Kein Staging-Schema** — alle operativen Iceberg-Objekte leben in `iceberg.defense`; Ingest schreibt direkt dorthin. Ungültige 4778-Payloads landen nur in **Quarantine** (eigene Tabelle/Topic), nicht in einem Zwischenkatalog.

**Scope-Abgrenzung (Engines):** **Kein Apache Spark** im Triton-Betrieb — kein Spark Native FGAC, keine **CTAS-/Spark-Materialize-Jobs** für DCS. Atlas-Tags und `row_*`-Spalten werden beim **NiFi-/Flink-/NBA-Ingest** bzw. nach **DDL + manuellem Atlas-Tagging** gesetzt; Abfragen laufen über **Trino** (primär) und **Impala**.

**Scope-Abgrenzung (AIS):** **AIS-Daten gelten als öffentlich** (Broadcast-Maritime-Domain, vergleichbar *NATO UNCLASSIFIED* / OFFEN). Die Tabelle `ais_events_ice` und zivil simulierte AIS-Streams sind **außerhalb des DCS-Schutzumfangs**: keine 4774/4778-Pflicht am AIS-Ingest, keine `row_*`-Sicherheitsspalten, keine Ranger Row-Filter oder Column-Masks auf AIS-Koordinaten. DCS gilt für **militärische Aufklärung, NBA/HITL, STANAG-Lage, Flotten-Simulationen (nicht-öffentlich), LiDAR/Bojen-Sensorik und abgeleitete veredelte Produkte** — nicht für Roh-AIS.

---

## 2. Ist-Zustand Triton (Relevant für DCS)

| Schicht | Komponente | Pfad / Artefakt | DCS-Lücke |
| :---- | :---- | :---- | :---- |
| Ingest | NiFi Python / Flows | `nifi-processors/`, `nifi-flow/proj_triton*` | Keine 4778-Prüfung; keine normalisierten Sicherheits-Spalten |
| Lakehouse | Iceberg `defense` | `cdw-analyse/create_db_tables_*.sql`, `sql/nba_schema_*.sql` | Keine MLS-Spalten auf **geschützten** Tabellen; AIS bewusst ungeschützt (öffentlich) |
| Streaming | Flink CSA | `csa-flink/` | Keine Tag-Übernahme in abgeleitete Tabellen |
| Konsum | triton-ui API | `triton-ui/server/queries.js` | JDBC oft als Service-Account → Ranger sieht einen Nutzer |
| Konsum | CDV | `cdv/` | Dataset-scoped, keine Atlas-Tags |
| UC2 | NBA Pipeline | `cai-workbench/next-best-action/` | DQ-Scores UI-seitig; kein `qualityTier` vs C2-Gate in Ranger |
| Semantik | Ontology | `ontology/`, `cai-workbench/.../baltic_ontology.json` | Kein Mapping auf Atlas-Classifications |

---

## 3. Zielarchitektur (Drei Zonen — Triton-Mapping)

```
┌─────────────────────────────────────────────────────────────────────────────┐
│ ZONE 1 — INGRESS / EGRESS (NiFi + optional API-Proxy)                        │
│  • ValidateResourceBundle (STANAG 4778 / SPIF) — neuer Processor oder Java-NAR │
│  • Parse 4774 → FlowFile-Attrs + Iceberg-Spalten (Row-Level-Felder)         │
│  • DQ: admiraltyCode, qualityTier, validationStatus (STANAG 2591 / NCMS)      │
│  • Atlas REST: classify nach NiFi/Flink-PutIceberg (Processor oder Follow-up)   │
│  • Quarantine: nur fehlgeschlagene 4778/Label-Payloads (kein Promote-Pfad)      │
└─────────────────────────────────────────────────────────────────────────────┘
                                      │
                                      v
┌─────────────────────────────────────────────────────────────────────────────┐
│ ZONE 2 — ATLAS (Cloudera SDX)                                                │
│  • Typedefs: NATO_* Classifications (wie NATO-DCS-Doc §4.1)                 │
│  • Tags auf iceberg.defense.<table> + sensitive columns                       │
│  • Lineage: NiFi → Iceberg, Flink CSA → Iceberg (propagateTags wo aktiv)       │
└─────────────────────────────────────────────────────────────────────────────┘
                                      │ Ranger TagSync (Kafka)
                                      v
┌─────────────────────────────────────────────────────────────────────────────┐
│ ZONE 3 — RANGER (cm_trino, cm_hive, RAZ)                                      │
│  • User attrs: natoNationality, natoClearanceLevel, natoMissions,            │
│    natoMinDqTier, natoAssignedRegion (IdP UserSync oder Role Retriever)      │
│  • Deny-First Tag Policies: Clearance, Releasability, Mission, DQ             │
│  • Row-Level Filter auf gemischten MLS-Tabellen                               │
│  • Column Masking: Koordinaten, ELINT, Roh-Sensor bei Clearance/DQ-Mismatch    │
└─────────────────────────────────────────────────────────────────────────────┘
```

### 3.1 Ein Schema `iceberg.defense` (ohne Staging)

| Objekt | Zweck | Zugriff |
| :---- | :---- | :---- |
| `iceberg.defense.*` | Operative Iceberg-Tabellen (Ingest + DDL) | Ranger Tag-Policies + Default-Deny auf **neue** Tabellen bis Atlas-Tags synchronisiert |
| `iceberg.defense_quarantine` (oder Kafka-Topic) | Abgewiesene Ingest-Payloads (`binding_valid=false`, SPIF-Fail) | Nur Security/Ingest-Rolle; **kein** Lesen für Analysten |

**Ablauf ohne Staging:**

1. NiFi / Flink / NBA schreiben **direkt** nach `iceberg.defense.<table>` (wie heute).  
2. **Vor** breiter Analysten-Freigabe neuer Tabellen: Atlas-Classifications setzen → TagSync abwarten → Smoke-`SELECT` unter Test-Persona.  
3. Ranger **Default Deny** auf `iceberg.defense` für Gruppe `analysts`, explizites Allow nur für getaggte Entitäten (Tag-Based Allow ergänzt Deny-First aus §6).  
4. Neue Tabellen (selten, per `run_trino_ddl.py`): nach `CREATE TABLE` **Atlas classify** vor Analysten-Freigabe — kein Spark-Workflow.

**Zero-Day-Fenster (TagSync-Latenz):** Mitigation über Default-Deny + blockierende Atlas-Klassifizierung im Ingest-Processor — **nicht** über Schema-Promotion.

---

## 4. Kritische Tabellen und Tag-Defaults (Triton)

### 4.0 Öffentliche Daten (kein DCS)

| Tabelle | Inhalt | DCS |
| :---- | :---- | :---- |
| `ais_events_ice` | Öffentliches / Broadcast-AIS (Zivilverkehr, Demo-Simulation) | **Kein Schutz** — Atlas optional nur `NATO_CLASSIFICATION` Level `0` (NU) zur Lineage-Kennzeichnung; **keine** Ranger-Tag-Policies |
| `baltic_sea_harbours` | Referenz-Häfen | Kein Schutz |
| Öffentliche Sanktions-/Listen-Referenzen | `sanctioned_vessels` (policy nach Quelle; keine Koordinaten-Sensitivität) | Nur `NR` wenn Listeninhalt national eingestuft — nicht AIS-bezogen |

**Hinweis:** Militärische Positionen in Triton laufen **nicht** als geschütztes AIS, sondern über **eigene Tabellen** (DEU/RUS-Flotte, STANAG-/Marine-Simulatoren, NBA-Alerts). AIS darf im Lagebild **parallel** zu geschützten Layern angezeigt werden; Joins müssen verhindern, dass geschützte Spalten über AIS-Queries indirekt leaken (siehe §6.3).

**Deutsche Marine (DEU):** Lagebild `/api/fleet-positions` und `german_navy_mission_engine` / `MarineShipSimulator` speisen **`marine_vessel_status`** (numerisch `Latitude`/`Longitude`) und STANAG **`maritime_surveillance_reports.message_position`** (Textzeile `POSITION/…`, im Repo typisch `LAT …°N, LON …°E`). Die View **`marine_messages`** leitet daraus `message_latitude` / `message_longitude` per Regex — DCS muss **beide Darstellungen** (non-lat-String **und** abgeleitete Koordinaten) in derselben Column-Group behandeln, nicht nur `ais_events_ice`.

### 4.1 Tabellen mit MLS-Relevanz

| Tabelle | Inhalt | Tabellen-Tag (Initial) | Spalten-Gruppen (Column-Group ABAC) |
| :---- | :---- | :---- | :---- |
| `marine_vessel_status` | **DEU Marine** — AIS-ähnliche Tracks (NiFi `MarineShipSimulator`) | `NC`–`NS`, `REL` mit DEU/NATO-Übung | `latitude`, `longitude` + Telemetrie-Spalten (§4.3) |
| `german_navy_fleet` | DEU Stammdaten (Klasse, Name, MMSI, Besatzung) | `NR`–`NC` | `besatzung`, ggf. MMSI — **keine** Geo-Spalten |
| `maritime_surveillance_reports` | STANAG Lage / Marine-Funk (DEU + Übung) | `NC`–`NS` je Label | **`message_position`** (non-lat Text), `message_text`, `message_subject`; abgeleitet in View `message_latitude`/`message_longitude` |
| `rus_naval_fleet_positions` | Synthetische Rot-Flotte (nicht öffentliches AIS) | `NS`, nationale REL enger | `latitude`, `longitude` + `mmsi` + `event_timestamp` + `speed` + `course` |
| `nba_incidents` | HITL-Fälle | dynamisch pro Incident | `decision_record_json`, Koordinaten aus Alert |
| `nba_coa_runs` | COA-Matrix | ≥ Incident-Level | Sim-Parameter mit präziser Geo |
| `lidar_simulation_metadata` | LAS-Metadaten **gemischt** (zivil + militärisch) | Tabellen-Tag `NU`/`NR`; **RLS nur auf geschützten Zeilen** (§4.5) | `center_lat`, `center_lon`, `hadoop_file_url` nur wenn `lidar_access_tier=PROTECTED` |
| `bojen_*` / Sensor | MAD-Bojen | `NR`, `DQ=2` | `geo_position_lat`, `geo_position_lon` |
| `vessel_outliers` | Aufklärungsprodukt (abgeleitet) | `NC`–`NS` je Regel | Koordinaten nur insofern nicht rein aus öffentlichem AIS replizierbar — Fokus auf **Bewertung/ELINT-Felder** |

### 4.2 Row-Level-Spalten (denormalisiert für Ranger RLS)

**Nicht** auf `ais_events_ice`. Für gemischte MLS in **geschützten** Iceberg-Tabellen (NATO-DCS §6.4) additive Spalten — befüllt beim Ingest aus 4774/DQ:

| Spalte | Typ (Trino/Iceberg) | Quelle |
| :---- | :---- | :---- |
| `row_classification_level` | `integer` | `NATO_CLASSIFICATION.classificationLevel` (0–4) |
| `row_releasable_to` | `varchar` | kommagetrennte STANAG-1059-Codes |
| `row_mission_code` | `varchar` | `NATO_MISSION.missionCode` oder NULL |
| `row_quality_tier` | `integer` | `NATO_DATA_QUALITY.qualityTier` (1–3) |
| `row_binding_valid` | `boolean` | Ergebnis 4778 an der Ingress-Kante |
| `row_admiralty_code` | `varchar` | z. B. `B2` |

**Indexierung:** Trino/Iceberg Hidden Partition oder Sortierung auf `row_mission_code`, `row_classification_level` wo Abfragen häufig filtern (Lagebild-Zeitfenster).

DDL-Lieferort (geplant): `cdw-analyse/sql/dcs_row_security_columns.sql`.

**LiDAR-Ausnahme:** Zivile Szenen (`classification` ∉ `{0,6,7,8,9}`) haben **keine** MLS-Zeilenattribute — nur Standard-**Row-Level-Filter** auf der Iceberg-Tabelle (§4.5), kein separates Tag-Modell nötig.

### 4.5 LiDAR: selektive Row-Level Security (militärisch / unklassifiziert vs. zivil)

Triton speichert LiDAR in **`defense.lidar_simulation_metadata`** (Trino/Iceberg) und LAS-Dateien unter **`hadoop_file_url`** (S3). Die **Objektart** steht in `classification` (LAS/ASPRS-Simulator-Code) und `vessel_type` — definiert in `ontology/enums/lidar_classification_codes.yaml` und `nifi-processors/upload/lidar_vessel_geometry.py` (`VESSEL_TYPE_CODES`).

#### 4.5.1 Klassifikationsmatrix (Repository-Stand)

| `classification` | `vessel_type` (Beispiel) | DCS |
| :---- | :---- | :---- |
| `6`–`9` | `corvette`, `frigate`, `submarine`, `landing_ship` | **Geschützt** (militärisch) |
| `0` | `undefined` / leer (`LidarSimulator` „never classified“, ~10 % Hafennähe) | **Geschützt** (unklassifizierter Kontakt — kein Zivil-Release) |
| `1`–`5`, `11` | `oil_tanker`, `gas_tanker`, `container_ship`, `ferry`, `sailing`, `fishing_boat` | **Offen** — **kein** MLS/RLS (wie öffentliches AIS-Niveau) |
| `10` | Wasseroberfläche (Sea-Surface-Punkte) | Offen (kein Szenen-Geheimnis) |

**Nicht geschützt** sind ausdrücklich zivile Typen (Segelboot `sailing`, Tanker `oil_tanker`/`gas_tanker`, Ferry, Container, Fischerboot). **Geschützt** sind militärische Typen und **unklassifizierte** Einträge (`classification=0`), damit keine militärischen „dark contacts“ über offene LiDAR-Metadaten leaken.

**ML-Spalten:** `predicted_vessel_type` / `model_confidence` — wenn Inference „corvette“ o. Ä. liefert, Ingest auf `PROTECTED` heben (oder Zeile bis Analysten-Review nicht freigeben).

#### 4.5.2 Ingest: Releasable To im **NiFi-Processor** (FlowFile-Attribute)

**Kein** Ranger-/Trino-Nearest-Land zur Laufzeit (zu langsam). Die **Releasable-To-Liste wird einmal beim Ingest** gesetzt und in Iceberg persistiert.

| Situation | Verhalten |
| :---- | :---- |
| `classification` 1–5, 10, 11 (zivil) | Keine `dcs.*`-Attribute → Iceberg `row_*` = `NULL` |
| `classification` 0, 6–9 | Processor setzt Attribute (siehe unten) → Iceberg `row_*` |

**Implementierung (Repo):** `nifi-processors/upload/lidar_dcs_attributes.py` — in-memory **Baltic-Harbour-Seeds** (Haversine, ~15 Referenzpunkte), aufgerufen aus **`LidarSimulator.py`** nach Szenenerzeugung.

| FlowFile-Attribut | Iceberg-Spalte | Wert (MLS) |
| :---- | :---- | :---- |
| `dcs.row_classification_level` | `row_classification_level` | `3` (GEHEIM / NS) |
| `dcs.row_releasable_to` | `row_releasable_to` | z. B. `NATO,DEU` (immer `NATO` + genau ein nächster Trigraph, Komma) |
| `dcs.row_near_country` | `row_near_country` | z. B. `DEU` |
| `dcs.mls_applies` | (Audit) | `true` |

**NiFi-Flow:** `AttributesToJSON` / PutRecord / Iceberg-Writer um obige `dcs.*`-Keys erweitern (neben `lidar.center.lat`, `lidar.classification`, …). Optional später: 4774-Label überschreibt `dcs.row_releasable_to`.

**Kein** SQL-`CROSS JOIN` auf `baltic_sea_harbours` im Abfrage- oder Ranger-Pfad — nur Processor-Zeit O(Seeds) pro LAS.

#### 4.5.3 Standard Ranger Policy (Row-Level Filter, `cm_trino`)

**Ja — umsetzbar mit der normalen Ranger Resource Policy** (Tabelle `iceberg.defense.lidar_simulation_metadata` → Row Filtering), **ohne** LiDAR-spezifische Tag-Policies. Nutzer-Clearance kommt aus **Role Retriever / UserSync** (`natoClearanceLevel` in Rolle `natoClearanceLevel.3` = GEHEIM/NS).

Filterlogik (equivalent NATO-DCS §6.4):

```sql
-- Zivile LAS-Metadaten: immer sichtbar
classification NOT IN (0, 6, 7, 8, 9)
OR (
  classification IN (0, 6, 7, 8, 9)
  AND row_classification_level <= COALESCE(CAST(NULLIF('${{USER.natoClearanceLevel}}', '') AS INT), -1)
  AND row_classification_level IS NOT NULL
  AND (
    contains(split(row_releasable_to, ','), '${{USER.natoNationality}}')
    OR contains(split(row_releasable_to, ','), 'NATO')
  )
)
```

| Prüfung | Bedeutung |
| :---- | :---- |
| `classification IN (0,6,7,8,9)` | Nur militärische / unklassifizierte Objekte unterliegen RLS |
| `row_classification_level <= natoClearanceLevel` | Nutzer braucht mind. **3** für GEHEIM-Zeilen (`natoClearanceLevel.3`) |
| `releasable_to` ∩ `natoNationality` | Partner **SWE** sieht Kontakt vor Schweden (`NATO,SWE`), nicht nur `NATO,DEU`-Szenen (über `NATO`-Token) |

**Ergänzend (optional):** Tag-Based Deny auf Spaltengruppe `center_lat`/`center_lon`/`hadoop_file_url` — gleiche `classification`-Bedingung in Mask-Policy oder nur Row-Filter (einfacher).

**Column Masking:** Nur wenn Zeile sichtbar, aber Spalten-Clearance &gt; User (selten bei LiDAR) — sonst reicht Row-Filter + `hide-inaccessible-columns`.

#### 4.5.4 Object Store (LAS) — RAZ + API

| Pfad | Heute | DCS |
| :---- | :---- | :---- |
| Metadaten | `triton-ui` `lidarScans` ohne User-RLS | Trino mit Endnutzer → Ranger filtert Zeilen |
| LAS-Bytes | `fetchLidarPointsFromS3` / `lidar-las-bridge.py` liest S3 nach URI | **Vor** LAS-Read: Metadaten-Zeile sichtbar laut Ranger (`classification` + Clearance/REL); **RAZ** auf Bucket empfohlen |

Zivile LAS (`OPEN`) bleiben für alle konsumierbar; militärische/unklassifizierte nur mit passender Identität.

#### 4.5.5 Ist-Lücke im Repo

- Keine Spalten `row_classification_level` / `row_releasable_to` / `row_near_country` in `create_db_tables_trino.sql`.  
- `queries.js` `lidarScans` liefert **alle** Zeilen an die UI.  
- S3-Bridge prüft **nicht** DCS-Tier.

→ Umsetzung in Phase DCS-1 (DDL) + DCS-4 (`lidar.js` Gate). Referenz-SQL: `cdw-analyse/sql/dcs_lidar_rls_policy.sql`.

### 4.3 Deduction / Inferenzschutz (Geo)

Umsetzung **ausschließlich über Ranger Column Masking** (NATO-DCS §7), nicht über clientseitiges Runden:

| Situation | Masking-Strategie |
| :---- | :---- |
| Clearance &lt; Spalten-`classificationLevel` | `Nullify` auf Lat/Lon (und korrelierende Telemetrie in derselben Column-Group) |
| `qualityTier` &lt; `natoMinDqTier` des Nutzers | `Nullify` oder Custom UDF **Koordinaten auf 0,1°** (nur wenn Policy explizit „deduct“ statt „hide“ verlangt) |
| Hash-Masking auf STANAG-1059-Codes | **Verboten** (Rainbow-Risiko) → `Nullify` oder gesalzene UDF |

**Column-Group:** Auf **geschützten** Tabellen (§4.1) dieselben `NATO_CLASSIFICATION` / `NATO_DATA_QUALITY`-Tags auf `latitude`, `longitude`, `speed`, `course`, `event_timestamp`, `mmsi` — verhindert Triangulation nach Nullify nur einer Spalte. **Nicht anwenden auf öffentlichem AIS.**

**Non-lat Position (DEU STANAG):** Ranger maskiert zusätzlich **`message_position`**, **`message_text`** und (wenn exponiert) **`message_latitude`/`message_longitude`** in `marine_messages` — sonst lässt sich Geo aus dem Klartext `POSITION/LAT …` oder der View trotz Masking der numerischen `marine_vessel_status`-Spalten rekonstruieren (§7 Inferenz). Custom UDF-Masking auf `message_position` optional: nur Freigabe-Stufe „Area/Harbor name“ ohne Gradwerte.

---

## 5. Identität und Benutzerattribute

### 5.1 Produktion (empfohlen)

Ranger UserSync aus IdP (`ranger.usersync.ldap.user.otherattributes`):

`natoNationality`, `natoClearanceLevel`, `natoMissions`, `natoMinDqTier`, `natoAssignedRegion`

Mapping STANAG 1059: `DEU`, `SWE`, `DNK`, … — konsistent mit `Releasable To` in Labels.

### 5.2 Demo / Lab (Triton Showcase)

Ranger **Role Retriever** (`RangerMultiSourceUserStoreRetriever`, Ranger ≥ 2.8.0):

| Ranger-Rolle | Attribut | Demo-Persona |
| :---- | :---- | :---- |
| `natoNationality.DEU` | `natoNationality=DEU` | Vollanalyst DEU |
| `natoNationality.SWE` | `natoNationality=SWE` | Koalitionspartner |
| `natoClearanceLevel.3` | Clearance NS | |
| `natoMinDqTier.2` | sieht ab CORRELATED | C2-Lagebild |
| `natoMissions.TRITON-BALTIC-26` | Übungs-Caveat | analog `nba-decision-record-sample` |

**Vier-Augen:** Rollen `natoClearanceLevel.*` nur über Sicherheitsprozess — im Repo nur Dokumentation + Lab-Rollen.

### 5.3 triton-ui

| Heute | Ziel |
| :---- | :---- |
| `TRINO_USER` / Passwort technisch | **OIDC/LDAP-Delegation**: Trino JDBC mit **Endnutzer** + Passwort/Token; oder Trino **impersonation** mit Ranger-Audit |
| Keine Attributübergabe | Session → gleiche Identität wie Ranger UserSync |

Akzeptanz: Gleiche SQL-Abfrage als `DEU`-Analyst vs `SWE`-Partner liefert **unterschiedliche** Zeilenanzahl und **maskierte** Koordinaten — ohne UI-Code-Änderung außer Auth.

---

## 6. Ranger-Policies (Implementierungsartefakte)

### 6.1 Service-Definitionen

| Service | Triton-Nutzung |
| :---- | :---- |
| `cm_trino` | triton-ui, CDV (Trino), CML JDBC, NBA-Pipeline |
| `cm_hive` | Impala / CDV-Fallback |
| `cm_tag` | Alle Tag-Based Deny/Mask Policies |
| RAZ | Block direkter S3/HDFS auf Iceberg-Pfad ohne Engine |

### 6.2 Policy-Paket (Export unter Repo)

Geplante Vorlagen (manuell in Ranger importieren oder über Ranger REST in CI):

`cdw-analyse/ranger/policies/`

| Datei | Inhalt |
| :---- | :---- |
| `tag_deny_classification.json` | NATO-DCS Beispiel §6.2 — Clearance Deny |
| `tag_deny_releasability.json` | STANAG 1059 Schnittmenge + Region |
| `tag_deny_mission.json` | Mission Caveat |
| `tag_deny_data_quality.json` | `qualityTier` vs `natoMinDqTier` |
| `mask_classification_coordinates.json` | `ctx.tagAttr` + `Math.max` High-Water-Mark |
| `row_filter_nba_incidents.sql` | Parameter `USER.nato*` für `nba_incidents` / Surveillance |

Policy-Namen mit Präfix `01_`, `02_` für lexikographische Masking-Priorität (NATO-DCS §6.3).

### 6.3 High-Water-Mark bei Joins (AIS + geschützte Produkte)

Lagebild und NBA-SQL joinen häufig **öffentliches AIS** mit **geschützten** Tabellen (`nba_incidents`, Outliers, STANAG):

- AIS-Seite: **keine** Tags / kein Masking.  
- Geschützte Seite: volle Atlas-Tags + Ranger Deny/Mask.  
- **Joins / SQL-Views (Trino):** Keine neuen Materialize-Tabellen nötig; wo Views geschützte Felder exponieren, in Atlas taggen. AIS-Spalten bleiben untagged (NU). Lineage aus NiFi/Flink-Sinks, nicht aus Spark-CTAS.

Testfall (Pflicht): `SELECT` mit Join `ais_events_ice` + `nba_incidents` → Partner ohne Mission/Clearance sieht **volles AIS**, aber `decision_record_json` / Incident-Koordinaten **maskiert oder Zeile gefiltert** — kein Leak über JOIN-Selektion auf geschützte Spalten.

---

## 7. Ingress: NiFi und STANAG-Simulatoren

### 7.1 Bestehende Bausteine

| Modul | Nutzung für DCS |
| :---- | :---- |
| `STANAGSimulator.py` / `stanag_message_engine.py` | Erweiterung: 4774-Label-Fragment im FlowFile |
| `proj_triton` Surveillance Report | AttributesToJSON → später Label + 4778-Signatur (Demo: Stub-Validator) |
| Iceberg Writer | Ziel `iceberg.defense` (direkt) |

### 7.2 Neue / erweiterte Processors (Backlog)

1. **`Stanag4774Extract`**: XML/JSON Label → Attributes `dcs.classificationLevel`, `dcs.releasableTo`, `dcs.missionCode`.  
2. **`Stanag4778Verify`**: binding_valid; bei Fail Route to `quarantine` Relationship.  
3. **`AtlasClassifyEntity`**: Nach PutIceberg REST `POST .../entity/classifications` (Pflicht vor Freigabe neuer Tabellen).  
4. **`DcsIngestGate`**: Optional — blockt NiFi-Relationship `success` wenn Atlas-Pflicht-Tags fehlen (Alert an Betrieb, kein Staging).

Lab-Modus: Signaturprüfung mit Testkeystore; Produktion: HSM / nationale PKI-Anbindung (außerhalb Repo).

### 7.3 DQ beim Ingest

| Quelle | `qualityTier` | `admiraltyCode` |
| :---- | :---- | :---- |
| NiFi Simulator | 1 `RAW_UNVERIFIED` | `D4` / `F6` |
| Flink Outlier (korreliert, **nicht** Roh-AIS-Replay) | 2 `CORRELATED` | `B3` |
| NBA HITL approve + zweite Quelle | 3 `VERIFIED_GOLD` | `A1` |

NBA `alert_detector` setzt bei Persistenz `row_quality_tier` — Upgrade auf 3 nur nach HITL-Workflow (bestehendes `approved_coa_id` als Gate).

---

## 8. Konsumenten: UI, CDV, NBA, Agenten

| Konsument | DCS-Maßnahme |
| :---- | :---- |
| **Lagebild** (`triton-ui`) | Endnutzer-Trino; `hide-inaccessible-columns=true` in Trino-Session |
| **NBA HITL** | Incidents mit `row_*`; COA-Approve nur wenn `row_binding_valid` und DQ ≥ Schwelle |
| **CDV** | Connection als **personalisiertes** CDP-Konto; keine geteilten Admin-Creds |
| **CML / CrewAI** | JDBC **Trino** mit Endnutzer-/Job-Identität (wie NBA); Agents nur `natoMinDqTier` ≥ konfiguriert — **kein Spark** |
| **Egress** (SITREP PDF, Semantica) | Export-Service neu: 4778-Encapsulated Bundle; filtert vor Export wie Ranger |

**Agenten-Tab:** Kein Bypass — Tools (`mcp iceberg query`) mit **gleicher** Ranger-identität; **öffentliches AIS** darf in LLM-Kontext; **NBA/STANAG/FLotten** nur gemäß Clearance/DQ (Gate Phase 8 verschärfen).

---

## 9. Phasenplan (Implementierung)

### Phase DCS-0 — Foundation (1 Sprint, rein dokumentarisch + Lab-Checkliste)

| # | Arbeitspaket | Deliverable |
| :-- | :---- | :---- |
| 0.1 | CDP-Versionen prüfen (Ranger 2.8+, Trino Atlas-Plugin, Impala Masking) | `docs/DCS_PLATFORM_PREREQUISITES.md` (Kurzcheck) |
| 0.2 | Inventar `iceberg.defense` Tabellen → DCS-Kritikalität | Abschnitt 4 dieses Dokuments (pflegen) |
| 0.3 | Service-Accounts inventarisieren (NiFi, UI, CML) | Tabelle „technical vs human“ |

### Phase DCS-1 — Atlas-Taxonomie & Quarantine (2 Sprints)

| # | Arbeitspaket | Deliverable |
| :-- | :---- | :---- |
| 1.1 | Atlas typedef REST (NATO_* Classifications) | `cdw-analyse/atlas/nato_dcs_typedefs.json` |
| 1.2 | Quarantine-Tabelle/Topic + Runbook (kein Staging-Schema) | DDL `defense_quarantine` + NiFi-Route |
| 1.3 | DDL `row_*` + Geo-REL auf `lidar_simulation_metadata`; Ranger **Standard**-RLS auf `classification` 0,6–9 (§4.5.3) | `sql/dcs_row_security_columns.sql`, `sql/dcs_lidar_rls_policy.sql` |
| 1.4 | Manuell: Tags auf 2 Pilot-Tabellen in Lab-Atlas (z. B. NBA + STANAG; AIS nur NU-Kennzeichnung) | Testreport |
| 1.5 | Ranger Default-Deny auf `iceberg.defense` für Analysten-Gruppe | Policy-Export + Test |

### Phase DCS-2 — Ranger Policies & Identität (2–3 Sprints)

| # | Arbeitspaket | Deliverable |
| :-- | :---- | :---- |
| 2.1 | UserSync oder Role Retriever Demo-Rollen | Ranger-Screenshot + Export JSON |
| 2.2 | Deny-Policies Clearance, REL, Mission, DQ | `cdw-analyse/ranger/policies/*` |
| 2.3 | Row-Level Filter + Coordinate Masking Pilot | SQL + Mask auf `latitude`/`longitude` |
| 2.4 | Trino-Regression: DEU vs SWE vs C2-Persona | `cdw-analyse/sql/dcs_policy_regression.sql` |

### Phase DCS-3 — Ingress 4774/4778 (2 Sprints)

| # | Arbeitspaket | Deliverable |
| :-- | :---- | :---- |
| 3.1 | NiFi 4774-Extract + Spaltenbefüllung | Processor + Flow-Änderung `proj_triton` |
| 3.2 | 4778 Verify (Lab-Stub) + Quarantine-Queue | Topic oder Tabelle `defense_quarantine` |
| 3.3 | Atlas classify nach Load | Automatisierung |

### Phase DCS-4 — Konsumenten-Härtung (2 Sprints)

| # | Arbeitspaket | Deliverable |
| :-- | :---- | :---- |
| 4.1 | triton-ui: Endnutzer-Trino-Auth; LiDAR LAS nur nach Metadaten-RLS (`lidar.js`) | Env-Doku + `triton-ui/server/trino*.js`, `lidar.js` |
| 4.2 | NBA: `row_binding_valid` / DQ in Gates | `scoring.py`, `alert_detector.py` |
| 4.3 | Flink/Iceberg-Sinks: Tags/Spalten in abgeleiteten Tabellen | CSA-Job-Review |
| 4.4 | Egress-SITREP: Vorfilter | `situation-awareness` Pipeline |

### Phase DCS-5 — Produktion & Audit (laufend)

Checkliste aus NATO-DCS §9 (STANAG-4778-Boundary, Atlas-Tags vor Analysten-Zugriff, Deny-First, **Trino + Impala**-Tests, RAZ) — **ohne** Staging und **ohne** Spark/CTAS.

---

## 10. Abnahmescenario (drei Rollen — Triton-Daten)

**Teil A — Öffentliches AIS (alle Personas gleich):**

```sql
SELECT mmsi, latitude, longitude, speed, course
FROM iceberg.defense.ais_events_ice
LIMIT 100;
```

Erwartung: **immer Klartext**, unabhängig von `natoClearanceLevel` / Nation — kein Ranger-Eingriff.

**Teil B — Geschütztes Produkt (DCS):**

```sql
SELECT flow_uuid, incident_lat, incident_lon, row_admiralty_code, elint_placeholder
FROM iceberg.defense.nba_incidents
WHERE row_mission_code = 'TRITON-BALTIC-26';
```

| Persona | Attribute | Erwartung (Teil B) |
| :---- | :---- | :---- |
| **Analyst DEU** | Clr 3, Mission TRITON-BALTIC-26, MinDq 1 | Zeilen mit REL DEU/NATO; Incident-Koordinaten Klartext; Roh-ELINT sichtbar wenn Spalte NS und User NS |
| **Partner SWE** | Clr 3, MinDq 2 | Keine Zeilen mit REL nur DEU; ELINT `NULL`; Koordinaten nur wenn DQ≥2 und REL SWE/NATO |
| **C2 NOR** | Clr 2, MinDq 3 | Nur Gold-Incidents; Koordinaten nur bei `row_quality_tier=3` und ≤ NC |

**Teil C — Join (Lagebild):** gleiche AIS-Dichte für alle; geschützte NBA-Spalten wie Teil B.

Automatisierung: `dcs_policy_regression.sql` mit festen Testidentitäten (Trino impersonation oder Service-Tests in CDP).

---

## 11. Risiken und Mitigation

| Risiko | Mitigation |
| :---- | :---- |
| Zero-Day zwischen CREATE TABLE und TagSync | Default-Deny + Atlas classify im Ingest (§3.1); kein Staging |
| UI umgeht Ranger mit Admin-JDBC | Phase DCS-4.1 Pflicht; RAZ auf Bucket |
| Inferenz über Telemetrie auf **geschützten** Tracks | Column-Group ABAC (§4.3); AIS ausgenommen |
| Join AIS + NBA leakt geschützte Felder | Getrennte Policies; View-/Join-Design (§6.3), kein Spark-Lineage |
| Simulatoren ohne echte 4778-Signatur | Lab: Stub-Signatur oder Zeilen mit `row_binding_valid=false` + Ranger-Filter; Quarantine für echte Prod-Fails |
| CDP 7.3.1 ohne MultiSourceUserStoreRetriever | Fallback `RangerAdminUserStoreRetriever` (NATO-DCS §5.2) |
| Policy-Drift Trino vs Impala | Zentrale Exporte + gleiche `row_*`-Spalten |

---

## 12. Nächste konkrete Repository-Schritte

1. `cdw-analyse/sql/dcs_row_security_columns.sql` — additive Spalten (kein Breaking Change).  
2. `cdw-analyse/atlas/nato_dcs_typedefs.json` — 1:1 aus NATO-DCS-Doc §4.1.  
3. `cdw-analyse/ranger/policies/` — JSON-Vorlagen Deny + Mask.  
4. `cdw-analyse/sql/dcs_policy_regression.sql` — Abnahme-Queries.  
5. `triton-ui/README.md` — Verweis auf Endnutzer-Trino für DCS.

**Bewusst nicht im Scope dieses Plans:** Cross-Domain-Guards außerhalb CDP, nationales SPIF-Management, HSM-Betrieb — nur Schnittstellenbeschreibung Ingress/Egress.

---

## 13. Referenzen

| Thema | Referenz |
| :---- | :---- |
| NATO-DCS-Zielbild | Upload: `NATO_DCS_Architektur-_und_Implementierungskonzept_792f.md` |
| Triton-Architektur | [README.md](../README.md) |
| STANAG-Sim ingest | `nifi-processors/STANAGSimulator.py` |
| NBA Persistenz | `cdw-analyse/sql/nba_schema_*.sql` |