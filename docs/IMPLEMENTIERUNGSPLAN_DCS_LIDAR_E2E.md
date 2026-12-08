# LiDAR DCS End-to-End — Implementierungsplan (Pilot)

Stand: Dezember 2026 · Repository: **Triton Baltic Sea Observer**  
Übergeordnet: [DCS Atlas/Ranger](./IMPLEMENTIERUNGSPLAN_DCS_ATLAS_RANGER.md) (vollständige Plattform später) · **Scope dieser Datei: nur LiDAR**

Ziel: Geschützte LiDAR-Szenen (`classification` 0, 6–9) von zivilen Szenen trennen, **Releasable To** und **MLS** beim **NiFi-Ingest** setzen, **Ranger Row-Level Filter** auf `lidar_simulation_metadata`, Konsum über **triton-ui** mit Endnutzer-Trino.

---

## 1. Datenfluss (E2E)

```mermaid
flowchart LR
  subgraph ingest [NiFi]
    LS[LidarSimulator.py + lidar_dcs_attributes]
    S3[PutS3 / LAS]
    ICE[PutIceberg metadata]
  end
  subgraph store [Lakehouse]
    TBL[(iceberg.defense.lidar_simulation_metadata)]
    LAS[(S3 LAS)]
  end
  subgraph gov [SDX]
    AT[Atlas classify table optional]
    RG[Ranger cm_trino Row Filter]
  end
  subgraph ui [triton-ui]
    API[lidarScans query]
    BR[lidar-las-bridge S3]
  end
  LS --> S3
  LS --> ICE
  ICE --> TBL
  S3 --> LAS
  TBL --> AT
  AT --> RG
  API --> RG
  API --> TBL
  BR --> LAS
  API --> BR
```

| Stufe | Verantwortung |
| :---- | :---- |
| 1 | LAS erzeugen + `lidar.*` Attribute |
| 2 | **`dcs.row_*`** nur für MLS-Klassen; **nearest land** in-memory |
| 3 | Iceberg-Zeile inkl. `row_releasable_to`, `classification` |
| 4 | Ranger filtert Zeilen je `natoClearanceLevel` + `natoNationality` |
| 5 | UI: keine LAS-URL ohne sichtbare Metadaten-Zeile |

---

## 2. Klassifikation: was ist geschützt?

Siehe `ontology/enums/lidar_classification_codes.yaml`.

| `classification` | `vessel_type` | MLS / Ranger |
| :---- | :---- | :---- |
| 0 | `undefined` | **Ja** |
| 6–9 | corvette, frigate, submarine, landing_ship | **Ja** |
| 1–5, 11 | tanker, sailing, ferry, … | **Nein** (alle User) |
| 10 | water surface | **Nein** |

---

## 3. NiFi — Nearest Land / Releasable To (Ingest)

### 3.1 Module

| Datei | Rolle |
| :---- | :---- |
| `lidar_dcs_attributes.py` | Haversine → ein Trigraph; **`row_releasable_to` immer `NATO,<TRIGR>`** (genau zwei Einträge, Komma) |
| `LidarSimulator.py` | Einziger NiFi-Schritt für Geo+DCS: nach Szenenerzeugung `lidar_dcs_nifi_attributes(classification, center_lat, center_lon)` |

**Kein** separater GeoEnrich-Processor — nearest land und `row_releasable_to` entstehen im Simulator aus dem Szenenmittelpunkt (`lidar.center.*`).

### 3.2 FlowFile-Attribute (MLS-Zeilen)

| Attribut | Iceberg-Spalte | Beispiel |
| :---- | :---- | :---- |
| `dcs.row_classification_level` | `row_classification_level` | `3` (GEHEIM / NS) |
| `dcs.row_releasable_to` | `row_releasable_to` | `NATO,DEU` |
| `dcs.row_near_country` | `row_near_country` | `DEU` |
| `dcs.nearest_land_km` | optional `nearest_land_km` | `42.18` (Audit) |
| `dcs.mls_applies` | — | `true` / `false` |

Zivile Szenen: `dcs.mls_applies=false`, **`row_classification_level=0`**, gleiche **`row_releasable_to`**-Regel `NATO,<TRIGR>` wie MLS (keine NULL-Spalten für Ranger).

### 3.3 NiFi-Flow (Showcase / proj_triton)

1. `LidarSimulator` → `success` (liefert LAS + `lidar.*` + `dcs.*`)  
2. PutS3 → `hadoop.file.url`  
3. `AttributesToJSON` — Attributliste **erweitern**:

```text
lidar.filename,lidar.vessel_type,lidar.vessel_name,lidar.center.lat,lidar.center.lon,
lidar.heading_deg,lidar.classification,lidar.point_count,hadoop.file.url,
row_classification_level,row_releasable_to,row_near_country,nearest_land_km

(UpdateAttribute: `row_classification_level=${dcs.row_classification_level}` usw. — Details: `nifi-processors/docs/LIDAR_DCS_NIFI_METADATA_MAP.md`.)
```

4. PutIceberg → `iceberg.defense.lidar_simulation_metadata`

**Performance:** eine Haversine-Schleife über Seeds pro FlowFile (µs–ms), **kein** Trino-Join zur Laufzeit.

---

## 4. Iceberg DDL (additiv)

Datei: `cdw-analyse/sql/dcs_lidar_ddl.sql`

```sql
ALTER TABLE lidar_simulation_metadata ADD COLUMN IF NOT EXISTS row_classification_level integer;
ALTER TABLE lidar_simulation_metadata ADD COLUMN IF NOT EXISTS row_releasable_to varchar;
ALTER TABLE lidar_simulation_metadata ADD COLUMN IF NOT EXISTS row_near_country varchar;
ALTER TABLE lidar_simulation_metadata ADD COLUMN IF NOT EXISTS nearest_land_km double;
```

(`run_trino_ddl.py` setzt die Session auf Catalog/Schema `iceberg.defense` — kein `USE` in der Datei nötig.)

**Bestehende CDW-Tabelle** (nur die vier Spalten, Daten bleiben):

```bash
cd cdw-analyse && set -a && source .env.trino.local && set +a
python3 trino_cdw_doctor.py && python3 run_trino_ddl.py sql/dcs_lidar_ddl.sql
```

Alternativ mit dem übrigen Supplemental-Bundle: `./apply_supplemental_trino_ddl.sh` (enthält `sql/dcs_lidar_ddl.sql`). **Neuinstallationen** erhalten die Spalten bereits aus `create_db_tables_trino.sql`.

Nach dem ALTER: **Neu-Ingest** über NiFi (oder Backfill), damit `row_*` gefüllt werden — Ranger und Lagebild-Tooltip lesen diese Felder.

---

## 5. Ranger — Standard Row-Level Filter

**Service:** `cm_trino`  
**Resource:** `iceberg.defense.lidar_simulation_metadata`  
**Policy-Typ:** Row Level Filter (kein Tag-Modell für LiDAR-Pilot nötig)

Vollständiger Ausdruck (USER-Attribute): `cdw-analyse/sql/dcs_lidar_rls_policy.sql`  
Alternative Clearance + NATO/DEU-Release (`IS_IN_ROLE`): `cdw-analyse/sql/dcs_lidar_rlf_deu_release.sql`

```sql
classification NOT IN (0, 6, 7, 8, 9)
OR (
  classification IN (0, 6, 7, 8, 9)
  AND row_classification_level <= COALESCE(
    CAST(NULLIF('${{USER.natoClearanceLevel}}', '') AS INT), -1)
  AND row_classification_level IS NOT NULL
  AND (
    contains(split(row_releasable_to, ','), '${{USER.natoNationality}}')
    OR contains(split(row_releasable_to, ','), 'NATO')
  )
)
```

**`IS_IN_ROLE`-Variante** (innerer MLS-Block; Details in CDP-Doku [`DCS_RANGER_USER_ROLES_CDP.md`](./DCS_RANGER_USER_ROLES_CDP.md) §2.4): `dcs_lidar_rlf_deu_release.sql`.

**Format `row_releasable_to`:** Immer **`NATO,<Land>`** — Koalitions-Analysten mit Clearance ≥ 3 treffen über das `NATO`-Token; das Land ist der **nächste nicht-russische** Hafen-Trigraph aus dem Simulator (`lidar_dcs_attributes.py`, `RUS`-Seeds werden übersprungen).

---

## 6. Demo-Benutzer (Ranger Role Retriever)

**Schritt-für-Schritt CDP UI & Ranger REST:** [`DCS_RANGER_USER_ROLES_CDP.md`](./DCS_RANGER_USER_ROLES_CDP.md)  
**triton-ui Anzeige:** Header/Footer + LiDAR-Hinweis aus `TRINO_USER` / [`triton_ui_user_bindings.json`](../cdw-analyse/ranger/triton_ui_user_bindings.json).

Konfiguration unter Ranger **Settings → Roles** (User erhält Rollen; UserSync optional parallel).

| Ranger-Rolle | Abgeleitetes Attribut | Wert |
| :---- | :---- | :---- |
| `natoNationality.DEU` | `natoNationality` | `DEU` |
| `natoNationality.SWE` | `natoNationality` | `SWE` |
| `natoNationality.POL` | `natoNationality` | `POL` |
| `natoClearanceLevel.3` | `natoClearanceLevel` | `3` (GEHEIM / NS) |
| `natoClearanceLevel.2` | `natoClearanceLevel` | `2` (VS-VERTRAULICH / NC) |

### 6.1 Personas (Kombinationen)

| Persona | Rollen | Kurzbeschreibung |
| :---- | :---- | :---- |
| **A — DEU-Analyst** | `natoNationality.DEU` + `natoClearanceLevel.3` | Voller GEHEIM-Zugang, DEU-Nähe |
| **B — SWE-Observer** | `natoNationality.SWE` + `natoClearanceLevel.3` | GEHEIM, aber REL-Filter |
| **C — POL-Analyst** | `natoNationality.POL` + `natoClearanceLevel.3` | GEHEIM, POL-Szenen |
| **D — NC-only** | `natoNationality.DEU` + `natoClearanceLevel.2` | Keine GEHEIM-LiDAR-Zeilen |

---

## 7. Abnahme-Szenarien (Beispiel-Daten)

Annahme nach Ingest:

| `filename` | `classification` | Szene (ca.) | `row_near_country` | `row_releasable_to` |
| :---- | :---- | :---- | :---- | :---- |
| `corvette_rostock.las` | 6 | vor Rostock | `DEU` | `NATO,DEU` |
| `corvette_stockholm.las` | 6 | vor Stockholm | `SWE` | `NATO,SWE` |
| `undef_gdynia.las` | 0 | vor Gdynia | `POL` | `NATO,POL` |
| `sailing_demo.las` | 5 | beliebig | `NULL` | `NULL` |
| `tanker_demo.las` | 1 | beliebig | `NULL` | `NULL` |

### 7.1 Sichtbarkeit Metadaten (`SELECT * FROM lidar_simulation_metadata`)

| Zeile | A DEU Clr3 | B SWE Clr3 | C POL Clr3 | D DEU Clr2 |
| :---- | :----: | :----: | :----: | :----: |
| `corvette_rostock.las` | ✓ | ✓¹ | ✓¹ | ✗ |
| `corvette_stockholm.las` | ✓¹ | ✓ | ✓¹ | ✗ |
| `undef_gdynia.las` | ✓¹ | ✓¹ | ✓ | ✗ |
| `sailing_demo.las` | ✓ | ✓ | ✓ | ✓ |
| `tanker_demo.las` | ✓ | ✓ | ✓ | ✓ |

¹ Das feste `NATO`-Token erlaubt allen Clearance-3-Nationen die Zeile; das zweite Token schränkt die **Dokumentation** der nearest coast ein (`row_near_country` = gleicher Trigraph wie nach dem Komma).

### 7.2 SQL-Smoke (Persona A)

```sql
SELECT filename, classification, row_near_country, row_releasable_to,
       center_lat, center_lon, hadoop_file_url
FROM iceberg.defense.lidar_simulation_metadata
ORDER BY ingested_at DESC;
```

### 7.3 LAS-Download

`GET /api/lidar/points?uri=…` nur wenn dieselbe Zeile unter Trino-Session der Persona sichtbar ist (Phase LiDAR-4 in triton-ui).

---

## 8. Implementierungsphasen (nur LiDAR)

| Phase | Inhalt | Deliverable |
| :---- | :---- | :---- |
| **L-0** | DDL + Doku | `dcs_lidar_ddl.sql`, diese Datei |
| **L-1** | NiFi deploy `lidar_dcs_attributes.py` + `LidarSimulator.py` (DCS integriert) | `upload/` + Flow-Attributliste |
| **L-2** | Ranger Row Filter + Demo-Rollen A–D | UI oder **ranger-mcp-server** (`mcp/lidar_cm_trino_rowfilter_policy.json`, `lidar_ranger_bootstrap.md`) |
| **L-3** | triton-ui Endnutzer-Trino + LAS-Gate | `queries.js`, `lidar.js` |
| **L-4** | Regression | `cdw-analyse/sql/dcs_lidar_regression.sql` (optional) |

**Bewusst außerhalb LiDAR-Pilot:** STANAG 4778, Atlas-Typedefs für alle Tabellen, NBA, AIS, Flink-Tags.

---

## 9. Tests (lokal)

```bash
cd nifi-processors
PYTHONPATH=upload python3 -m unittest tests.test_lidar_dcs_attributes -v
```

---

## 10. Referenzen

| Artefakt | Pfad |
| :---- | :---- |
| DCS-Geo-Logik (Library) | `nifi-processors/upload/lidar_dcs_attributes.py` |
| NiFi (Simulator only) | `nifi-processors/upload/LidarSimulator.py` |
| Ranger-Filter | `cdw-analyse/sql/dcs_lidar_rls_policy.sql` |
| Demo-Rollen (JSON) | `cdw-analyse/ranger/lidar_demo_roles.json` |
| UI Query | `triton-ui/server/queries.js` → `lidarScans` |