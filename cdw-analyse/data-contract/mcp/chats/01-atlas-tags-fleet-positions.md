# Chat: Data Contract MCP — Step 1 Atlas-Tags (Flotten-Positionen)

**Voraussetzung:** `data-contract-mcp-server` in Cursor/CML MCP config (`ATLAS_GATEWAY_URL`, `ATLAS_USER`, `ATLAS_PASS`). Tables exist in Atlas nach Iceberg-DDL (`create_db_tables_trino.sql`). Kein Schritt auf `ais_events_ice` (öffentlich).

**Contract (repo):** [`dcs-fleet-positions-step1.contract.json`](../../contracts/dcs-fleet-positions-step1.contract.json)  
**Typedef (falls fehlt):** [`typedef_triton_geo_deduction.json`](../../atlas/typedef_triton_geo_deduction.json)  
**Plan:** [`IMPLEMENTIERUNGSPLAN_DCS_ATLAS_RANGER.md`](../../../../docs/IMPLEMENTIERUNGSPLAN_DCS_ATLAS_RANGER.md) §4.1, §4.2, §4.3

---

## Chat opener (in neue MCP-Chat-Session kopieren)

```
Du arbeitest am Triton Baltic Sea Observer Repo. Führe **DCS Step 1 — Atlas-Tags auf Flotten-Positionen** aus (nur Atlas, noch keine Ranger cm_tag Policies).

Lies zuerst:
- cdw-analyse/data-contract/contracts/dcs-fleet-positions-step1.contract.json
- cdw-analyse/data-contract/atlas/typedef_triton_geo_deduction.json

Ziel: An **Spalten-Entitäten** in Apache Atlas (nach TagSync später in Ranger `cm_tag`) folgende Classifications setzen:

| Classification-Typ | Attribut | Default (Flotten-Positionen) |
| NATO_CLASSIFICATION | classificationLevel | 3 (NS/GEHEIM Übung; ggf. tabellenweise 2) |
| NATO_RELEASABILITY | releasableTo | NATO,DEU (wie LiDAR-Ingest: immer NATO + Nation) |
| TRITON_GEO_DEDUCTION | coordinateGroup | fleet_position |
| TRITON_GEO_DEDUCTION | precisionPolicy | graded_by_clearance |

**Column-Group (Pflicht gegen Triangulation):** dieselben Tags auf **alle** Spalten der Gruppe — nicht nur Lat/Lon:

1. `iceberg.defense.marine_vessel_status` → MMSI, Event_Timestamp, Latitude, Longitude, Speed, Course  
2. `iceberg.defense.rus_naval_fleet_positions` → mmsi, event_timestamp, latitude, longitude, speed, course  

Optional: dieselben Classification-Defaults als **Tabellen-Tag** auf die Iceberg-Table-Entity (zusätzlich zu Spalten). Zeilenweise MLS später über `row_classification_level` / `row_releasable_to` (§4.2 DCS-Atlas-Plan); Masking kann Row + Tag High-Water-Mark kombinieren.

Arbeitsweise:
1. Typedef `TRITON_GEO_DEDUCTION` anlegen/verifizieren falls nicht vorhanden; NATO_* Typedefs müssen auf SDX existieren.
2. Pro Tabelle: Atlas-Entities für Tabelle + Spalten per `qualifiedName` finden (`@cm` Suffix an unsere Instanz anpassen).
3. Pro Spalte der Column-Group: drei Classifications an die Column-Entity hängen (data-contract-mcp-server Tools / Atlas REST).
4. Kurz report: qualifiedName je Spalte, gesetzte Attribute, fehlende Entities.
5. Hinweis: TagSync-Latenz — Analysten-Smoke erst nach Sync; Step 2 = Ranger `create_tag_based_policy` (separater Chat).

Schreibe keine Secrets in die Antwort. Keine Tags auf ais_events_ice.
```

---

## Agent checklist (MCP)

| # | Aktion |
| :-- | :---- |
| 1 | Contract JSON laden; `@cm` / qualifiedName aus Atlas UI für `defense.marine_vessel_status` und `defense.rus_naval_fleet_positions` übernehmen. |
| 2 | `ensure` / `typedef` für `TRITON_GEO_DEDUCTION` (siehe JSON). |
| 3 | Tabellen-Entity optional: `NATO_CLASSIFICATION.classificationLevel=3`, `NATO_RELEASABILITY.releasableTo=NATO,DEU`. |
| 4 | Jede Spalte der Column-Group: **alle drei** Tag-Typen (Classification + Releasability + Geo-Deduction). |
| 5 | Atlas search / GET entity — Abnahme pro Spalte. |
| 6 | Dokumentieren: TagSync abwarten bevor Ranger Step 2. |

---

## Tabellen-Defaults (Referenz)

| Tabelle | Table tag (optional) | Spalten (Column-Group `fleet_position`) |
| :---- | :---- | :---- |
| `marine_vessel_status` | Cls 3, REL `NATO,DEU` | `MMSI`, `Event_Timestamp`, `Latitude`, `Longitude`, `Speed`, `Course` |
| `rus_naval_fleet_positions` | Cls 3, REL `NATO,DEU` | `mmsi`, `event_timestamp`, `latitude`, `longitude`, `speed`, `course` |

**Architektur (ein Satz):** Ranger (Data Hub) synchronisierte Rollen in Session-Attribute → Policies filtern Zeilen in Trino; Atlas-Tags steuern zusätzlich **Column Masking** über `cm_tag` (§4.3).

---

## Nächster Schritt

Ranger MCP: Tag-based mask policies auf `coordinateGroup=fleet_position` / `precisionPolicy=graded_by_clearance` — eigener Runbook-Chat (Step 2).