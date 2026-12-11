# LiDAR DCS fields — NiFi → Iceberg (`lidar_simulation_metadata`)

## Why `row_*` is NULL in Trino

There are two separate causes; check **classification** first.

### 1. Classification level — civilian vs MLS (LidarSimulator 4.5.1+)

Every scene sets **`row_releasable_to`**, **`row_near_country`**, **`nearest_land_km`**, and **`row_classification_level`** (no NULLs for Ranger).

| LAS `classification` | `row_classification_level` | `dcs.mls_applies` |
|------------------------|----------------------------|-------------------|
| **0, 6, 7, 8, 9** (MLS) | **3** (GEHEIM / NS) | `true` |
| **1–5, 10, 11, …** (civilian) | **0** (unclassified) | `false` |

`row_releasable_to` is always **`NATO,<nearest non-RUS STANAG trigraph>`** from harbour seeds (`RUS` ports in the seed list are skipped; next-nearest NATO/Baltic harbour wins). Same geo rule for military and civilian scenes. Ranger still hides MLS rows via `classification IN (0,6,7,8,9)` plus clearance; civilian rows pass the first branch of the row filter.

### 2. Pipeline gap — JSON has `row_*` but Iceberg does not

FlowFile JSON can include DCS keys only if **UpdateAttribute** copies `dcs.*` → column names and **AttributesToJSON** lists those names. **PutIceberg** only persists fields present on the **Record** from **JsonTreeReader**.

| Step | Must include |
|------|----------------|
| **LidarSimulator** 4.5.1+ | `dcs.row_*` on **every** scene (level 0 or 3) |
| **UpdateAttribute** | `row_classification_level=${dcs.row_classification_level}` (and three siblings) |
| **AttributesToJSON** | `...,row_classification_level,row_releasable_to,row_near_country,nearest_land_km` |
| **JsonTreeReader-lidar** | **Schema Text** = `lidar_simulation_metadata.avsc` (not infer-only batches) |
| **PutIceberg** | `defense.lidar_simulation_metadata` (table already has columns via `dcs_lidar_ddl.sql`) |

**MergeContent** batches (e.g. 100 records) with **infer-schema**: if the first objects omit `row_*` (civilian rows), inferred schema may drop those fields for the whole batch → military rows in the same batch write NULL. Use explicit **Schema Text** from `nifi-processors/schemas/lidar_simulation_metadata.avsc`.

**Empty attribute values:** For civilian scenes, leave DCS UpdateAttribute properties unset or use a processor that removes empty attributes so JSON does not carry `""` for numeric columns (optional; null union in Avro accepts missing keys).

### 3. Partial mapping — `row_releasable_to` set, `row_classification_level` NULL

If Trino shows **`row_releasable_to` / `row_near_country` / `nearest_land_km` filled** but **`row_classification_level` NULL** on the same row (e.g. class **6** corvette or class **0**), the simulator is fine (`dcs.row_*` are always set together in code). The gap is almost always NiFi:

| Check | Typical mistake |
|-------|-----------------|
| **UpdateAttribute** | Three DCS properties mapped, **`row_classification_level` missing or typo** (`row_classifcation_level`) |
| **AttributesToJSON** | List includes `row_releasable_to,...` but **omits `row_classification_level`** → JSON has no int field; strings still write |
| **Timeline** | Rows before you fixed the list stay NULL; newer rows (e.g. after ~18:29) show `3` |

Fix both places, use **Schema Text** on JsonTreeReader, then re-ingest. **Ranger** needs `row_classification_level IS NOT NULL` on MLS rows — partial rows behave like **deny-all** for protected class 0,6–9.

**Backfill** (only where releasable_to proves MLS ingest happened):

```sql
UPDATE iceberg.defense.lidar_simulation_metadata
SET row_classification_level = 3
WHERE classification IN (0, 6, 7, 8, 9)
  AND row_classification_level IS NULL
  AND row_releasable_to IS NOT NULL;
```

**Duplicates** (`same filename` / `hadoop_file_url` repeated): PutIceberg **append** on re-runs — use `ROW_NUMBER() OVER (PARTITION BY filename ORDER BY ingested_at DESC) = 1` in UI queries or stop/replay after a clean batch.

## Verify one MLS row

```sql
SELECT filename, classification, row_releasable_to, row_near_country, nearest_land_km
FROM iceberg.defense.lidar_simulation_metadata
WHERE classification IN (0, 6, 7, 8, 9)
ORDER BY ingested_at DESC
LIMIT 20;
```

For a known FlowFile JSON with `classification=0` and populated `row_*`, match `filename` — values should be non-null after the NiFi fixes above.

## Suggested UpdateAttribute (add to LiDar Simulation group)

```
row_classification_level = ${dcs.row_classification_level}
row_releasable_to        = ${dcs.row_releasable_to}
row_near_country         = ${dcs.row_near_country}
nearest_land_km          = ${dcs.nearest_land_km}
```

## AttributesToJSON list (full)

```
hadoop_file_url,center_lat,center_lon,classification,filename,heading_deg,point_count,vessel_name,vessel_type,predicted_vessel_type,model_confidence,row_classification_level,row_releasable_to,row_near_country,nearest_land_km,ingested_at
```

Repo flow export: `nifi-flow/proj_triton_showcase-version-10.json` (apply the same in the live NiFi UI if the export was not re-imported).