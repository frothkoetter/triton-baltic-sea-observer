# LiDAR DCS fields — NiFi → Iceberg (`lidar_simulation_metadata`)

## Why `row_*` is NULL in Trino

There are two separate causes; check **classification** first.

### 1. By design — civilian LAS classes (expected NULL)

`lidar_dcs_attributes.lidar_dcs_nifi_attributes()` only runs for **MLS classifications** `{0, 6, 7, 8, 9}`.  
Simulator types such as **gas_tanker (2)**, **container_ship (3)**, **ferry (4)**, **fishing_boat (11)** set `dcs.mls_applies=false` and **no** `dcs.row_*` attributes. Iceberg should store **NULL** on `row_classification_level`, `row_releasable_to`, `row_near_country`, `nearest_land_km`.

### 2. Pipeline gap — JSON has `row_*` but Iceberg does not

FlowFile JSON can include DCS keys only if **UpdateAttribute** copies `dcs.*` → column names and **AttributesToJSON** lists those names. **PutIceberg** only persists fields present on the **Record** from **JsonTreeReader**.

| Step | Must include |
|------|----------------|
| **LidarSimulator** 4.5.0+ | `dcs.row_*` for class 0,6–9 |
| **UpdateAttribute** | `row_classification_level=${dcs.row_classification_level}` (and three siblings) |
| **AttributesToJSON** | `...,row_classification_level,row_releasable_to,row_near_country,nearest_land_km` |
| **JsonTreeReader-lidar** | **Schema Text** = `lidar_simulation_metadata.avsc` (not infer-only batches) |
| **PutIceberg** | `defense.lidar_simulation_metadata` (table already has columns via `dcs_lidar_ddl.sql`) |

**MergeContent** batches (e.g. 100 records) with **infer-schema**: if the first objects omit `row_*` (civilian rows), inferred schema may drop those fields for the whole batch → military rows in the same batch write NULL. Use explicit **Schema Text** from `nifi-processors/schemas/lidar_simulation_metadata.avsc`.

**Empty attribute values:** For civilian scenes, leave DCS UpdateAttribute properties unset or use a processor that removes empty attributes so JSON does not carry `""` for numeric columns (optional; null union in Avro accepts missing keys).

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

Repo flow export: `nifi-flow/proj_triton_showcase-version-2.json` (apply the same in the live NiFi UI if the export was not re-imported).