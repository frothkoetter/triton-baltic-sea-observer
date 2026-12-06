-- LiDAR Row-Level Security — standard Apache Ranger Row Filter (cm_trino)
-- Table: iceberg.defense.lidar_simulation_metadata
-- Doc: docs/IMPLEMENTIERUNGSPLAN_DCS_ATLAS_RANGER.md §4.5

-- row_classification_level (0 civilian, 3 MLS), row_releasable_to, row_near_country populated at
-- NiFi ingest (LidarSimulator + lidar_dcs_attributes.py) — NOT via Trino geo joins.

-- Protected rows: classification IN (0, 6, 7, 8, 9)
-- Civilian: 1-5, 10, 11 — row_* NULL, always visible

-- ---------------------------------------------------------------------------
-- NiFi FlowFile attributes (set on success when classification in 0,6,7,8,9):
--   dcs.row_classification_level = 3
--   dcs.row_releasable_to          = NATO,<NEAR_TRIGRAPH>  (e.g. NATO,DEU)
--   dcs.row_near_country           = <NEAR_TRIGRAPH>
--   dcs.mls_applies                = true
-- Map these keys in AttributesToJSON → Iceberg columns (after DDL ADD COLUMN).
-- ---------------------------------------------------------------------------

-- Ranger UI: Resource policy → Row Level Filter (paste expression)
-- User: natoClearanceLevel (e.g. role natoClearanceLevel.3), natoNationality (e.g. DEU)
--
-- classification NOT IN (0, 6, 7, 8, 9)
-- OR (
--   classification IN (0, 6, 7, 8, 9)
--   AND row_classification_level <= COALESCE(CAST(NULLIF('${{USER.natoClearanceLevel}}', '') AS INT), -1)
--   AND row_classification_level IS NOT NULL
--   AND (
--     contains(split(row_releasable_to, ','), '${{USER.natoNationality}}')
--     OR contains(split(row_releasable_to, ','), 'NATO')
--   )
-- )