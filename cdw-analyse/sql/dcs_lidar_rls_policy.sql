-- LiDAR Row-Level Security — standard Apache Ranger Row Filter (cm_trino)
-- Table: iceberg.defense.lidar_simulation_metadata
-- Doc: docs/IMPLEMENTIERUNGSPLAN_DCS_LIDAR_E2E.md §5
-- Expanded paste (DEU lab + NATO coalition): cdw-analyse/sql/dcs_lidar_rlf_deu_release.sql

-- row_classification_level (0 civilian open, 3 MLS GEHEIM), row_releasable_to = NATO,<TRIGR>
-- at NiFi ingest (LidarSimulator + lidar_dcs_attributes.py).

-- Protected MLS LAS classes: 0, 6, 7, 8, 9
-- Open vessel classes: 1–5, 10, 11 — visible without passing the metadata branch below.

-- Ranger UI: Resource policy → Row Level Filter
-- User attributes from roles: natoNationality.*, natoClearanceLevel.*

classification NOT IN (0, 6, 7, 8, 9)
OR (
  row_classification_level IS NOT NULL
  AND row_classification_level <= 3
  AND row_classification_level <= COALESCE(CAST(NULLIF('${{USER.natoClearanceLevel}}', '') AS INT), -1)
  AND (
    contains(split(row_releasable_to, ','), '${{USER.natoNationality}}')
    OR contains(split(row_releasable_to, ','), 'NATO')
  )
)