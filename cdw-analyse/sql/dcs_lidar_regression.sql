-- LiDAR DCS regression helpers (run manually per persona via Trino impersonation or lab JDBC user)
-- docs/IMPLEMENTIERUNGSPLAN_DCS_LIDAR_E2E.md §7

-- Count visible rows by classification bucket
SELECT
  CASE
    WHEN classification IN (0, 6, 7, 8, 9) THEN 'protected'
    ELSE 'open'
  END AS bucket,
  COUNT(*) AS cnt
FROM iceberg.defense.lidar_simulation_metadata
GROUP BY 1;

-- Protected rows with REL / near country (ingest check)
SELECT
  filename,
  classification,
  vessel_type,
  row_near_country,
  row_releasable_to,
  row_classification_level,
  nearest_land_km,
  center_lat,
  center_lon
FROM iceberg.defense.lidar_simulation_metadata
WHERE classification IN (0, 6, 7, 8, 9)
ORDER BY ingested_at DESC
LIMIT 20;

-- Civilian rows: level 0 + non-null REL (LidarSimulator 4.5.1+); re-ingest or UPDATE after policy change
SELECT filename, classification, row_classification_level, row_releasable_to, row_near_country
FROM iceberg.defense.lidar_simulation_metadata
WHERE classification IN (1, 2, 3, 4, 5, 10, 11)
  AND (row_classification_level IS NULL OR row_releasable_to IS NULL);
-- expect 0 rows after backfill / re-ingest

-- Backfill MLS rows missing level but with REL (NiFi partial mapping)
-- UPDATE iceberg.defense.lidar_simulation_metadata SET row_classification_level = 3
-- WHERE classification IN (0, 6, 7, 8, 9) AND row_classification_level IS NULL AND row_releasable_to IS NOT NULL;

-- RLF expansion check (DEU lab filter + NATO coalition token) — full table, no Ranger
SELECT COUNT(*) AS rows_deu_or_nato_release_lte3
FROM iceberg.defense.lidar_simulation_metadata
WHERE row_classification_level IS NOT NULL
  AND row_classification_level <= 3
  AND (
    contains(split(row_releasable_to, ','), 'DEU')
    OR contains(split(row_releasable_to, ','), 'NATO')
  );

-- Rows visible to SWE analyst via NATO token only (REL NATO,SWE without DEU)
SELECT COUNT(*) AS rows_nato_token_swe
FROM iceberg.defense.lidar_simulation_metadata
WHERE row_classification_level IS NOT NULL
  AND row_classification_level <= 3
  AND contains(split(row_releasable_to, ','), 'NATO')
  AND contains(split(row_releasable_to, ','), 'SWE');