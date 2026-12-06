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

-- Civilian rows must have NULL MLS columns
SELECT filename, classification, row_classification_level, row_releasable_to
FROM iceberg.defense.lidar_simulation_metadata
WHERE classification IN (1, 2, 3, 4, 5, 10, 11)
  AND (row_classification_level IS NOT NULL OR row_releasable_to IS NOT NULL);
-- expect 0 rows