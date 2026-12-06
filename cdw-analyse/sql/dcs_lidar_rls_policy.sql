-- LiDAR selective Row-Level Security — reference for Ranger (cm_trino) on iceberg.defense.lidar_simulation_metadata
-- Planning artifact: see docs/IMPLEMENTIERUNGSPLAN_DCS_ATLAS_RANGER.md §4.5
-- Requires columns: lidar_access_tier ('OPEN' | 'PROTECTED'), row_classification_level, row_releasable_to,
--   row_mission_code, row_quality_tier (PROTECTED rows only; OPEN rows leave row_* null).

-- --- Derivation at ingest (NiFi / merge job) — mirror of VESSEL_TYPE_CODES / lidar_classification_codes.yaml
-- PROTECTED when:
--   classification IN (0, 6, 7, 8, 9)
--   OR lower(vessel_type) IN ('corvette','frigate','submarine','landing_ship','undefined')
-- OPEN when:
--   classification IN (1, 2, 3, 4, 5, 11)  -- tanker, container, ferry, sailing, fishing_boat
--   OR classification = 10  -- water surface

-- Example backfill (run once after ADD COLUMN):
/*
UPDATE iceberg.defense.lidar_simulation_metadata
SET lidar_access_tier = CASE
  WHEN classification IN (0, 6, 7, 8, 9) THEN 'PROTECTED'
  WHEN lower(coalesce(vessel_type, '')) IN (
    'corvette', 'frigate', 'submarine', 'landing_ship', 'undefined'
  ) THEN 'PROTECTED'
  ELSE 'OPEN'
END
WHERE lidar_access_tier IS NULL;
*/

-- Ranger Row-Level Filter expression (Trino) — paste into policy UI:
-- lidar_access_tier = 'OPEN'
-- OR (
--   lidar_access_tier = 'PROTECTED'
--   AND row_classification_level <= COALESCE(CAST(NULLIF('${{USER.natoClearanceLevel}}', '') AS INT), -1)
--   AND (
--     contains(split(row_releasable_to, ','), '${{USER.natoNationality}}')
--     OR contains(split(row_releasable_to, ','), 'NATO')
--   )
--   AND (
--     row_mission_code IS NULL
--     OR contains(split('${{USER.natoMissions}}', ','), row_mission_code)
--   )
--   AND row_quality_tier >= COALESCE(CAST(NULLIF('${{USER.natoMinDqTier}}', '') AS INT), 99)
-- )

-- Smoke query (substitute test user attrs in session):
-- SELECT filename, vessel_type, classification, lidar_access_tier, center_lat, center_lon
-- FROM iceberg.defense.lidar_simulation_metadata
-- ORDER BY ingested_at DESC
-- LIMIT 50;