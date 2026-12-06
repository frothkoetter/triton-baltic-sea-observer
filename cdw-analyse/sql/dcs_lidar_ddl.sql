-- LiDAR DCS pilot: additive columns on iceberg.defense.lidar_simulation_metadata
-- Apply: python3 run_trino_ddl.py sql/dcs_lidar_ddl.sql
-- E2E: docs/IMPLEMENTIERUNGSPLAN_DCS_LIDAR_E2E.md

USE iceberg.defense;

ALTER TABLE lidar_simulation_metadata ADD COLUMN IF NOT EXISTS row_classification_level integer;
ALTER TABLE lidar_simulation_metadata ADD COLUMN IF NOT EXISTS row_releasable_to varchar;
ALTER TABLE lidar_simulation_metadata ADD COLUMN IF NOT EXISTS row_near_country varchar;
ALTER TABLE lidar_simulation_metadata ADD COLUMN IF NOT EXISTS nearest_land_km double;