-- LiDAR DCS pilot: additive MLS columns on defense.lidar_simulation_metadata (existing tables).
-- Apply (CDW Trino, after doctor OK):
--   cd cdw-analyse && set -a && source .env.trino.local && set +a
--   python3 run_trino_ddl.py sql/dcs_lidar_ddl.sql
-- Or: ./apply_supplemental_trino_ddl.sh (includes this file via trino_supplemental_ddl.order)
-- E2E: docs/IMPLEMENTIERUNGSPLAN_DCS_LIDAR_E2E.md

ALTER TABLE lidar_simulation_metadata ADD COLUMN IF NOT EXISTS row_classification_level integer;
ALTER TABLE lidar_simulation_metadata ADD COLUMN IF NOT EXISTS row_releasable_to varchar;
ALTER TABLE lidar_simulation_metadata ADD COLUMN IF NOT EXISTS row_near_country varchar;
ALTER TABLE lidar_simulation_metadata ADD COLUMN IF NOT EXISTS nearest_land_km double;