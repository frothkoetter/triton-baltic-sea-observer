-- Impala Iceberg: LiDAR vessel simulation metadata (NiFi LidarSimulator FlowFile attributes)
-- Also appended to create_db_tables_impala.sql (search: lidar_simulation_metadata)
-- Ontology object type + column mapping: ontology/triton_defense_ontology.yaml (LidarSimulationMetadata)

CREATE DATABASE IF NOT EXISTS defense;
USE defense;

DROP TABLE IF EXISTS lidar_simulation_metadata;
CREATE TABLE lidar_simulation_metadata (
  hadoop_file_url STRING COMMENT 'Object store URI of the LAS file (NiFi attribute hadoop.file.url), e.g. s3a://bucket/path/object.',
  center_lat DOUBLE COMMENT 'Vessel scene center latitude in WGS84 (lidar.center.lat).',
  center_lon DOUBLE COMMENT 'Vessel scene center longitude in WGS84 (lidar.center.lon).',
  classification INT COMMENT 'LAS point class code for vessel type (lidar.classification).',
  filename STRING COMMENT 'LAS basename written to object store (lidar.filename).',
  heading_deg DOUBLE COMMENT 'Vessel heading in degrees clockwise from north (lidar.heading_deg).',
  point_count BIGINT COMMENT 'Number of points in the LAS file (lidar.point_count).',
  vessel_name STRING COMMENT 'Display name of the simulated vessel (lidar.vessel_name).',
  vessel_type STRING COMMENT 'Simulator vessel type key, e.g. corvette (lidar.vessel_type).',
  predicted_vessel_type STRING COMMENT 'ML-predicted vessel type label (string; populated by inference pipeline).',
  model_confidence DOUBLE COMMENT 'Model confidence for predicted_vessel_type (0.0–1.0 or percentage as numeric).',
  row_classification_level INT COMMENT 'MLS row level at ingest (dcs.row_classification_level).',
  row_releasable_to STRING COMMENT 'Releasable to at ingest, e.g. NATO,DEU (dcs.row_releasable_to).',
  row_near_country STRING COMMENT 'Nearest-coast STANAG trigraph (dcs.row_near_country).',
  nearest_land_km DOUBLE COMMENT 'Nearest harbour seed distance km (dcs.nearest_land_km).',
  ingested_at TIMESTAMP COMMENT 'When the metadata row was recorded (set at ingest).'
)
PARTITIONED BY SPEC (day(ingested_at))
STORED BY ICEBERG;
