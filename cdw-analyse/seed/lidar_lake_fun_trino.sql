-- Fun demo: frigate + U-boat on small lake near 53.891555, 18.405835 (Jezioro Dzierzgoń area).
-- Generate LAS: nifi-processors/scripts/generate_lidar_lake_fun.py
-- Upload .las to your hadoop_file_url prefix before expecting point preview.

INSERT INTO defense.lidar_simulation_metadata (
  filename,
  vessel_name,
  vessel_type,
  classification,
  center_lat,
  center_lon,
  heading_deg,
  point_count,
  hadoop_file_url,
  predicted_vessel_type,
  model_confidence,
  row_releasable_to,
  row_near_country,
  row_classification_level,
  ingested_at
) VALUES
(
  'lake_fun_frigate_531.las',
  'FGS Dzierzgoń See (sim)',
  'frigate',
  7,
  53.891555,
  18.405715,
  42.0,
  28000,
  's3a://goes-se-sandbox/data/geospatial/transformer/lake_fun_frigate_531.las',
  'frigate',
  0.97,
  'NATO,POL',
  'POL',
  3,
  CURRENT_TIMESTAMP
),
(
  'lake_fun_uboat_532.las',
  'U-Lake Stingray (sim)',
  'submarine',
  8,
  53.891635,
  18.406015,
  215.0,
  22000,
  's3a://goes-se-sandbox/data/geospatial/transformer/lake_fun_uboat_532.las',
  'submarine',
  0.93,
  'NATO,POL',
  'POL',
  3,
  CURRENT_TIMESTAMP
);