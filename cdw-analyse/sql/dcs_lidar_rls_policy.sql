-- LiDAR Row-Level Security — standard Apache Ranger Row Filter (cm_trino)
-- Table: iceberg.defense.lidar_simulation_metadata
-- Doc: docs/IMPLEMENTIERUNGSPLAN_DCS_ATLAS_RANGER.md §4.5

-- Protected rows: classification IN (0, 6, 7, 8, 9) — military + never-classified
-- Civilian: 1-5, 10, 11 — no row_* columns, always visible

-- ---------------------------------------------------------------------------
-- Ingest: set MLS columns (NiFi post-step or scheduled merge)
-- row_classification_level = 3  (NATO SECRET / DEU GEHEIM)
-- row_releasable_to = '<NEAR_TRIGRAPH>,NATO' from center_lat/lon proximity
-- ---------------------------------------------------------------------------

-- Example: nearest Baltic harbour → STANAG 1059 country code (Trino)
/*
WITH scene AS (
  SELECT
    hadoop_file_url,
    classification,
    center_lat,
    center_lon
  FROM iceberg.defense.lidar_simulation_metadata
  WHERE classification IN (0, 6, 7, 8, 9)
),
nearest AS (
  SELECT
    s.hadoop_file_url,
    h.country AS harbor_country,
    row_number() OVER (
      PARTITION BY s.hadoop_file_url
      ORDER BY (
        6371 * 2 * asin(sqrt(
          power(sin(radians(s.center_lat - h.latitude) / 2), 2) +
          cos(radians(s.center_lat)) * cos(radians(h.latitude)) *
          power(sin(radians(s.center_lon - h.longitude) / 2), 2)
        ))
      )
    ) AS rn
  FROM scene s
  CROSS JOIN iceberg.defense.baltic_sea_harbours h
)
UPDATE iceberg.defense.lidar_simulation_metadata m
SET
  row_classification_level = 3,
  row_near_country = CASE n.harbor_country
    WHEN 'Germany' THEN 'DEU'
    WHEN 'Sweden' THEN 'SWE'
    WHEN 'Denmark' THEN 'DNK'
    WHEN 'Poland' THEN 'POL'
    WHEN 'Finland' THEN 'FIN'
    WHEN 'Estonia' THEN 'EST'
    WHEN 'Latvia' THEN 'LVA'
    WHEN 'Lithuania' THEN 'LTU'
    WHEN 'Norway' THEN 'NOR'
    ELSE 'NATO'
  END,
  row_releasable_to = concat(
    CASE n.harbor_country
      WHEN 'Germany' THEN 'DEU'
      WHEN 'Sweden' THEN 'SWE'
      WHEN 'Denmark' THEN 'DNK'
      WHEN 'Poland' THEN 'POL'
      WHEN 'Finland' THEN 'FIN'
      WHEN 'Estonia' THEN 'EST'
      WHEN 'Latvia' THEN 'LVA'
      WHEN 'Lithuania' THEN 'LTU'
      WHEN 'Norway' THEN 'NOR'
      ELSE 'NATO'
    END,
    ',NATO'
  )
FROM nearest n
WHERE m.hadoop_file_url = n.hadoop_file_url
  AND n.rn = 1
  AND m.classification IN (0, 6, 7, 8, 9);
*/

-- ---------------------------------------------------------------------------
-- Ranger UI: Resource policy → Row Level Filter (paste expression)
-- User attribute: natoClearanceLevel from Role Retriever (e.g. natoClearanceLevel.3)
-- User attribute: natoNationality (e.g. natoNationality.DEU)
-- ---------------------------------------------------------------------------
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