-- Lagebild route diagnostics: are 24h track points moving or static duplicates?
-- Run on Data Hub Trino (iceberg.defense). Adjust MMSI if lookup below differs.

-- 1) Resolve MMSI from display names
SELECT 'ais' AS kind, CAST(mmsi AS varchar) AS mmsi, ship_name
FROM defense.ships
WHERE lower(ship_name) LIKE '%skagerrak venture 0762%'
UNION ALL
SELECT 'deu_fleet', mmsi, name
FROM defense.german_navy_fleet
WHERE lower(name) LIKE '%weiden%';

-- Expected from seed DDL: AIS 311040762 · FGS Weiden MAR123431

-- 2) AIS · Skagerrak Venture 0762 — movement summary (24h)
WITH pts AS (
  SELECT
    latitude,
    longitude,
    speed,
    event_timestamp,
    coalesce(
      try(from_iso8601_timestamp(event_timestamp)),
      try(from_iso8601_timestamp(replace(event_timestamp, 'Z', '+00:00'))),
      try_cast(replace(event_timestamp, 'Z', '') AS timestamp)
    ) AS ts
  FROM defense.ais_events_ice
  WHERE CAST(mmsi AS varchar) = '311040762'
    AND latitude IS NOT NULL AND longitude IS NOT NULL
    AND coalesce(
      try(from_iso8601_timestamp(event_timestamp)),
      try(from_iso8601_timestamp(replace(event_timestamp, 'Z', '+00:00'))),
      try_cast(replace(event_timestamp, 'Z', '') AS timestamp)
    ) >= current_timestamp - interval '24' hour
)
SELECT
  count(*) AS point_count,
  count(DISTINCT concat(cast(round(latitude, 5) AS varchar), ',', cast(round(longitude, 5) AS varchar))) AS distinct_positions_5dp,
  min(ts) AS t_min,
  max(ts) AS t_max,
  min(latitude) AS lat_min,
  max(latitude) AS lat_max,
  min(longitude) AS lon_min,
  max(longitude) AS lon_max,
  max(speed) AS max_speed_kn
FROM pts;

-- 3) Blue Fleet · FGS Weiden — movement summary (24h)
WITH pts AS (
  SELECT
    m.latitude,
    m.longitude,
    m.speed,
    m.status,
    m.operational_status,
    m.event_timestamp,
    coalesce(
      try(from_iso8601_timestamp(m.event_timestamp)),
      try(from_iso8601_timestamp(replace(m.event_timestamp, 'Z', '+00:00'))),
      try_cast(replace(m.event_timestamp, 'Z', '') AS timestamp)
    ) AS ts
  FROM defense.marine_vessel_status m
  WHERE CAST(m.mmsi AS varchar) = 'MAR123431'
    AND m.latitude IS NOT NULL AND m.longitude IS NOT NULL
    AND coalesce(
      try(from_iso8601_timestamp(m.event_timestamp)),
      try(from_iso8601_timestamp(replace(m.event_timestamp, 'Z', '+00:00'))),
      try_cast(replace(m.event_timestamp, 'Z', '') AS timestamp)
    ) >= current_timestamp - interval '24' hour
)
SELECT
  count(*) AS point_count,
  count(DISTINCT concat(cast(round(latitude, 5) AS varchar), ',', cast(round(longitude, 5) AS varchar))) AS distinct_positions_5dp,
  min(ts) AS t_min,
  max(ts) AS t_max,
  min(latitude) AS lat_min,
  max(latitude) AS lat_max,
  min(longitude) AS lon_min,
  max(longitude) AS lon_max,
  max(speed) AS max_speed_kn,
  arbitrary(status) AS sample_status
FROM pts;

-- 4) Sample last 5 timestamps (see if lat/lon repeat)
SELECT event_timestamp, latitude, longitude, speed
FROM defense.ais_events_ice
WHERE CAST(mmsi AS varchar) = '311040762'
ORDER BY event_timestamp DESC
LIMIT 5;

SELECT event_timestamp, latitude, longitude, speed, status
FROM defense.marine_vessel_status
WHERE CAST(mmsi AS varchar) = 'MAR123431'
ORDER BY event_timestamp DESC
LIMIT 5;

-- Interpretation:
-- distinct_positions_5dp = 1  →  route map shows a dot (static); many points can still be "1425 pts"
-- distinct_positions_5dp > 1 →  sim/ingest is moving; slider should draw a line