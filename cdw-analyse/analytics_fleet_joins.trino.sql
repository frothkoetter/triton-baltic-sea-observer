-- Fleet analytics joins (Triton NATO UI → /api/analyses/fleet-analytics)
-- Sources: german_navy_fleet, marine_messages (view → maritime_surveillance_reports), marine_vessel_status

-- 1) Outbound STANAG volume per unit (message_from = unit name, e.g. FGS Fulda)
-- UI: INNER JOIN — only messages sent BY a blue-fleet unit count (HQ as sender is excluded).

-- 2) Recipients: same join filter, GROUP BY message_to (who fleet units address).

-- 3–5) Latest status per MMSI → operational_status / system_status / destination

-- 6) Unit picture: fleet + message counts + latest status (see triton-ui/server/queries.js fleetAnalyticsUnitStatus)

-- --- Diagnostics when Analysen shows "Keine Daten" ---

-- A) Any STANAG rows at all?
SELECT COUNT(*) AS messages_total FROM iceberg.defense.maritime_surveillance_reports;

-- B) Top message_from values (compare to SELECT name FROM iceberg.defense.german_navy_fleet LIMIT 20)
SELECT message_from, COUNT(*) AS cnt
FROM iceberg.defense.maritime_surveillance_reports
GROUP BY 1
ORDER BY 2 DESC
LIMIT 15;

-- C) Joined outbound count (same logic as UI after trim/lower)
WITH fleet AS (
  SELECT name
  FROM (
    SELECT name, row_number() OVER (PARTITION BY mmsi ORDER BY name) AS rn
    FROM iceberg.defense.german_navy_fleet
  ) g
  WHERE rn = 1
)
SELECT COUNT(*) AS messages_joined_fleet_from
FROM iceberg.defense.marine_messages ms
INNER JOIN fleet fl ON lower(trim(ms.message_from)) = lower(trim(fl.name));