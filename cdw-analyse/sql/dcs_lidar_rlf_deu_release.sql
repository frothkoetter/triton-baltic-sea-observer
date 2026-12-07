-- Ranger Row Level Filter — DEU release, row level <= 3
-- Table: iceberg.defense.lidar_simulation_metadata (service cm_trino)
--
-- User needs Ranger roles, e.g. natoNationality.DEU + natoClearanceLevel.3
-- so ${{USER.natoNationality}} = DEU and ${{USER.natoClearanceLevel}} >= row level.
--
-- Paste into Ranger UI → Row Level Filter (one line or formatted):

row_classification_level IS NOT NULL
AND row_classification_level <= 3
AND row_classification_level <= COALESCE(CAST(NULLIF('${{USER.natoClearanceLevel}}', '') AS INT), -1)
AND contains(split(row_releasable_to, ','), '${{USER.natoNationality}}')

-- DEU-only lab variant (hardcoded nation, ignore USER.natoNationality):
-- AND contains(split(row_releasable_to, ','), 'DEU')

-- Rows hidden: row_classification_level > 3, NULL level, REL without DEU (e.g. NATO,FIN only).
-- With your sample data (~row_level 0 + NATO,DEU and ~row_level 3 + NATO,DEU): ~40 rows total.