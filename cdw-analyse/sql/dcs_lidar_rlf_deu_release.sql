-- Ranger Row Level Filter — DEU / NATO coalition release, row level <= 3
-- Table: iceberg.defense.lidar_simulation_metadata (service cm_trino)
--
-- Prerequisites (Ranger Role Retriever → USER.*):
--   natoNationality.DEU (or SWE/POL, …)  → ${{USER.natoNationality}}
--   natoClearanceLevel.3                   → ${{USER.natoClearanceLevel}} >= row level
--
-- Lab-proven base (hardcoded DEU, ~40 rows when ingest uses NATO,DEU + level 0/3):
--   row_classification_level IS NOT NULL
--   AND row_classification_level <= 3
--   AND contains(split(row_releasable_to, ','), 'DEU')
--
-- Production expansion: same level/REL rules + user clearance + NATO coalition token
-- in row_releasable_to (always NATO,<TRIGR> at ingest). Civilian LAS classes (1–5,10,11)
-- stay visible via the first OR branch.

classification NOT IN (0, 6, 7, 8, 9)
OR (
  row_classification_level IS NOT NULL
  AND row_classification_level <= 3
  AND row_classification_level <= COALESCE(CAST(NULLIF('${{USER.natoClearanceLevel}}', '') AS INT), -1)
  AND (
    contains(split(row_releasable_to, ','), '${{USER.natoNationality}}')
    OR contains(split(row_releasable_to, ','), 'NATO')
  )
)

-- Ranger UI: paste as one line if required:
-- classification NOT IN (0, 6, 7, 8, 9) OR (row_classification_level IS NOT NULL AND row_classification_level <= 3 AND row_classification_level <= COALESCE(CAST(NULLIF('${{USER.natoClearanceLevel}}', '') AS INT), -1) AND (contains(split(row_releasable_to, ','), '${{USER.natoNationality}}') OR contains(split(row_releasable_to, ','), 'NATO')))

-- Rows hidden: row_level NULL or > 3, clearance below row level, REL without user nation and without NATO.