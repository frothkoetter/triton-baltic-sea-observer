-- Ranger Row Level Filter — clearance (role-based) + NATO / DEU release
-- Table: iceberg.defense.lidar_simulation_metadata (service cm_trino)
--
-- Requires Ranger roles, e.g. natoNationality.NATO or natoNationality.DEU plus
-- natoClearanceLevel.0 … natoClearanceLevel.4 (highest matching role sets the ceiling).
--
-- Often combined with the MLS class guard from dcs_lidar_rls_policy.sql, e.g.:
--   classification NOT IN (0, 6, 7, 8, 9)
--   OR ( classification IN (0, 6, 7, 8, 9) AND ( <expression below> ) )
--
-- Paste into Ranger UI → Row Level Filter:

row_classification_level IS NOT NULL
AND row_classification_level <= (
  CASE
    WHEN ${{IS_IN_ROLE('natoClearanceLevel.4')}} THEN 4
    WHEN ${{IS_IN_ROLE('natoClearanceLevel.3')}} THEN 3
    WHEN ${{IS_IN_ROLE('natoClearanceLevel.2')}} THEN 2
    WHEN ${{IS_IN_ROLE('natoClearanceLevel.1')}} THEN 1
    WHEN ${{IS_IN_ROLE('natoClearanceLevel.0')}} THEN 0
    ELSE -1
  END
)
AND (
  ${{IS_IN_ROLE('natoNationality.NATO')}}
  OR (
    ${{IS_IN_ROLE('natoNationality.DEU')}}
    AND row_releasable_to IS NOT NULL
    AND contains(transform(split(row_releasable_to, ','), x -> upper(trim(x))), 'DEU')
  )
)

-- Notes:
-- • ELSE -1 denies rows when no clearance role is present (level IS NOT NULL still required).
-- • NATO holders see any row that passes clearance; DEU holders need DEU in row_releasable_to
--   (e.g. NATO,DEU from LidarSimulator), not merely USER.natoNationality.
-- • SWE/POL personas: assign natoNationality.SWE/POL and extend the OR branch analogously,
--   or use natoNationality.NATO for coalition-wide release.