# LiDAR DCS — Ranger MCP bootstrap (copy-paste agent runbook)

Prerequisites: [ranger-mcp-server](https://github.com/frothkoetter/ranger-mcp-server) configured in Cursor with `RANGER_GATEWAY_URL`, `RANGER_USER`, `RANGER_PASS`.

Adjust **group** `triton_analysts` in `lidar_cm_trino_rowfilter_policy.json` to your LDAP/Ranger group.

---

## Phase R1 — Discover Trino service

1. `list_ranger_services(service_type=trino)` or search for `cm_trino`.
2. `get_ranger_service(service_name=cm_trino)`.
3. `get_ranger_service_definition(service_type=trino)` — confirm resource keys match `catalog`, `schema`, `table` in the policy JSON.

---

## Phase R2 — Create attribute roles

For each row, call **`create_ranger_role`**:

| role_name | description |
| :---- | :---- |
| `natoNationality.DEU` | LiDAR DCS — nation DEU |
| `natoNationality.SWE` | LiDAR DCS — nation SWE |
| `natoNationality.POL` | LiDAR DCS — nation POL |
| `natoClearanceLevel.2` | LiDAR DCS — clearance NC |
| `natoClearanceLevel.3` | LiDAR DCS — clearance GEHEIM |

Row filter (paste from `cdw-analyse/sql/dcs_lidar_rlf_deu_release.sql`) caps MLS metadata at **level ≤ 3** and allows release when `row_releasable_to` contains **`${{USER.natoNationality}}` or `NATO`** (coalition-wide token from ingest).

If your cluster stores custom attributes on roles: export one reference role from the UI, then use **`update_ranger_role`** with the same `options` / `otherAttributes` structure for each role.

---

## Phase R3 — Assign lab users

From `triton_ui_user_bindings.json` → **`userRangerRoles`**.

For each username, for each role in the list:

- `get_ranger_role role_name=<role>`
- `add_users_groups_to_role role_id=<id> users=<username>`

Then verify:

- `get_roles_for_user user_name=deu_analyst`
- `get_roles_for_user user_name=deu_nc`

---

## Phase R4 — Row-level filter

1. Read [`lidar_cm_trino_rowfilter_policy.json`](./lidar_cm_trino_rowfilter_policy.json).
2. **`apply_ranger_policy`** with the full JSON string (escape for MCP if needed).
3. `search_ranger_policies service_name=cm_trino policy_name_partial=triton-lidar`

---

## Phase R5 — Audit smoke

- `search_access_audits request_user=deu_nc repo_name=cm_trino resource_path=defense/lidar_simulation_metadata access_result=0` (denied, if any probe ran)
- Compare with `deu_analyst` allowed selects.

---

## Rollback (lab)

- `delete_ranger_policy service_name=cm_trino policy_name=triton-lidar-simulation-metadata-rls`
- `delete_ranger_role` for each DCS role (only if no dependencies)