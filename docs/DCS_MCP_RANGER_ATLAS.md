# LiDAR DCS Lab — Ranger & Atlas via MCP

Agent-gestütztes Bootstrap für den **LiDAR-Pilot** mit zwei öffentlichen MCP-Servern:

| MCP | Repository | Zweck im Triton DCS-Pilot |
| :---- | :---- | :---- |
| **ranger-mcp-server** | [frothkoetter/ranger-mcp-server](https://github.com/frothkoetter/ranger-mcp-server) | Ranger-Rollen, User-Zuweisung, **cm_trino** Row-Filter Policy |
| **data-marketplace-mcp-server** | [frothkoetter/data-marketplace-mcp-server](https://github.com/frothkoetter/data-marketplace-mcp-server) | Datenprodukt + **Atlas REST** (Suche, Lineage, Glossary, Data-Contract) |

Manuelle CDP/Ranger-UI-Schritte: [`DCS_RANGER_USER_ROLES_CDP.md`](./DCS_RANGER_USER_ROLES_CDP.md).

---

## 1. MCP in Cursor / CML konfigurieren

Beide Server nutzen **Knox**-URLs auf CDP (gleiches Muster wie Atlas MCP):

```json
{
  "mcpServers": {
    "ranger-mcp-server": {
      "command": "uvx",
      "args": [
        "--from",
        "git+https://github.com/frothkoetter/ranger-mcp-server.git@master",
        "run-server"
      ],
      "env": {
        "RANGER_GATEWAY_URL": "https://<host>/<topology>/cdp-proxy-api/ranger/service",
        "RANGER_USER": "<admin>",
        "RANGER_PASS": "<secret>"
      }
    },
    "data-marketplace": {
      "command": "uvx",
      "args": [
        "--from",
        "git+https://github.com/frothkoetter/data-marketplace-mcp-server.git@main",
        "run-marketplace"
      ],
      "env": {
        "ATLAS_GATEWAY_URL": "https://<host>/<topology>/cdp-proxy-api/atlas/api/atlas/",
        "ATLAS_USER": "<user>",
        "ATLAS_PASS": "<secret>",
        "MARKETPLACE_DATA_DIR": "/tmp/triton-marketplace-data"
      }
    }
  }
}
```

Vorlage im Repo: [`cdw-analyse/ranger/mcp/cursor-mcp.json.example`](../cdw-analyse/ranger/mcp/cursor-mcp.json.example).

**Hinweis ranger-mcp:** Bei `ImportError: FastMCP` MCP-SDK 2.x — Server-Repo enthält Fallback; ggf. `mcp>=1.28,<2` pinnen (siehe Ranger-MCP README).

---

## 2. Ranger MCP — LiDAR-Rollen & Personas

### 2.1 Relevante Tools (Auszug)

| Tool | LiDAR-DCS |
| :---- | :---- |
| `list_ranger_services` | `cm_trino` bestätigen |
| `get_ranger_service_definition` | Resource-Keys (`catalog` / `schema` / `table`) für Trino |
| `create_ranger_role` | Rollen `natoNationality.*`, `natoClearanceLevel.*` anlegen |
| `add_users_groups_to_role` | Lab-User (`deu_analyst`, …) an Rollen hängen |
| `get_roles_for_user` | Abnahme |
| `apply_ranger_policy` | Row-Filter JSON upserten |
| `search_access_audits` | Verweigerter SELECT auf `lidar_simulation_metadata` prüfen |

Vollständige Liste: [Ranger MCP README](https://github.com/frothkoetter/ranger-mcp-server/blob/master/README.md).

### 2.2 Rollen-IDs (Role Retriever)

Sollten exakt zu [`lidar_demo_roles.json`](../cdw-analyse/ranger/lidar_demo_roles.json) passen:

| Ranger-Rolle | Attribut (Retriever) |
| :---- | :---- |
| `natoNationality.DEU` | `natoNationality=DEU` |
| `natoNationality.SWE` | `natoNationality=SWE` |
| `natoNationality.POL` | `natoNationality=POL` |
| `natoClearanceLevel.2` | `natoClearanceLevel=2` |
| `natoClearanceLevel.3` | `natoClearanceLevel=3` |

`create_ranger_role` legt Name + Mitglieder an. **Custom User Attributes** für den Trino-Plugin hängen an der **Role-Retriever-Konfiguration** auf dem Data Hub (Ranger `ranger.multi.source.user.store` / CDP-Docs). Falls Attribute nicht automatisch aus dem Rollennamen kommen:

1. Eine Rolle in der Ranger-UI manuell anlegen und Attribute setzen.
2. `get_ranger_role role_name=natoNationality.DEU` → JSON-Struktur kopieren.
3. Weitere Rollen per `update_ranger_role` / `create_ranger_role` + `role_json` nachziehen.

### 2.3 User → Rollen (MCP-Workflow)

Quelle: [`triton_ui_user_bindings.json`](../cdw-analyse/ranger/triton_ui_user_bindings.json) → `userRangerRoles`.

**Agent-Prompt (Beispiel):**

1. „`create_ranger_role` für `natoNationality.DEU`, `natoNationality.SWE`, `natoNationality.POL`, `natoClearanceLevel.2`, `natoClearanceLevel.3` (beschreibend: LiDAR DCS pilot).“
2. „Für User `deu_analyst`: `add_users_groups_to_role` auf Rolle `natoNationality.DEU` und `natoClearanceLevel.3`.“
3. Wiederholen für `swe_observer`, `pol_analyst`, `deu_nc` laut Bindings.
4. „`get_roles_for_user deu_analyst`“ — Abnahme.

Ausführliche Tool-Sequenz: [`cdw-analyse/ranger/mcp/lidar_ranger_bootstrap.md`](../cdw-analyse/ranger/mcp/lidar_ranger_bootstrap.md).

### 2.4 Row-Level Filter (`cm_trino`)

Policy-Vorlage: [`cdw-analyse/ranger/mcp/lidar_cm_trino_rowfilter_policy.json`](../cdw-analyse/ranger/mcp/lidar_cm_trino_rowfilter_policy.json)  
Filterausdruck = [`dcs_lidar_rls_policy.sql`](../cdw-analyse/sql/dcs_lidar_rls_policy.sql).

**Agent-Prompt:**

- „`get_ranger_service_definition` für Trino — prüfen ob Resources `catalog`, `schema`, `table` heißen.“
- „JSON-Datei `lidar_cm_trino_rowfilter_policy.json` lesen, `groups`/`users` auf unsere Analysten-Gruppe anpassen, dann `apply_ranger_policy` mit dem JSON.“
- „`search_ranger_policies` service_name=cm_trino policy_name_partial=lidar`“

`policyType` **2** = Row Filter (laut `search_ranger_policies` / Ranger MCP).

---

## 3. Data Marketplace MCP — Atlas-Integration

### 3.1 Atlas REST (hinter dem Marketplace)

Mit gesetztem `ATLAS_GATEWAY_URL` / `ATLAS_USER` / `ATLAS_PASS` nutzt der Adapter [`atlas_catalog.py`](https://github.com/frothkoetter/data-marketplace-mcp-server/blob/main/src/data_marketplace_mcp_server/atlas_catalog.py):

| REST-Pfad (v2) | Tool-Aufruf |
| :---- | :---- |
| `GET search/basic` | `search_data_products` (Atlas-Treffer unter `atlas_matches`) |
| Lineage API | `get_product_lineage` → `atlas_lineage` |
| Glossary | `search_glossary` → Atlas Business Glossary |
| `POST entity` | `sync_data_product_to_atlas` |
| Typedef | `ensure_data_marketplace_typedef` |

Kein separater Atlas-MCP nötig — Marketplace bündelt Discovery + Governance für Agenten.

### 3.2 LiDAR-Tabelle als Datenprodukt

**Ziel:** `iceberg.defense.lidar_simulation_metadata` im Marketplace auffindbar, Lineage zu NiFi/S3 sichtbar (wenn Atlas ingest fertig).

**Agent-Prompt (Beispiel):**

```
publish_data_product(
  product_id="DP-LIDAR-SIM-META",
  name="LiDAR Simulation Metadata",
  business_name="LiDAR-Szenen-Katalog (MLS)",
  domain="defense",
  owner_team="Triton",
  technical_name="defense.lidar_simulation_metadata",
  atlas_qualified_name="defense.lidar_simulation_metadata@cm",
  atlas_type="iceberg_table",
  tags=["lidar", "dcs", "triton", "defense"],
  glossary_terms=["MLS", "STANAG 1059"],
  ...
)
```

Qualified Name **`@cm`** an eure Atlas-Instanz anpassen (aus Atlas UI: Entity `qualifiedName`).

Danach:

- `sync_data_product_to_atlas(product_id="DP-LIDAR-SIM-META", link_dataset=true)`
- `get_product_lineage(product_id="DP-LIDAR-SIM-META", depth=3)`
- `search_data_products(query="lidar simulation", limit=10)`

### 3.3 Zugriff & Ranger (optional)

`request_data_access` / `approve_access_request` sind Marketplace-Workflow. Für **echtes** Ranger-Provisioning:

```bash
export MARKETPLACE_PROVISIONING_WEBHOOK=https://<provisioner>/hook
```

Webhook kann intern `apply_ranger_policy` oder `add_users_groups_to_role` aufrufen (eigener Microservice). Für den **LiDAR-Pilot** reichen fest zugewiesene Demo-Rollen (§2).

### 3.4 DCS-Tags in Atlas (später)

Tag-basierte Ranger-Policies (`cm_tag`) sind im **LiDAR-Pilot** nicht Pflicht (Standard-RLS auf `classification`). Wenn Atlas-Entities getaggt werden:

- Marketplace `publish_data_product` + Atlas-Sync für Lineage/Katalog.
- Separates Tagging (UI oder Atlas API) + Ranger MCP `create_tag_based_policy` / `search_tag_based_policies` — siehe Plattform-Plan [`IMPLEMENTIERUNGSPLAN_DCS_ATLAS_RANGER.md`](./IMPLEMENTIERUNGSPLAN_DCS_ATLAS_RANGER.md).

---

## 4. End-to-End-Abnahme (Agent + Mensch)

```mermaid
sequenceDiagram
  participant Agent
  participant RangerMCP as ranger-mcp-server
  participant AtlasMCP as data-marketplace-mcp
  participant Trino
  participant UI as triton-ui

  Agent->>RangerMCP: create roles + apply row filter
  Agent->>RangerMCP: add_users_groups_to_role (deu_analyst)
  Agent->>AtlasMCP: publish_data_product + sync_data_product_to_atlas
  UI->>Trino: SELECT lidar_simulation_metadata (TRINO_USER)
  Trino->>RangerMCP: Row filter enforced
  UI->>UI: DCS badge DEU Clr 3
```

| Schritt | Erfolg |
| :---- | :---- |
| Ranger | `get_roles_for_user(deu_analyst)` enthält NATO-Rollen |
| Trino als `deu_nc` | Keine MLS-Zeilen (class 0,6–9) |
| Trino als `deu_analyst` | MLS-Zeilen sichtbar |
| Atlas | `search_data_products` findet LiDAR-Produkt oder Atlas-Match |
| UI | Header `DCS · DEU · Clr 3` |

---

## 5. Repo-Artefakte (Triton)

| Datei | Inhalt |
| :---- | :---- |
| `cdw-analyse/ranger/mcp/lidar_cm_trino_rowfilter_policy.json` | `apply_ranger_policy` Payload |
| `cdw-analyse/ranger/mcp/lidar_ranger_bootstrap.md` | Schrittfolge Ranger MCP |
| `cdw-analyse/ranger/mcp/cursor-mcp.json.example` | Cursor MCP config |
| `cdw-analyse/ranger/lidar_demo_roles.json` | Personas |
| `cdw-analyse/ranger/triton_ui_user_bindings.json` | User ↔ Rollen |