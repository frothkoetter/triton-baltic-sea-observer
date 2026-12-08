# DCS — Data Contract MCP Server (Atlas Step 1+)

Governance automation für **Apache Atlas** über den [**data-contract-mcp-server**](https://github.com/frothkoetter/data-contract-mcp-server). Ergänzt Ranger MCP ([`DCS_MCP_RANGER_ATLAS.md`](./DCS_MCP_RANGER_ATLAS.md)).

| MCP | Rolle |
| :---- | :---- |
| **data-contract-mcp-server** | Typedefs, Classifications an Tabellen/Spalten, contract-getriebene Tagging-Runbooks |
| **ranger-mcp-server** | Rollen, `cm_trino` RLS, **`cm_tag`** Mask/Deny (nach Atlas TagSync) |

---

## Cursor / CML MCP (Beispiel)

Passe Gateway und Secrets an (Knox, gleiches Muster wie Marketplace in [`cdw-analyse/ranger/mcp/cursor-mcp.json.example`](../cdw-analyse/ranger/mcp/cursor-mcp.json.example)):

```json
{
  "mcpServers": {
    "data-contract-mcp": {
      "command": "uvx",
      "args": [
        "--from",
        "git+https://github.com/frothkoetter/data-contract-mcp-server.git@main",
        "run-server"
      ],
      "env": {
        "ATLAS_GATEWAY_URL": "https://<host>/<topology>/cdp-proxy-api/atlas/api/atlas/",
        "ATLAS_USER": "<user>",
        "ATLAS_PASS": "<secret>"
      }
    }
  }
}
```

Exakter Entrypoint/CLI-Name steht im Server-README des Repos.

---

## Repo-Artefakte

| Pfad | Inhalt |
| :---- | :---- |
| [`cdw-analyse/data-contract/contracts/dcs-fleet-positions-step1.contract.json`](../cdw-analyse/data-contract/contracts/dcs-fleet-positions-step1.contract.json) | Step-1 Tag-Defaults + Column-Groups |
| [`cdw-analyse/data-contract/mcp/chats/01-atlas-tags-fleet-positions.md`](../cdw-analyse/data-contract/mcp/chats/01-atlas-tags-fleet-positions.md) | **Chat opener** für Step 1 (Flotten-Positionen) |
| [`cdw-analyse/data-contract/atlas/typedef_triton_geo_deduction.json`](../cdw-analyse/data-contract/atlas/typedef_triton_geo_deduction.json) | Optional typedef `TRITON_GEO_DEDUCTION` |

DQ-Checks (UC1/UC2) bleiben in [`cai-workbench/data-contract-dq`](../cai-workbench/data-contract-dq); Atlas-Registration optional über diesen MCP.

---

## Flotten-Positionen — Step 1 Kurzfassung

Atlas-Tags an **Spalten-Entitäten** (nach TagSync → Ranger `cm_tag`):

| Typ | Attribut | Default |
| :---- | :---- | :---- |
| `NATO_CLASSIFICATION` | `classificationLevel` | `3` (oder tabellenweise `2`) |
| `NATO_RELEASABILITY` | `releasableTo` | `NATO,DEU` |
| `TRITON_GEO_DEDUCTION` | `coordinateGroup` | `fleet_position` |
| `TRITON_GEO_DEDUCTION` | `precisionPolicy` | `graded_by_clearance` |

**Column-Group:** dieselben Tags auf Lat/Lon (bzw. `Latitude`/`Longitude`), **plus** `speed`, `course`, `mmsi`, `event_timestamp` — Triangulation verhindern.

Details und kopierbarer Agent-Prompt: [`01-atlas-tags-fleet-positions.md`](../cdw-analyse/data-contract/mcp/chats/01-atlas-tags-fleet-positions.md).