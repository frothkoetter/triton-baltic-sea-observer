# Semantica MCP bundle (Triton defense)

Ontology, knowledge graph, and business rules for [frothkoetter/semantica](https://github.com/frothkoetter/semantica.git) MCP — same layout as the airline demo (`SEMANTICA_KG_PATH`, `SEMANTICA_MAPPING_CONFIG`, `SEMANTICA_BUSINESS_RULES`).

## Files

| File | Role |
|------|------|
| `data/triton_defense_graph.json` | ContextGraph JSON (KDM classes + Trino tables) |
| `defense_r2rml_db_mapping.yaml` | Ontology class ↔ `defense.*` table/column map |
| `defense_business_rules.yaml` | `sql_agent_hints`, JOINs for ontology_mapper / sql_executor |
| `nato_aap06_glossary.json` | NATO AAP-06 training glossary → `NATOGlossaryTerm` nodes + KDM `mapsToKdmClass` |
| `nato_terminology_catalog.json` | NATOTerm / NSO metadata, AAP-15/39/42, STANAG-1059/2248/3680, AJP-01 domain terms |
| `build_triton_defense_graph.py` | Regenerate KG after KDM/mapping edits |

## NATO terminology standards (bundled)

Human-readable policy and source tables: [`docs/ONTOLOGY_BUSINESS_RULES.md`](../../docs/ONTOLOGY_BUSINESS_RULES.md) (sections *NATO AAP-06* and *NATO-Terminologie: Schichten*).

| Public NATO source | Repo artifact | KG node types |
|--------------------|---------------|---------------|
| **NATOTerm** (NTO, [nato.int](https://www.nato.int/)) | `catalogs[]` id `NATOTerm` | `TerminologyDatabase` |
| **NSO portal** ([nso.nato.int](https://nso.nato.int/)) | `catalogs[]` id `NSO_Portal` | `TerminologyDatabase` |
| **AAP-06** + **STANAG 3680** | `nato_aap06_glossary.json` + `publications` | `StandardPublication`, `NATOGlossaryTerm`, `implementsStanag` |
| **AAP-15** abbreviations | `aap15_abbreviations` | Scored in Node; optional link to AAP-06 via `maps_term_id` |
| **AAP-39 / STANAG 2248** land ops | `domain_terms` (e.g. `LandOperations`) | `NATOGlossaryTerm` + `definedInPublication` |
| **STANAG 1059** geo codes | `domain_terms` `GeoEntity*` | `mapsToKdmClass` for Baltic showcase columns (`ships.flag`, harbours) |
| **AAP-42** standardization vocab | `StandardizationProcess` | Doctrine-only unless `kdm_classes` added |
| **AJP-01** joint doctrine lexicon | `AlliedJointOperations` | Tied to `FormattedTacticalMessage` / lagebild-style KDM where curated |

The live NATOTerm corpus is **not** mirrored. Add terms only to the JSON files above, then rebuild the graph.

```bash
python3 cdw-analyse/ontology/build_triton_defense_graph.py
node --test triton-ui/server/agent-ttyd-nato-glossary.test.mjs
```

UI: `GET /api/agents/nato-glossary`, `GET /api/agents/nato-terminology-catalog`.
| `semantica_mcp_invoke.py` | CLI for Node bridge → `get_graph_summary` / `get_business_rules` |

## Regenerate graph

```bash
python3 cdw-analyse/ontology/build_triton_defense_graph.py
```

## Cursor / Claude MCP (local)

```json
{
  "mcpServers": {
    "semantica-triton": {
      "command": "python",
      "args": ["-m", "semantica.mcp_server"],
      "env": {
        "SEMANTICA_KG_PATH": "/path/to/triton-baltic-sea-observer/cdw-analyse/ontology/data/triton_defense_graph.json",
        "SEMANTICA_MAPPING_CONFIG": "/path/to/triton-baltic-sea-observer/cdw-analyse/ontology/defense_r2rml_db_mapping.yaml",
        "SEMANTICA_BUSINESS_RULES": "/path/to/triton-baltic-sea-observer/cdw-analyse/ontology/defense_business_rules.yaml",
        "SEMANTICA_MCP_TOOLSET": "ontology_mapper",
        "SEMANTICA_MCP_DISABLE_ML": "1"
      }
    }
  }
}
```

Install Semantica:

```bash
pip install "git+https://github.com/frothkoetter/semantica.git"
```

## CML (already in `~/triton-ui`)

```bash
cd ~/triton-ui
git -C .. pull origin main
git checkout -- dist/
bash scripts/ttyd-e2e.sh --local
# Restart CDSW Application, then open #agents (Daten Semantica)
```

## Triton UI API

- `GET /api/agents/semantica/graph-summary` — `get_graph_summary` (Python MCP or Node KG snapshot)
- `GET /api/agents/semantica/business-rules` — JOIN hints + thresholds
- `POST /api/agents/ttyd/ask` — includes `semantica_mcp` on mapper success

Trino execution stays in the Node warehouse bridge; use iceberg-mcp or env `TRINO_*` for live SQL outside the UI.