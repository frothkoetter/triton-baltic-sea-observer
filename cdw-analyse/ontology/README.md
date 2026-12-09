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
| `diso/information-exchange/JC3IEDM.owl` | DISO / JC3IEDM 3.0 (CC BY-NC 3.0) — see `diso/PROVENANCE.md` |
| `build_jc3iedm_index.py` | Parse OWL → `data/jc3iedm_class_index.json` (~2930 classes) |
| `jc3iedm_triton_bridge.yaml` | KDM ↔ JC3IEDM alignments for KG + TTYD |
| `jc3iedm_column_lexicon.yaml` | Trino column / Triton semantic ↔ JC3IEDM datum hints |
| `build_jc3iedm_physical_map.py` | Bridge + R2RML + KDM → `data/jc3iedm_triton_physical_map.json` |
| `data/jc3iedm_triton_physical_map.json` | JC3IEDM class → `iceberg.defense.*` table/column bindings |
| `build_triton_defense_graph.py` | Regenerate KG after KDM/mapping edits |
| `semantica_mcp_invoke.py` | CLI for Node bridge → `get_graph_summary` / `get_business_rules` |

## Regenerate graph

```bash
python3 cdw-analyse/ontology/build_jc3iedm_index.py
python3 cdw-analyse/ontology/build_jc3iedm_physical_map.py
python3 cdw-analyse/ontology/build_triton_defense_graph.py
```

JC3IEDM API (TTYD UI): `GET /api/agents/jc3iedm/summary`, `GET /api/agents/jc3iedm/classes?q=Maritime`, `GET /api/agents/jc3iedm/physical-map?jc3_class=UNIT`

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