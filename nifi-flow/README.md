# NiFi flow definitions (Cloudera Data Flow)

Import these JSON exports into a DF **Flow** or NiFi Registry version.

| File | Flow name | Notes |
|------|-----------|--------|
| **`proj_triton_nato_rag_flow_definition.json`** | `proj_triton_nato_rag` | **CDF Catalog import** (nested PG, try first) |
| **`proj_triton_nato_rag_pg_flow_definition.json`** | `proj_triton_nato_rag` | Single-PG catalog import (alternate) |
| **`proj_triton_nato_rag-v1.json`** | `proj_triton_nato_rag` | Registry-style snapshot (optional) |
| `proj_triton_nato_rag-flow-spec.json` | — | **Not importable** — designer checklist only |
| **`proj_triton_showcase-version-2.json`** | `proj_triton_showcase` | Showcase deployment: simulators, Kafka, Iceberg, RUS fleet, LiDAR classify, route reset |
| `proj_triton-version-11.json` | `proj_triton` | Earlier full project export |
| `proj_triton-version-2.json` | Triton Data Simulator | Legacy simulator-focused export |
| `Triton_Data_Simulator_V2.json` | Triton Data Simulator | Simulator variant |

Supporting files:

- `triton-parameter-groups.json` — parameter context for deployment (`flow_create.sh`)
- `triton-custom-python-config.json` — Python extension bundle config for DF

Python processors live under `nifi-processors/upload/` (sync to NiFi extensions before starting the flow).

**NATO RAG ingest:** CDF NiFi 2 → **Cloudera Semantic Search** (OpenSearch): [`NATO_RAG_CDF_FLOW.md`](./NATO_RAG_CDF_FLOW.md), export **`proj_triton_nato_rag-v1.json`**, spec [`proj_triton_nato_rag-flow-spec.json`](./proj_triton_nato_rag-flow-spec.json), [`NATO_RAG_DEPLOY.md`](./NATO_RAG_DEPLOY.md), [`nato-rag-parameter-groups.json`](./nato-rag-parameter-groups.json), index [`opensearch/triton_ttyd_nato_rag_index.json`](./opensearch/triton_ttyd_nato_rag_index.json), builder [`build_proj_triton_nato_rag_flow.py`](./build_proj_triton_nato_rag_flow.py).
