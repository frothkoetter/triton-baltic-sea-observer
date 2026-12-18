# Stock `PutOpenSearchVector` vs TRITON `EmbedPutOpenSearchVector`

Apache NiFi ships a **Python** vector ingest processor; TRITON replaces it on **CDF Semantic Search** flows that need **Azure OpenAI**, **Kerberos**, and **Lucene k-NN (3072-d)**.

## Upstream references

| Artifact | Location |
|----------|----------|
| **First land (NIFI-12831)** | [apache/nifi@b608e5a](https://github.com/apache/nifi/commit/b608e5a2f0) — `nifi-python-extensions/nifi-text-embeddings-module/.../vectorstores/` |
| **Current home (post NIFI-13457)** | [apache/nifi-python-extensions](https://github.com/apache/nifi-python-extensions) — `src/extensions/vectorstores/PutOpenSearchVector.py`, `OpenSearchVectorUtils.py`, `QueryOpenSearchVector.py` |
| **TRITON replacement** | [`../upload/EmbedPutOpenSearchVector.py`](../upload/EmbedPutOpenSearchVector.py) + [`EMBED_PUT_OPENSEARCH_VECTOR.md`](./EMBED_PUT_OPENSEARCH_VECTOR.md) |

Stock **QueryOpenSearchVector** is the query-side sibling; TRITON search is mostly **TTYD / RAG APIs** and [`nifi-flow/example-clients`](../../nifi-flow/example-clients/) — not a fork of QueryOpenSearchVector.

## Feature comparison

| Capability | Stock `PutOpenSearchVector` | `EmbedPutOpenSearchVector` |
|------------|----------------------------|----------------------------|
| **Embeddings** | OpenAI API or Hugging Face (`EmbeddingUtils`) | **Azure OpenAI** or public OpenAI (`triton_embed_opensearch`) |
| **OpenSearch client** | LangChain `OpenSearchVectorSearch` + `opensearch-py` | Custom `_bulk` (stdlib HTTP or JVM HTTPS + Kerberos) |
| **OpenSearch auth** | Optional **Username / Password** (`http_auth`) | **Kerberos User Service** (same CS as FetchCDP), principal/password fallback, or Knox basic |
| **TLS** | `verify_certs=true` only in utils | **Certificate Path**, AutoTLS / CM PEM (`triton_tls_ca`) |
| **Host** | `http://localhost:9200` default URL validator | CSS **master:9200** or Knox gateway base |
| **Index / k-NN** | Default template **nmslib / L2**; custom nmslib, faiss, lucene | Production index e.g. `triton-rag-3072` — **Lucene**, **cosinesimil**, dim **3072** |
| **FlowFile format** | NDJSON `text` + `metadata` | Same family (`opensearch_jsonl` from chunk processors) |
| **Document IDs** | `Document ID Field Name` from metadata | Chunk / filename conventions in `triton_embed_opensearch` |
| **DLS** | Not in stock utils | `ranger_role` on bulk docs when configured |
| **NiFi deps** | `langchain`, pinned `opensearch-py` in module | Optional `openai` pip; empty shared `requirements.txt` pattern on CDF |

## When to use which

- **Cloudera Semantic Search in VPC** (`triton-css-master0:9200`, Kerberos, Azure embeddings): **EmbedPutOpenSearchVector** only.
- **Lab / internet OpenSearch** with API key + basic auth and Hugging Face or OpenAI.com: stock **PutOpenSearchVector** from NiFi extensions is fine.
- **Knox JWT from outside VPC**: use [`python-client-knox-jwt`](../../nifi-flow/example-clients/python-client-knox-jwt/) or HTTP Host on Knox + Username/Password — not the same as master Kerberos bulk.

## Ideas worth porting from stock (optional)

Stock code is a useful reference for **property layout** and **Expression Language** on host/index/fields (`evaluateAttributeExpressions(flowfile)`). TRITON already mirrors some of that for Kerberos (`resolved_property_value` in `triton_nifi_kerberos.py`). Remaining gaps if you want closer parity:

- Explicit **Document ID Field Name** property (stock reads ID from metadata).
- **Custom index mapping** UI (engine / space_type / HNSW params) if indices are created from the processor instead of pre-provisioned CSS templates.

## Kerberos reminder

Stock processors **never** implement `KerberosPasswordUserService`. A failing EmbedPut with `rag.kerberos.cs.wired=false` and `kinit-cache: Pre-authentication failed` is **not** fixed by switching to stock PutOpenSearchVector — wire the **same ENABLED CS as FetchCDP** or prove credentials with [`python-client-kerberos`](../../nifi-flow/example-clients/python-client-kerberos/) (upstream name: `python-client-tls-kerberos`; see [`UPSTREAM_MAPPING.md`](../../nifi-flow/example-clients/UPSTREAM_MAPPING.md)).