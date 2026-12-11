# NATO / STANAG RAG (TTYD ingest manifest)

| File | Role |
|------|------|
| [`sources.manifest.json`](./sources.manifest.json) | NiFi `NatoDoctrineRAG` source catalog (Tier A) |
| [`evals/ttyd-rag-citations.json`](./evals/ttyd-rag-citations.json) | Post-ingest retrieval eval cases |

Validate manifest:

```bash
python3 cdw-analyse/ontology/rag/validate_manifest.py
```

After TTYD API is up (PR #332), run eval against search (local or OpenSearch):

```bash
node cdw-analyse/ontology/rag/run_rag_eval.mjs --base http://localhost:3001
```

NiFi / Semantic Search: [`../../../nifi-flow/NATO_RAG_CDF_FLOW.md`](../../../nifi-flow/NATO_RAG_CDF_FLOW.md)