# NATO / STANAG RAG (TTYD ingest manifest)

| File | Role |
|------|------|
| [`sources.manifest.json`](./sources.manifest.json) | NiFi `NatoDoctrineRAG` catalog (**Tier A + Tier B**) |
| [`sources.catalog.tier-b.json`](./sources.catalog.tier-b.json) | Tier-B-Metadaten (Spiegel; kanonisch: Manifest) |
| [`../../docs/PUBLIC_SOURCES_TRITON_RAG_CATALOG.md`](../../docs/PUBLIC_SOURCES_TRITON_RAG_CATALOG.md) | Erreichbarkeit, Größen, Embedding-Schätzungen |
| [`catalog_probe_results.json`](./catalog_probe_results.json) | Letzter Lauf von `probe_catalog_urls.py` |
| [`hybrid_dossier_urls.json`](./hybrid_dossier_urls.json) | 138-URL-Dossier (Hybrid-Wargaming, Dez. 2026) |
| [`../../docs/MARITIME_HYBRID_WARGAMING_URL_AUDIT.md`](../../docs/MARITIME_HYBRID_WARGAMING_URL_AUDIT.md) | Download-Prüfung des Dossiers |
| [`STAGING.md`](./STAGING.md) | S3-Keys für ATP-02.1 / MC362 (wenn HTTP blockiert) |
| [`evals/ttyd-rag-citations.json`](./evals/ttyd-rag-citations.json) | Post-ingest retrieval eval cases |

Validate manifest and **external NATO PDF URLs** (Lage/RAG ingest):

```bash
python3 cdw-analyse/ontology/rag/validate_manifest.py
python3 cdw-analyse/ontology/rag/validate_source_urls.py
```

Stand Cloud-Agent (Europe/Berlin): **AJP-3.10.2** und **UNCLOS** liefern `application/pdf`; **ATP-02.1** (`shipping.nato.int`) oft **403** ohne NATO/CDP-Egress; **MC362-Archiv-Link** aktuell **HTML** (~831 B), kein direktes PDF — für NiFi PDFs nach S3 stagen und `sha256` im Manifest pinnen.

Cloudera-Docs (NiFi RAG / Semantic Search) aus [`NATO_RAG_CDF_FLOW.md`](../../../nifi-flow/NATO_RAG_CDF_FLOW.md): alle **HTTP 200** (HTML-Doku).

After TTYD API is up (PR #332), run eval against search (local or OpenSearch):

```bash
node cdw-analyse/ontology/rag/run_rag_eval.mjs --base http://localhost:3001
```

NiFi / Semantic Search: [`../../../nifi-flow/NATO_RAG_CDF_FLOW.md`](../../../nifi-flow/NATO_RAG_CDF_FLOW.md)