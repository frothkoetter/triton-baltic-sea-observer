# Deploy — NiFi `NatoDoctrineRAG` (TTYD)

Voraussetzungen: Python-Bundle mit `NatoRagChunkExtract.py` deployed ([`nifi-processors/upload/`](../nifi-processors/upload/README.md)), Parameter-Gruppe [`nato-rag-parameter-groups.json`](./nato-rag-parameter-groups.json) in DF angehängt.

## 1. Manifest nach S3

```bash
# Beispiel — Pfad an {#nato.rag.manifest.s3.prefix} anpassen
aws s3 cp cdw-analyse/ontology/rag/sources.manifest.json \
  s3://YOUR-BUCKET/triton/rag/manifest/sources.manifest.json
```

Repo-Dateien (`repo_path` im Manifest) ebenfalls unter z. B. `s3a://…/triton/rag/repo/` ablegen.

## 2. Process Group anlegen (UI)

| Schritt | Processor | Wichtige Einstellungen |
|---------|-----------|-------------------------|
| 1 | **GenerateFlowFile** | Schedule `{#nato.rag.ingest.cron}` oder manuell; initial Manifest-Text optional |
| 2 | **GetCDPObjectStore** | Object Key `triton/rag/manifest/sources.manifest.json` |
| 3 | **SplitJson** | `sources` → Array-Elemente |
| 4 | **UpdateAttribute** | `rag.source_id` ← `${source_id}`, `rag.fetch.url` ← `$.fetch.url`, Tags aus JSON |
| 5 | **RouteOnAttribute** | `repo_path` gesetzt → Get-Repo-Zweig, sonst HTTP |
| 6 | **InvokeHTTP** | GET `#{rag.fetch.url}`; Response als FlowFile-Body |
| 7 | **UpdateAttribute** | `rag.sha256`, `rag.mime=application/pdf` |
| 8 | **PutCDPObjectStore** (optional) | Prefix `{#nato.rag.raw.s3.prefix}` |
| 9 | **NatoRagChunkExtract** | Chunk Max Tokens 600 |
| 10 | **SplitText** / **SplitRecord** | NDJSON zeilenweise |
| 11 | **MergeContent** | 32 FlowFiles, JSON-Array für Embedding |
| 12 | **InvokeHTTP** | POST `{#nato.rag.embedding.url}` |
| 13 | **PutDatabaseRecord** | JDBC `{#nato.rag.vector.jdbc.url}`, Tabelle `{#nato.rag.vector.table}` |

Detail-Diagramm: [`nifi-processors/docs/NATO_RAG_NIFI.md`](../nifi-processors/docs/NATO_RAG_NIFI.md).

## 3. pgvector

DDL siehe NiFi-Doc §5. JDBC Controller Service mit Workload-User aus `proj_triton` Parameter Context.

## 4. Smoke

1. Ein Eintrag `AAP-06` (nur JSON aus S3) durch die PG jagen.
2. `SELECT count(*) FROM ttyd_rag_chunks WHERE source_id = 'AAP-06';` → erwartet **>0**.
3. TTYD Eval-Frage (Folge-PR API) oder manuelles Cosine-Query gegen eine Test-Frage.

## 5. `flow_create.sh`

Zweite Parameter-Datei merge oder in DF UI importieren:

```bash
# Beispiel — beide JSONs in der DF-Deployment-Konfiguration referenzieren
--parameter-groups "file://.../triton-parameter-groups.json" \
--parameter-groups "file://.../nato-rag-parameter-groups.json"
```