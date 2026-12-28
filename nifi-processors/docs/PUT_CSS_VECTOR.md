# PutCssVector — PDF or JSONL into Cloudera Semantic Search

`upload/PutCssVector.py` embeds a FlowFile with **Azure OpenAI** and indexes the vectors with **opensearch-py** (Lucene HNSW, cosinesimil). Use it when the input is still a **PDF** or plain text. JSONL from **NatoRagChunkExtract** (`opensearch_jsonl`) is indexed as-is and is not chunked again.

Kerberos to CSS `master:9200` stays on **EmbedPutOpenSearchVector**. PutCssVector uses **Username / Password** (Knox basic) plus the CA PEM.

## Why startup failed with `No module named 'azure'`

`onScheduled` builds the embedding client with `AzureKeyCredential` (`azure.core`). That module is **azure-core**. It is not installed by `pymupdf`, `openai`, or `opensearch-py`.

NiFi installs dependencies from `ProcessorDetails.dependencies` into **this** processor's venv:

| Package | Pin |
|---------|-----|
| pymupdf | `2.2.0` (PyPI release `2.2`; needs **Python 3.11+**) |
| openai | `3.74.1` |
| opensearch-py | `3.2.0` |
| azure-core | `1.41.0` |

`pymupdf` 2.2 also installs **onnxruntime**. Those pins stay on the processor, not in `upload/requirements.txt`. NiFi applies that file to **every** Python processor; putting PyMuPDF there has filled `/var/opt/nifi/python/work/extensions/` before.

After you sync `upload/PutCssVector.py`, stop the processor and remove the old venv so pip runs again:

`/var/opt/nifi/python/work/extensions/PutCssVector/`

The first start can sit on *loading Processor code* while pip downloads PyMuPDF and ONNX. Wait until `nifi-app.log` reports the processor loaded.

## Properties

| Property | Typical value |
|----------|----------------|
| Azure OpenAI API Key | `#{nato.rag.azure.openai.api.key}` |
| Azure OpenAI Endpoint | `#{nato.rag.azure.openai.endpoint}` (resource base only) |
| Azure Deployment Name | `#{nato.rag.azure.openai.deployment}` |
| Azure API Version | `2024-02-01` |
| HTTP Host | `#{nato.rag.opensearch.host}` |
| Index Name | `#{nato.rag.opensearch.index}` |
| Username / Password | Knox basic auth |
| Vector / Text Field | `vector_embedding` / `text` |
| Vector Dimension | `3072` (or `0` to skip the check) |
| Create Index | `true` creates Lucene cosinesimil mapping when the index is missing |
| Certificate Path | `cm-auto-global_cacerts.pem` (ships in `upload/`) |

PDF and plain text use **Chunk Max Tokens** (default 600). A `%PDF` header, `.pdf` filename, or PDF mime type selects PyMuPDF.
