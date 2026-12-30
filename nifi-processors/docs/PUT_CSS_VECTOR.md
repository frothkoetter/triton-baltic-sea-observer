# PutCssVector — Cloudera Semantic Search embeddings

`upload/PutCssVector.py` is the processor from [frothkoetter/nifi-css-embeddings](https://github.com/frothkoetter/nifi-css-embeddings) (`PutCssVector/PutCssVector.py`, upstream **1.2.6**). This copy is **1.2.7** only so NiFi rebuilds the venv and installs dependencies. Behavior matches upstream.

It embeds JSONL (`text` + `metadata`) with OpenAI or Azure OpenAI and writes the vectors with LangChain `OpenSearchVectorSearch`, the same HTTP host, index, username, and password path as stock `PutOpenSearchVector`. Knox uses **Knox Token** and the `cdp-proxy-token` URL.

**1.2.9** also accepts records that have no `text` field. The embedded string is taken from `tweet` (MessengerSimulator / SOCMINT), then `page_content`, `partition_value`, `chunk`, or `content`. Other scalar fields (`scenario_id`, `latitude`, `trust_tag`, and so on) are stored as metadata. Nulls are dropped. A JSON array of those records is accepted too.

**Text Field Name** is the field written into OpenSearch. It does not choose the input key. SOCMINT input is read from `tweet` even when Text Field Name stays `text`.

**1.2.10** writes Knox batches as one document per POST: raw bytes, `Content-Length`, and `Connection: close`. A chunked bulk body makes the `cdp-proxy-token` servlet return HTTP 500 `NonRepeatableRequestException` on `/_bulk`.

**1.2.11** stops the simulator loop from overwriting the same ids. With **Document ID Field Name** empty, each `_id` is `filename-line-hash`. A new message gets a new id. The same bytes on a retry update the same document. Do not set that property to `scenario_id`; many posts share it.

## Why startup failed with `No module named 'azure'`

`_azure_client` imports `AzureKeyCredential` from `azure.core`. That package is **azure-core**. Upstream keeps the pins in `PutCssVector/requirements.txt` next to the processor:

| Package | Pin |
|---------|-----|
| openai | `1.58.1` |
| azure-core | `1.32.0` |
| langchain | `0.1.11` |
| opensearch-py | `2.4.2` |

A flat sync of `upload/` into `python/extensions/` does not create that subdirectory, and the shared `upload/requirements.txt` must stay empty (NiFi installs it for every processor). **1.2.7** lists the same pins on `ProcessorDetails.dependencies`, so NiFi pip-installs them into this processor's venv only.

`pymupdf` is not part of this processor.

After sync, stop the processor and delete `/var/opt/nifi/python/work/extensions/PutCssVector/` so pip runs again. The first start waits on that install.

## Properties

See the upstream README. Typical TRITON values:

| Property | Value |
|----------|--------|
| Embeddings Provider | `azureopenai` |
| API Key | `#{nato.rag.azure.openai.api.key}` |
| Azure OpenAI Endpoint | `#{nato.rag.azure.openai.endpoint}` |
| Deployment | `#{nato.rag.azure.openai.deployment}` |
| API Version | `2024-12-01-preview` |
| HTTP Host | Knox `cdp-proxy-token` OpenSearch URL |
| Knox Token | Knox JWT (basic auth is not sent when this is set) |
| Index Name | `#{nato.rag.opensearch.index}` |
| Embedding Size | `768` |
