#!/usr/bin/env python3
"""Generate proj_triton_nato_rag-v1.json (CDF NiFi 2 export) from flow spec."""
from __future__ import annotations

import json
import time
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parent
SPEC = ROOT / "proj_triton_nato_rag-flow-spec.json"
PARAMS = ROOT / "nato-rag-parameter-groups.json"
OUT = ROOT / "proj_triton_nato_rag-v1.json"
OUT_CDF = ROOT / "proj_triton_nato_rag_flow_definition.json"
OUT_CDF_PG = ROOT / "proj_triton_nato_rag_pg_flow_definition.json"

# Match CDF deployment NiFi (e.g. 2.11.0.4.13 from diagnostics); override via CDF_NIFI_NAR_VERSION.
CDF_NAR_VERSION = __import__("os").environ.get("CDF_NIFI_NAR_VERSION", "2.11.0.4.13.0.2-1")
NIFI_STD = {"group": "org.apache.nifi", "artifact": "nifi-standard-nar", "version": CDF_NAR_VERSION}
NIFI_UPD = {"group": "org.apache.nifi", "artifact": "nifi-update-attribute-nar", "version": CDF_NAR_VERSION}
CDF_OS = {"group": "com.cloudera", "artifact": "nifi-cdf-objectstore-nar", "version": CDF_NAR_VERSION}
FETCH_CDP = "org.apache.nifi.processors.hadoop.FetchCDPObjectStore"
PUT_CDP = "org.apache.nifi.processors.hadoop.PutCDPObjectStore"
# NiFi 2.11 CDF: built-in Python processors use the same NAR line as standard bundles
# (not python-extensions 1.1.0 — that ghosts PartitionPdf/EmbedData/PutOpenSearchVector).
PY_EXT = {"group": "org.apache.nifi", "artifact": "python-extensions", "version": CDF_NAR_VERSION}
# CDF 2.11 often ships ChunkDocument, not ChunkData (override: CDF_RAG_CHUNK_PROCESSOR=ChunkData).
# ChunkDocument expects JSONL from ParseDocument; PartitionPdf output needs ChunkData (+ Jolt).
CHUNK_PROCESSOR = __import__("os").environ.get("CDF_RAG_CHUNK_PROCESSOR", "ChunkData")
# ReadyFlow pattern (default): OpenAI embeddings inside PutOpenSearchVector — no EmbedData.
# Legacy local/HuggingFace: CDF_RAG_EMBEDDING_MODE=embed_data (PutOpenSearchVector Embedding Model = Hugging Face).
CDF_RAG_EMBEDDING_MODE = __import__("os").environ.get("CDF_RAG_EMBEDDING_MODE", "openai_put_opensearch")
NIFI_JOLT = {"group": "org.apache.nifi", "artifact": "nifi-jolt-nar", "version": CDF_NAR_VERSION}

SCHED = {
    "schedulingStrategy": "TIMER_DRIVEN",
    "schedulingPeriod": "0 sec",
    "executionNode": "ALL",
    "penaltyDuration": "30 sec",
    "yieldDuration": "1 sec",
    "runDurationMillis": 25,
    "concurrentlySchedulableTaskCount": 1,
    "autoTerminatedRelationships": [],
    "retriedRelationships": [],
    "retryCount": 10,
    "maxBackoffPeriod": "10 mins",
    "backoffMechanism": "PENALIZE_FLOWFILE",
    "bulletinLevel": "WARN",
    "annotationData": None,
    "style": {},
    "scheduledState": "ENABLED",
}

PG_LAYOUT = {
    "executionEngine": "INHERITED",
    "maxConcurrentTasks": 1,
    "scheduledState": "ENABLED",
    "statelessFlowTimeout": "1 min",
}


def uid() -> str:
    return str(uuid.uuid4())


def nifi_instance_id() -> str:
    """NiFi canvas instance id (match proj_triton_showcase / CDP NiFi 2 pattern)."""
    return f"{uuid.uuid4().hex[:8]}-019a-1000-ffff-ffff{uuid.uuid4().hex[:12]}"


# Top-level flowContents only (proj_triton_showcase root); nested PGs use groupIdentifier = parent id.
ROOT_FLOW_NULLS = {
    "versionedFlowCoordinates": None,
    "groupIdentifier": None,
    "logFileSuffix": None,
}


def processor(
    *,
    name: str,
    type_name: str,
    bundle: dict,
    x: float,
    y: float,
    properties: dict | None = None,
    group_id: str,
    comments: str = "",
    scheduling_period: str | None = None,
    scheduling_strategy: str | None = None,
    auto_terminated: list[str] | None = None,
) -> dict:
    pid = uid()
    props = {k: v for k, v in (properties or {}).items() if v is not None}
    desc = {k: {"name": k, "displayName": k, "identifiesControllerService": False, "sensitive": False, "dynamic": True, "resourceDefinition": None} for k in props}
    for fixed in ("Routing Strategy", "JSONPath Expression", "Destination", "Return Type", "Null Value Representation", "Path Not Found Behavior", "Max String Length", "HTTP Method", "HTTP URL"):
        if fixed in props and fixed in desc:
            desc[fixed]["dynamic"] = False
    p = {
        "identifier": pid,
        "instanceIdentifier": nifi_instance_id(),
        "name": name,
        "comments": comments,
        "position": {"x": x, "y": y},
        "type": type_name,
        "bundle": bundle,
        "properties": props,
        "propertyDescriptors": desc,
        "componentType": "PROCESSOR",
        "groupIdentifier": group_id,
        **SCHED,
    }
    if scheduling_period:
        p["schedulingPeriod"] = scheduling_period
    if scheduling_strategy:
        p["schedulingStrategy"] = scheduling_strategy
    if auto_terminated is not None:
        p["autoTerminatedRelationships"] = auto_terminated
    return p


def connection(
    *,
    group_id: str,
    src_id: str,
    src_name: str,
    dst_id: str,
    dst_name: str,
    relationships: list[str],
) -> dict:
    return {
        "identifier": uid(),
        "instanceIdentifier": None,
        "name": "",
        "comments": None,
        "position": None,
        "source": {
            "id": src_id,
            "type": "PROCESSOR",
            "groupId": group_id,
            "name": src_name,
            "comments": None,
            "instanceIdentifier": None,
        },
        "destination": {
            "id": dst_id,
            "type": "PROCESSOR",
            "groupId": group_id,
            "name": dst_name,
            "comments": None,
            "instanceIdentifier": None,
        },
        "labelIndex": 1,
        "zIndex": 0,
        "selectedRelationships": relationships,
        "backPressureObjectThreshold": 10000,
        "backPressureDataSizeThreshold": "1 GB",
        "flowFileExpiration": "0 seconds",
        "prioritizers": [],
        "bends": [],
        "loadBalanceStrategy": "DO_NOT_LOAD_BALANCE",
        "partitioningAttribute": None,
        "loadBalanceCompression": "DO_NOT_COMPRESS",
        "componentType": "CONNECTION",
        "groupIdentifier": group_id,
    }


# NiFi 2.11 EmbedData marks "Model Name" sensitive — parameter must match (CDF assign PG error).
NATO_RAG_SENSITIVE_PARAMS = frozenset(
    {
        "nato.rag.opensearch.password",
        "nato.rag.embedding.model",
        "nato.rag.openai.api.key",
    }
)


def _put_opensearch_stock_host_props() -> dict:
    return {
        "HTTP Host": "#{nato.rag.opensearch.host}",
        "Index Name": "#{nato.rag.opensearch.index}",
        "Text Field Name": "#{nato.rag.opensearch.text.field}",
        "Vector Field Name": "#{nato.rag.opensearch.vector.field}",
        "Username": "#{nato.rag.opensearch.username}",
        "Password": "#{nato.rag.opensearch.password}",
        "Certificate Path": "cm-auto-global_cacerts.pem",
        "New Index Strategy": "Custom index mapping",
        "Engine": "lucene (lucene)",
        "Lucene Space Type": "Cosine similarity (cosinesimil)",
    }


def _put_opensearch_vector_azure_properties() -> dict:
    """PutOpenSearchVectorAzure 1.1.1+ (same OpenSearch props as stock + Azure embeddings)."""
    return {
        **_put_opensearch_stock_host_props(),
        "Azure OpenAI API Key": "#{nato.rag.azure.openai.api.key}",
        "Azure OpenAI Endpoint": "#{nato.rag.azure.openai.endpoint}",
        "Azure Deployment Name": "#{nato.rag.azure.openai.deployment}",
        "Azure API Version": "2024-02-01",
    }


def _put_opensearch_vector_properties() -> dict:
    """Property names match NiFi 2.11 PutOpenSearchVector (ReadyFlow S3 → OpenSearch)."""
    base = _put_opensearch_stock_host_props()
    if "Certificate Path" in base:
        base = {k: v for k, v in base.items() if k != "Certificate Path"}
    if CDF_RAG_EMBEDDING_MODE == "embed_data":
        return {
            **base,
            "Embedding Model": "Hugging Face Model",
            "HuggingFace Model": "#{nato.rag.embedding.model}",
            "HuggingFace API Key": "#{nato.rag.embedding.huggingface.api.key}",
        }
    return {
        **base,
        "Embedding Model": "OpenAI Model",
        "OpenAI Model": "#{nato.rag.openai.model}",
        "OpenAI API Key": "#{nato.rag.openai.api.key}",
    }


def _parameter_sensitive(name: str, explicit: bool | None) -> bool:
    if explicit is not None:
        return explicit
    if name in NATO_RAG_SENSITIVE_PARAMS or "password" in name:
        return True
    return False


def load_parameter_context() -> dict:
    """CDF catalog format: parameterContexts keyed by context *name* (see Triton_Data_Simulator_V2)."""
    groups = json.loads(PARAMS.read_text(encoding="utf-8"))
    grp = next(g for g in groups if g["name"] == "nato_rag")
    params = []
    for p in grp["parameters"]:
        entry: dict = {
            "name": p["name"],
            "description": "",
            "sensitive": _parameter_sensitive(p["name"], p.get("sensitive")),
            "provided": False,
        }
        if p.get("value") not in (None, ""):
            entry["value"] = p["value"]
        params.append(entry)
    return {
        "nato_rag": {
            "name": "nato_rag",
            "parameters": params,
            "inheritedParameterContexts": [],
            "componentType": "PARAMETER_CONTEXT",
        }
    }


def build_flow_contents() -> dict:
    gid = uid()
    procs: list[dict] = []
    by_name: dict[str, str] = {}

    def add(pr: dict) -> None:
        procs.append(pr)
        by_name[pr["name"]] = pr["identifier"]

    add(
        processor(
            name="TriggerIngest",
            type_name="org.apache.nifi.processors.standard.GenerateFlowFile",
            bundle=NIFI_STD,
            x=0,
            y=200,
            group_id=gid,
            properties={
                "character-set": "UTF-8",
                "Unique FlowFiles": "false",
                "File Size": "0B",
                "Data Format": "Text",
                "Batch Size": "1",
            },
            scheduling_strategy="CRON_DRIVEN",
            scheduling_period="#{nato.rag.ingest.cron}",
            comments="Manual: start once; scheduled: nightly ingest per parameter",
        )
    )
    add(
        processor(
            name="FetchManifest",
            type_name=FETCH_CDP,
            bundle=CDF_OS,
            x=400,
            y=200,
            group_id=gid,
            properties={
                "cdp-storage-location": "#{nato.rag.manifest.s3.prefix}",
                "filename": "sources.manifest.json",
            },
            comments="FetchCDPObjectStore — manifest (NiFi 2.11; replaces deprecated GetCDPObjectStore)",
        )
    )
    add(
        processor(
            name="SplitSources",
            type_name="org.apache.nifi.processors.standard.SplitJson",
            bundle=NIFI_STD,
            x=800,
            y=200,
            group_id=gid,
            properties={
                "JsonPath Expression": "$.sources",
                "Null Value Representation": "empty string",
            },
        )
    )
    add(
        processor(
            name="ExtractManifestFields",
            type_name="org.apache.nifi.processors.standard.EvaluateJsonPath",
            bundle=NIFI_STD,
            x=1200,
            y=200,
            group_id=gid,
            properties={
                "Destination": "flowfile-attribute",
                "Return Type": "auto-detect",
                "Null Value Representation": "empty string",
                "Path Not Found Behavior": "ignore",
                "Max String Length": "20 MB",
                "source_id": "$.source_id",
                "fetch.url": "$.fetch.url",
                "fetch.s3_object_key": "$.fetch.s3_object_key",
                "fetch.repo_path": "$.fetch.repo_path",
                "tier": "$.tier",
            },
        )
    )
    add(
        processor(
            name="SetRagAttributes",
            type_name="org.apache.nifi.processors.attributes.UpdateAttribute",
            bundle=NIFI_UPD,
            x=1600,
            y=200,
            group_id=gid,
            properties={
                "Store State": "Do not store state",
                "canonical-value-lookup-cache-size": "100",
                "rag.source_id": "${source_id}",
                "rag.fetch.url": "${fetch.url}",
                "rag.tier": "${tier}",
                "rag.s3_safe_id": "${source_id:replaceAll('[^a-zA-Z0-9._-]+', '-')}",
                "filename": "${rag.s3_safe_id}.pdf",
            },
        )
    )
    add(
        processor(
            name="RoutePdfOrRepo",
            type_name="org.apache.nifi.processors.standard.RouteOnAttribute",
            bundle=NIFI_STD,
            x=2000,
            y=200,
            group_id=gid,
            properties={
                "Routing Strategy": "Route to Property name",
                "s3_staged": "${fetch.s3_object_key:isEmpty():not()}",
                "pdf_url": "${fetch.url:matches('(?i).*\\\\.pdf.*')}",
                "repo": "${fetch.repo_path:isEmpty():not()}",
            },
            auto_terminated=["unmatched"],
        )
    )
    add(
        processor(
            name="FetchPdf",
            type_name="org.apache.nifi.processors.standard.InvokeHTTP",
            bundle=NIFI_STD,
            x=2400,
            y=0,
            group_id=gid,
            properties={
                "HTTP Method": "GET",
                "HTTP URL": "${rag.fetch.url}",
                "SSL Context Service": None,
                "Connection Timeout": "30 secs",
                "Socket Read Timeout": "60 secs",
                "Response Redirects Enabled": "True",
                "Response Body Ignored": "false",
                "Request Body Enabled": "false",
            },
            auto_terminated=["Original", "Retry", "No Retry", "Failure"],
        )
    )
    add(
        processor(
            name="ArchiveRawPdf",
            type_name=PUT_CDP,
            bundle=CDF_OS,
            x=2800,
            y=-80,
            group_id=gid,
            properties={
                "cdp-storage-location": "#{nato.rag.raw.s3.prefix}",
                "writing-strategy": "simpleWrite",
                "Directory": "${rag.s3_safe_id}",
                "Conflict Resolution Strategy": "replace",
            },
            comments="Optional provenance archive; terminate after put",
            auto_terminated=["success", "failure"],
        )
    )
    add(
        processor(
            name="FetchStagedPdf",
            type_name=FETCH_CDP,
            bundle=CDF_OS,
            x=2400,
            y=200,
            group_id=gid,
            properties={
                "cdp-storage-location": "#{nato.rag.raw.s3.prefix}",
                "filename": "${fetch.s3_object_key}",
            },
        )
    )
    add(
        processor(
            name="FetchRepoFile",
            type_name=FETCH_CDP,
            bundle=CDF_OS,
            x=2400,
            y=400,
            group_id=gid,
            properties={
                "cdp-storage-location": "#{nato.rag.manifest.s3.prefix}",
                "filename": "${fetch.repo_path}",
            },
        )
    )
    add(
        processor(
            name="PartitionPdf",
            type_name="PartitionPdf",
            bundle=PY_EXT,
            x=3200,
            y=120,
            group_id=gid,
            properties={},
            comments="CDF AI — configure PDF partition strategy in UI",
        )
    )
    chunk_props: dict = {}
    if CHUNK_PROCESSOR == "ChunkDocument":
        chunk_props = {
            "Chunking Strategy": "Recursively Split by Character",
            "Separator": "\\n\\n,\\n, ,",
            "Chunk Size": "1000",
            "Chunk Overlap": "200",
        }
    add(
        processor(
            name=CHUNK_PROCESSOR,
            type_name=CHUNK_PROCESSOR,
            bundle=PY_EXT,
            x=3600,
            y=120,
            group_id=gid,
            properties=chunk_props,
            comments="CDF 2.11: ChunkDocument (json-lines text+metadata); set CDF_RAG_CHUNK_PROCESSOR=ChunkData on older clusters",
        )
    )
    add(
        processor(
            name="NatoRagChunkExtract",
            type_name="NatoRagChunkExtract",
            bundle=PY_EXT,
            x=3200,
            y=400,
            group_id=gid,
            properties={"Output Format": "opensearch_jsonl"},
            comments="Requires NatoRagChunkExtract.py on NiFi extensions path",
        )
    )
    put_os_x = 4400
    chunk_sink = "PutOpenSearchVector"
    if CHUNK_PROCESSOR == "ChunkData":
        add(
            processor(
                name="SplitChunkJson",
                type_name="org.apache.nifi.processors.standard.SplitJson",
                bundle=NIFI_STD,
                x=3880,
                y=120,
                group_id=gid,
                properties={
                    "JsonPath Expression": "$",
                    "Null Value Representation": "empty string",
                },
            )
        )
        add(
            processor(
                name="FormatChunkForOpenSearch",
                type_name="org.apache.nifi.processors.jolt.JoltTransformJSON",
                bundle=NIFI_JOLT,
                x=4140,
                y=120,
                group_id=gid,
                properties={
                    "JSON Source": "FLOW_FILE",
                    "Jolt Transform": "jolt-transform-shift",
                    "Jolt Specification": (
                        "{\n"
                        '  "partition_value": "text",\n'
                        '  "page_content": "text",\n'
                        '  "partition_id": "metadata.partition_id",\n'
                        '  "partition_sectionID": "metadata.partition_sectionID"\n'
                        "}"
                    ),
                },
                comments="ChunkData (ReadyFlow) → PutOpenSearchVector json-lines text+metadata",
            )
        )
        chunk_sink = "FormatChunkForOpenSearch"
        put_os_x = 4400

    add(
        processor(
            name="PutOpenSearchVector",
            type_name="PutOpenSearchVector",
            bundle=PY_EXT,
            x=put_os_x,
            y=260,
            group_id=gid,
            properties=_put_opensearch_vector_properties(),
            comments="ReadyFlow: OpenAI embeddings in-processor (default); monitor failure (KPI)",
        )
    )

    conns = []
    pairs = [
        ("TriggerIngest", "FetchManifest", ["success"]),
        ("FetchManifest", "SplitSources", ["success"]),
        ("SplitSources", "ExtractManifestFields", ["split"]),
        ("ExtractManifestFields", "SetRagAttributes", ["matched"]),
        ("SetRagAttributes", "RoutePdfOrRepo", ["success"]),
        ("RoutePdfOrRepo", "FetchPdf", ["pdf_url"]),
        ("RoutePdfOrRepo", "FetchStagedPdf", ["s3_staged"]),
        ("RoutePdfOrRepo", "FetchRepoFile", ["repo"]),
        ("FetchPdf", "ArchiveRawPdf", ["Response"]),
        ("FetchPdf", "PartitionPdf", ["Response"]),
        ("FetchStagedPdf", "PartitionPdf", ["success"]),
        ("PartitionPdf", CHUNK_PROCESSOR, ["success"]),
        (CHUNK_PROCESSOR, chunk_sink, ["success"]),
        ("FetchRepoFile", "NatoRagChunkExtract", ["success"]),
        ("NatoRagChunkExtract", "PutOpenSearchVector", ["success"]),
    ]
    if CHUNK_PROCESSOR == "ChunkData":
        pairs.extend(
            [
                ("SplitChunkJson", "FormatChunkForOpenSearch", ["split"]),
                ("FormatChunkForOpenSearch", "PutOpenSearchVector", ["success"]),
            ]
        )
        # Replace direct CHUNK_PROCESSOR → chunk_sink with split chain
        pairs = [p for p in pairs if p != (CHUNK_PROCESSOR, chunk_sink, ["success"])]
        pairs.append((CHUNK_PROCESSOR, "SplitChunkJson", ["success"]))
    for src, dst, rels in pairs:
        conns.append(
            connection(
                group_id=gid,
                src_id=by_name[src],
                src_name=src,
                dst_id=by_name[dst],
                dst_name=dst,
                relationships=rels,
            )
        )

    spec_comments = json.loads(SPEC.read_text())["process_group"]["comments"]

    def pg_shell(
        *,
        name: str,
        identifier: str,
        instance_id: str,
        position: dict,
        processors: list,
        connections: list,
        parent_group_id: str | None,
        comments: str,
    ) -> dict:
        pg = {
            "identifier": identifier,
            "instanceIdentifier": instance_id,
            "name": name,
            "comments": comments,
            "position": position,
            "processGroups": [],
            "remoteProcessGroups": [],
            "processors": processors,
            "connections": connections,
            "funnels": [],
            "inputPorts": [],
            "outputPorts": [],
            "labels": [],
            "controllerServices": [],
            "defaultFlowFileExpiration": "0 sec",
            "defaultBackPressureObjectThreshold": 10000,
            "defaultBackPressureDataSizeThreshold": "1 GB",
            "flowFileConcurrency": "UNBOUNDED",
            "flowFileOutboundPolicy": "STREAM_WHEN_AVAILABLE",
            "componentType": "PROCESS_GROUP",
            "parameterContextName": "nato_rag",
            **PG_LAYOUT,
        }
        if parent_group_id is not None:
            pg["groupIdentifier"] = parent_group_id
        return pg

    # CDF Catalog import: one versioned PG with processors on flowContents root (NiFi
    # “download on process group”). Nested wrapper + child PG fails *versioned process
    # group* on several CDF backends; flat layout matches proj_triton_nato_rag_pg_*.
    root = pg_shell(
        name="proj_triton_nato_rag",
        identifier=gid,
        instance_id=nifi_instance_id(),
        position={"x": 400.0, "y": 200.0},
        processors=procs,
        connections=conns,
        parent_group_id=None,
        comments=spec_comments,
    )
    return {**root, **ROOT_FLOW_NULLS}


def build_flow() -> dict:
    flow_contents = build_flow_contents()
    flow_id = uid()
    return {
        "snapshotMetadata": {
            "registryIdentifier": None,
            "registryName": None,
            "branch": None,
            "bucketIdentifier": None,
            "flowIdentifier": flow_id,
            "flowName": "proj_triton_nato_rag",
            "version": 1,
            "timestamp": int(time.time() * 1000),
            "author": "triton-build_proj_triton_nato_rag_flow.py",
            "comments": "TTYD NATO/STANAG RAG ingest — separate from proj_triton_showcase",
        },
        "flow": None,
        "bucket": None,
        "flowContents": flow_contents,
        "externalControllerServices": {},
        "parameterContexts": load_parameter_context(),
        "flowEncodingVersion": "1.0",
        "latest": False,
    }


def build_cdf_catalog_import(snapshot: dict) -> dict:
    """NiFi 'Download flow definition' shape for CDF Catalog → Import Flow Definition."""
    return {
        "flowContents": snapshot["flowContents"],
        "externalControllerServices": snapshot.get("externalControllerServices") or {},
        "parameterContexts": snapshot.get("parameterContexts") or {},
        "flowEncodingVersion": snapshot.get("flowEncodingVersion") or "1.0",
        "parameterProviders": {},
        "latest": False,
    }


def main() -> None:
    payload = build_flow()
    OUT.write_text(json.dumps(payload, separators=(",", ":")), encoding="utf-8")
    cdf = build_cdf_catalog_import(payload)
    OUT_CDF.write_text(json.dumps(cdf, separators=(",", ":")), encoding="utf-8")
    # Legacy alias: same bytes as flow_definition (flat single PG).
    OUT_CDF_PG.write_text(json.dumps(cdf, separators=(",", ":")), encoding="utf-8")
    fc = payload["flowContents"]
    n_proc = len(fc["processors"])
    n_conn = len(fc["connections"])
    print(
        f"Wrote {OUT.name}, {OUT_CDF.name}, {OUT_CDF_PG.name} "
        f"({n_proc} processors, {n_conn} connections)"
    )


if __name__ == "__main__":
    main()