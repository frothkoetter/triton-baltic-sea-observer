"""
Stock PutOpenSearchVector behavior (LangChain + opensearch-py) with Azure OpenAI embeddings only.

Drop-in replacement for org PutOpenSearchVector when you use Azure deployment embeddings
and the same HTTP Host / Username / Password / Certificate Path as ReadyFlow.
No Kerberos — same OpenSearch auth as upstream:
https://github.com/apache/nifi-python-extensions/blob/main/src/extensions/vectorstores/PutOpenSearchVector.py

Deploy beside this file on the NiFi node (python/extensions):
  triton_put_opensearch_langchain_utils.py, triton_tls_ca.py, cm-auto-global_cacerts.pem
(or redeploy the full nifi-processors/upload/ directory).
"""
from __future__ import annotations

import sys
from pathlib import Path

_EXT_DIR = Path(__file__).resolve().parent
if str(_EXT_DIR) not in sys.path:
    sys.path.insert(0, str(_EXT_DIR))

from langchain.vectorstores import OpenSearchVectorSearch
from nifiapi.flowfiletransform import FlowFileTransform, FlowFileTransformResult
from nifiapi.properties import ExpressionLanguageScope, PropertyDependency, PropertyDescriptor, StandardValidators

try:
    from triton_put_opensearch_langchain_utils import (
        CERTIFICATE_PATH,
        COSINESIMIL,
        HTTP_HOST,
        INDEX_NAME,
        L1,
        L2,
        LINF,
        PASSWORD,
        TEXT_FIELD,
        USERNAME,
        VECTOR_FIELD,
        create_authentication_params,
        parse_documents,
    )
except ModuleNotFoundError as exc:
    raise ModuleNotFoundError(
        "Missing triton_put_opensearch_langchain_utils.py (and usually triton_tls_ca.py) "
        "in the NiFi Python extensions directory next to PutOpenSearchVectorAzure.py. "
        "Copy the full nifi-processors/upload/ folder or at least those helpers."
    ) from exc


class PutOpenSearchVectorAzure(FlowFileTransform):
    class Java:
        implements = ["org.apache.nifi.python.processor.FlowFileTransform"]

    class ProcessorDetails:
        version = "1.0.3"
        description = (
            "Like NiFi PutOpenSearchVector (LangChain OpenSearchVectorSearch) but embeddings "
            "from Azure OpenAI (deployment). OpenSearch: Username/Password + optional CA — "
            "not Kerberos."
        )
        dependencies = ["langchain==0.1.11", "opensearch-py==2.5.0", "openai>=1.9.0"]
        tags = ["triton", "opensearch", "vector", "azure", "embeddings", "langchain"]

    NMSLIB = ("nmslib (Non-Metric Space Library)", "nmslib")
    FAISS = ("faiss (Facebook AI Similarity Search)", "faiss")
    LUCENE = ("lucene", "lucene")
    ENGINE_VALUES = dict([NMSLIB, FAISS, LUCENE])
    INNERPRODUCT = ("Inner product", "innerproduct")
    NMSLIB_SPACE_TYPE_VALUES = dict([L2, L1, LINF, COSINESIMIL, INNERPRODUCT])
    FAISS_SPACE_TYPE_VALUES = dict([L2, INNERPRODUCT])
    LUCENE_SPACE_TYPE_VALUES = dict([L2, COSINESIMIL])
    DEFAULT_INDEX_MAPPING = "Default index mapping"
    CUSTOM_INDEX_MAPPING = "Custom index mapping"

    AZURE_OPENAI_API_KEY = PropertyDescriptor(
        name="Azure OpenAI API Key",
        description="Azure key (#{nato.rag.azure.openai.api.key}).",
        required=True,
        sensitive=True,
    )
    AZURE_ENDPOINT = PropertyDescriptor(
        name="Azure OpenAI Endpoint",
        description="Resource base URL, e.g. https://myresource.openai.azure.com/",
        required=True,
        validators=[StandardValidators.NON_EMPTY_VALIDATOR],
    )
    AZURE_DEPLOYMENT = PropertyDescriptor(
        name="Azure Deployment Name",
        description="Embedding deployment id (#{nato.rag.azure.openai.deployment}).",
        required=True,
        validators=[StandardValidators.NON_EMPTY_VALIDATOR],
    )
    AZURE_API_VERSION = PropertyDescriptor(
        name="Azure API Version",
        description="Azure OpenAI API version.",
        default_value="2024-02-01",
        required=True,
    )

    DOC_ID_FIELD_NAME = PropertyDescriptor(
        name="Document ID Field Name",
        description="Metadata field for document id; else filename-N.",
        required=False,
        validators=[StandardValidators.NON_EMPTY_VALIDATOR],
        expression_language_scope=ExpressionLanguageScope.FLOWFILE_ATTRIBUTES,
    )
    NEW_INDEX_STRATEGY = PropertyDescriptor(
        name="New Index Strategy",
        description=(
            "Mapping strategy for new index creation. Default template uses "
            "{engine: nmslib, space_type: l2, ef_search: 512, ef_construction: 512, m: 16}."
        ),
        allowable_values=[DEFAULT_INDEX_MAPPING, CUSTOM_INDEX_MAPPING],
        default_value=DEFAULT_INDEX_MAPPING,
        required=False,
    )
    ENGINE = PropertyDescriptor(
        name="Engine",
        description="Approximate k-NN library for indexing and search.",
        allowable_values=ENGINE_VALUES.keys(),
        default_value=NMSLIB[0],
        required=False,
        dependencies=[PropertyDependency(NEW_INDEX_STRATEGY, CUSTOM_INDEX_MAPPING)],
    )
    NMSLIB_SPACE_TYPE = PropertyDescriptor(
        name="NMSLIB Space Type",
        description="Vector space used to calculate distance between vectors.",
        allowable_values=NMSLIB_SPACE_TYPE_VALUES.keys(),
        default_value=L2[0],
        required=False,
        dependencies=[
            PropertyDependency(NEW_INDEX_STRATEGY, CUSTOM_INDEX_MAPPING),
            PropertyDependency(ENGINE, NMSLIB[0]),
        ],
    )
    FAISS_SPACE_TYPE = PropertyDescriptor(
        name="FAISS Space Type",
        description="Vector space used to calculate distance between vectors.",
        allowable_values=FAISS_SPACE_TYPE_VALUES.keys(),
        default_value=L2[0],
        required=False,
        dependencies=[
            PropertyDependency(NEW_INDEX_STRATEGY, CUSTOM_INDEX_MAPPING),
            PropertyDependency(ENGINE, FAISS[0]),
        ],
    )
    LUCENE_SPACE_TYPE = PropertyDescriptor(
        name="LUCENE Space Type",
        description="Vector space used to calculate distance between vectors.",
        allowable_values=LUCENE_SPACE_TYPE_VALUES.keys(),
        default_value=L2[0],
        required=False,
        dependencies=[
            PropertyDependency(NEW_INDEX_STRATEGY, CUSTOM_INDEX_MAPPING),
            PropertyDependency(ENGINE, LUCENE[0]),
        ],
    )
    EF_SEARCH = PropertyDescriptor(
        name="EF Search",
        description="Dynamic list size during k-NN searches (higher = more accurate, slower).",
        default_value="512",
        required=False,
        validators=[StandardValidators.NON_NEGATIVE_INTEGER_VALIDATOR],
        dependencies=[PropertyDependency(NEW_INDEX_STRATEGY, CUSTOM_INDEX_MAPPING)],
    )
    EF_CONSTRUCTION = PropertyDescriptor(
        name="EF Construction",
        description="Dynamic list size during k-NN graph creation (higher = more accurate, slower indexing).",
        default_value="512",
        required=False,
        validators=[StandardValidators.NON_NEGATIVE_INTEGER_VALIDATOR],
        dependencies=[PropertyDependency(NEW_INDEX_STRATEGY, CUSTOM_INDEX_MAPPING)],
    )
    M = PropertyDescriptor(
        name="M",
        description=(
            "Bidirectional links per new element in the k-NN graph; impacts memory (typical range 2–100)."
        ),
        default_value="16",
        required=False,
        validators=[StandardValidators.NON_NEGATIVE_INTEGER_VALIDATOR],
        dependencies=[PropertyDependency(NEW_INDEX_STRATEGY, CUSTOM_INDEX_MAPPING)],
    )

    property_descriptors = [
        AZURE_OPENAI_API_KEY,
        AZURE_ENDPOINT,
        AZURE_DEPLOYMENT,
        AZURE_API_VERSION,
        HTTP_HOST,
        USERNAME,
        PASSWORD,
        CERTIFICATE_PATH,
        INDEX_NAME,
        DOC_ID_FIELD_NAME,
        VECTOR_FIELD,
        TEXT_FIELD,
        NEW_INDEX_STRATEGY,
        ENGINE,
        NMSLIB_SPACE_TYPE,
        FAISS_SPACE_TYPE,
        LUCENE_SPACE_TYPE,
        EF_SEARCH,
        EF_CONSTRUCTION,
        M,
    ]

    embeddings = None

    def __init__(self, **kwargs):
        pass

    def getPropertyDescriptors(self):
        return self.property_descriptors

    @staticmethod
    def _azure_embeddings(context):
        from langchain.embeddings.openai import OpenAIEmbeddings

        key = (context.getProperty(PutOpenSearchVectorAzure.AZURE_OPENAI_API_KEY).getValue() or "").strip()
        endpoint = (context.getProperty(PutOpenSearchVectorAzure.AZURE_ENDPOINT).getValue() or "").strip().rstrip("/")
        deployment = (context.getProperty(PutOpenSearchVectorAzure.AZURE_DEPLOYMENT).getValue() or "").strip()
        version = (
            context.getProperty(PutOpenSearchVectorAzure.AZURE_API_VERSION).getValue() or "2024-02-01"
        ).strip()
        if not key or not endpoint or not deployment:
            raise RuntimeError("Azure OpenAI API Key, Endpoint, and Deployment Name are required")
        return OpenAIEmbeddings(
            openai_api_key=key,
            model=deployment,
            openai_api_base=endpoint,
            openai_api_type="azure",
            openai_api_version=version,
        )

    def onScheduled(self, context):
        self.embeddings = self._azure_embeddings(context)

    def transform(self, context, flowfile):
        file_name = flowfile.getAttribute("filename")
        http_host = context.getProperty(HTTP_HOST).evaluateAttributeExpressions(flowfile).getValue()
        index_name = context.getProperty(INDEX_NAME).evaluateAttributeExpressions(flowfile).getValue()
        id_field_name = context.getProperty(self.DOC_ID_FIELD_NAME).evaluateAttributeExpressions(flowfile).getValue()
        vector_field = context.getProperty(VECTOR_FIELD).evaluateAttributeExpressions(flowfile).getValue()
        text_field = context.getProperty(TEXT_FIELD).evaluateAttributeExpressions(flowfile).getValue()
        new_index_strategy = context.getProperty(self.NEW_INDEX_STRATEGY).evaluateAttributeExpressions().getValue()

        params = {"vector_field": vector_field, "text_field": text_field}
        params.update(create_authentication_params(context))

        if new_index_strategy == self.CUSTOM_INDEX_MAPPING:
            engine = context.getProperty(self.ENGINE).evaluateAttributeExpressions().getValue()
            params["engine"] = self.ENGINE_VALUES.get(engine)
            if engine == self.NMSLIB[0]:
                space_type = context.getProperty(self.NMSLIB_SPACE_TYPE).evaluateAttributeExpressions().getValue()
                params["space_type"] = self.NMSLIB_SPACE_TYPE_VALUES.get(space_type)
            if engine == self.FAISS[0]:
                space_type = context.getProperty(self.FAISS_SPACE_TYPE).evaluateAttributeExpressions().getValue()
                params["space_type"] = self.FAISS_SPACE_TYPE_VALUES.get(space_type)
            if engine == self.LUCENE[0]:
                space_type = context.getProperty(self.LUCENE_SPACE_TYPE).evaluateAttributeExpressions().getValue()
                params["space_type"] = self.LUCENE_SPACE_TYPE_VALUES.get(space_type)
            params["ef_search"] = context.getProperty(self.EF_SEARCH).evaluateAttributeExpressions().asInteger()
            params["ef_construction"] = context.getProperty(self.EF_CONSTRUCTION).evaluateAttributeExpressions().asInteger()
            params["m"] = context.getProperty(self.M).evaluateAttributeExpressions().asInteger()

        json_lines = flowfile.getContentsAsBytes().decode()
        parsed_documents = parse_documents(json_lines, id_field_name, file_name)

        vectorstore = OpenSearchVectorSearch(
            opensearch_url=http_host,
            index_name=index_name,
            embedding_function=self.embeddings,
            **params,
        )
        vectorstore.add_texts(
            texts=parsed_documents["texts"],
            metadatas=parsed_documents["metadatas"],
            ids=parsed_documents["ids"],
            **params,
        )
        return FlowFileTransformResult(relationship="success")