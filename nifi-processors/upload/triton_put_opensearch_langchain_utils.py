"""Shared helpers aligned with apache/nifi-python-extensions OpenSearchVectorUtils.

PutOpenSearchVectorAzure inlines the same stock props for CDF Auto-Loader (single-file sync).
Keep this module for full nifi-processors/upload/ tree deploys and tests.
"""
from __future__ import annotations

from nifiapi.properties import ExpressionLanguageScope, PropertyDescriptor, StandardValidators

L2 = ("L2 (Euclidean distance)", "l2")
L1 = ("L1 (Manhattan distance)", "l1")
LINF = ("L-infinity (chessboard) distance", "linf")
COSINESIMIL = ("Cosine similarity", "cosinesimil")

HTTP_HOST = PropertyDescriptor(
    name="HTTP Host",
    description="URL where OpenSearch is hosted (same as stock PutOpenSearchVector).",
    default_value="http://localhost:9200",
    required=True,
    validators=[StandardValidators.URL_VALIDATOR],
)
USERNAME = PropertyDescriptor(
    name="Username",
    description="Basic auth to OpenSearch (Knox cdp-proxy-api).",
    required=False,
    validators=[StandardValidators.NON_EMPTY_VALIDATOR],
)
PASSWORD = PropertyDescriptor(
    name="Password",
    description="Basic auth password.",
    required=False,
    sensitive=True,
    validators=[StandardValidators.NON_EMPTY_VALIDATOR],
)
CERTIFICATE_PATH = PropertyDescriptor(
    name="Certificate Path",
    description=(
        "CA PEM for TLS. Default cm-auto-global_cacerts.pem is shipped in the upload bundle "
        "(next to this processor on the NiFi node). Replace with CM AutoTLS export for CSS "
        "master:9200; sandbox Knox often uses the bundled Let's Encrypt staging root."
    ),
    default_value="cm-auto-global_cacerts.pem",
    required=False,
    validators=[StandardValidators.NON_EMPTY_VALIDATOR],
)
INDEX_NAME = PropertyDescriptor(
    name="Index Name",
    description="OpenSearch index name.",
    required=True,
    validators=[StandardValidators.NON_EMPTY_VALIDATOR],
    expression_language_scope=ExpressionLanguageScope.FLOWFILE_ATTRIBUTES,
)
VECTOR_FIELD = PropertyDescriptor(
    name="Vector Field Name",
    description="knn_vector field name.",
    default_value="vector_field",
    required=True,
    validators=[StandardValidators.NON_EMPTY_VALIDATOR],
    expression_language_scope=ExpressionLanguageScope.FLOWFILE_ATTRIBUTES,
)
TEXT_FIELD = PropertyDescriptor(
    name="Text Field Name",
    description="Text field name.",
    default_value="text",
    required=True,
    validators=[StandardValidators.NON_EMPTY_VALIDATOR],
    expression_language_scope=ExpressionLanguageScope.FLOWFILE_ATTRIBUTES,
)


def create_authentication_params(context) -> dict:
    from triton_tls_ca import resolve_upload_relative_ca

    username = context.getProperty(USERNAME).getValue()
    password = context.getProperty(PASSWORD).getValue()
    certificate_path = context.getProperty(CERTIFICATE_PATH).getValue()
    params: dict = {}
    if username is not None and password is not None:
        params["http_auth"] = (username, password)
    ca = resolve_upload_relative_ca(certificate_path)
    if ca:
        params["ca_certs"] = ca
    return params


def parse_documents(json_lines: str, id_field_name: str | None, file_name: str) -> dict:
    import json

    texts: list = []
    metadatas: list = []
    ids: list = []
    for i, line in enumerate(json_lines.split("\n"), start=1):
        if not line.strip():
            continue
        try:
            doc = json.loads(line)
        except Exception as exc:
            raise ValueError(f"Could not parse line {i} as JSON") from exc
        texts.append(doc.get("text"))
        metadata = doc.get("metadata") or {}
        filtered_metadata = {k: v for k, v in metadata.items() if v is not None}
        metadatas.append(filtered_metadata)
        doc_id = None
        if id_field_name:
            doc_id = metadata.get(id_field_name)
        if doc_id is None:
            doc_id = f"{file_name}-{i}"
        ids.append(doc_id)
    return {"texts": texts, "metadatas": metadatas, "ids": ids}