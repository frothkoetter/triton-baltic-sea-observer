"""
Stock PutOpenSearchVector behavior (LangChain + opensearch-py) with Azure OpenAI embeddings only.

Drop-in replacement for org PutOpenSearchVector when you use Azure deployment embeddings
and the same HTTP Host / Username / Password / Certificate Path as ReadyFlow.
No Kerberos — same OpenSearch auth as upstream:
https://github.com/apache/nifi-python-extensions/blob/main/src/extensions/vectorstores/PutOpenSearchVector.py

Self-contained for CDF Python Auto-Loader (syncs this .py only). Also deploy
cm-auto-global_cacerts.pem beside this file for the default Certificate Path.

First start may show “In the process of loading Processor code” for ~30–60s while
pip installs langchain/opensearch-py into the processor venv — that is normal.
"""
from __future__ import annotations

import base64
import json
import os
import re
import shutil
import subprocess
import tempfile
from pathlib import Path
from typing import Any

from langchain.vectorstores import OpenSearchVectorSearch
from nifiapi.flowfiletransform import FlowFileTransform, FlowFileTransformResult
from nifiapi.properties import ExpressionLanguageScope, PropertyDependency, PropertyDescriptor, StandardValidators

try:
    from nifiapi.__jvm__ import JvmHolder
except ImportError:

    class JvmHolder:  # type: ignore[no-redef]
        jvm = None

_EXT_DIR = Path(__file__).resolve().parent
_CA_PEM_BASENAME = "cm-auto-global_cacerts.pem"

# CDP NiFi / Knox: CM AutoTLS bundle (same paths as triton_tls_ca.py; inlined for CDF single-file sync).
_NODE_CA_CANDIDATES: tuple[str, ...] = (
    "/opt/nifi/nifi-current/python/extensions/cm-auto-global_cacerts.pem",
    "/opt/cloudera/AutoTLS/cm-auto-global_cacerts.pem",
    "/etc/cloudera/autotls/cm-auto-global_cacerts.pem",
    "/var/lib/cloudera-scm-agent/certs/cm-auto-global_cacerts.pem",
    "/var/lib/cloudera-scm-agent/agent-cert/cm-auto-global_cacerts.pem",
    "/home/cdsw/cm-auto-global_cacerts.pem",
    "/etc/nifi/certs/cm-auto-global_cacerts.pem",
    "/opt/nifi/nifi-current/conf/cm-auto-global_cacerts.pem",
)
_CA_SEARCH_ROOTS: tuple[str, ...] = (
    "/opt/cloudera",
    "/etc/cloudera",
    "/etc/nifi",
    "/var/lib/nifi",
    "/var/lib/cloudera-scm-agent",
    "/opt/nifi",
)

L2 = ("L2 (Euclidean distance)", "l2")
L1 = ("L1 (Manhattan distance)", "l1")
LINF = ("L-infinity (chessboard) distance", "linf")
COSINESIMIL = ("Cosine similarity", "cosinesimil")


def _usable_pem(path: str) -> bool:
    try:
        p = Path(path)
        return p.is_file() and p.stat().st_size > 0 and "-----BEGIN" in p.read_text(encoding="utf-8", errors="ignore")
    except OSError:
        return False


def _discover_ca_certificate_path() -> str:
    for candidate in _NODE_CA_CANDIDATES:
        if _usable_pem(candidate):
            return candidate
    for root in _CA_SEARCH_ROOTS:
        if not os.path.isdir(root):
            continue
        for dirpath, dirnames, filenames in os.walk(root):
            depth = dirpath[len(root) :].count(os.sep) if dirpath.startswith(root) else 0
            if depth > 6:
                dirnames.clear()
                continue
            if _CA_PEM_BASENAME in filenames:
                found = os.path.join(dirpath, _CA_PEM_BASENAME)
                if _usable_pem(found):
                    return found
    return ""


_JVM_TRUSTSTORE_PEM_CACHE: str = ""
_LAST_JVM_TRUST_EXPORT_ERROR: str = ""


def _java_new(jvm: Any, class_name: str, arg: str) -> Any:
    """CDF Py4J: jvm.java.io.File(path) is often a non-callable JavaPackage."""
    try:
        cls = jvm
        for part in class_name.split("."):
            cls = getattr(cls, part)
        return cls(arg)
    except TypeError as exc:
        if "not callable" not in str(exc) and "JavaPackage" not in str(exc):
            raise
    jclass = jvm.java.lang.Class.forName(class_name)
    string_cls = jvm.java.lang.Class.forName("java.lang.String")
    ctor = jclass.getConstructor(string_cls)
    return ctor.newInstance([arg])


def _java_file(jvm: Any, path: str) -> Any:
    return _java_new(jvm, "java.io.File", path)


def _java_byte_array_to_bytes(jvm: Any, arr: Any) -> bytes:
    if arr is None:
        return b""
    try:
        return bytes(arr)
    except TypeError:
        pass
    reflect = jvm.java.lang.reflect.Array
    length = int(reflect.getLength(arr))
    return bytes(int(reflect.getByte(arr, i)) & 0xFF for i in range(length))


def _jvm_char_array(jvm: Any, text: str) -> Any:
    pwd = text or ""
    if not pwd:
        return None
    try:
        return jvm.java.lang.String(pwd).toCharArray()
    except (AttributeError, TypeError):
        pass
    char_type = jvm.java.lang.Character.TYPE
    arr = jvm.java.lang.reflect.Array.newInstance(char_type, len(pwd))
    reflect = jvm.java.lang.reflect.Array
    for i, ch in enumerate(pwd):
        reflect.set(arr, i, ch)
    return arr


def _keystore_aliases_to_pem(jvm: Any, ks: Any) -> str:
    aliases = ks.aliases()
    pem_chunks: list[str] = []
    while aliases.hasMoreElements():
        alias = str(aliases.nextElement())
        if not (ks.isCertificateEntry(alias) or ks.isKeyEntry(alias)):
            continue
        cert = ks.getCertificate(alias)
        if cert is None:
            continue
        der = _java_byte_array_to_bytes(jvm, cert.getEncoded())
        if not der:
            continue
        b64 = base64.encodebytes(der).decode("ascii")
        pem_chunks.append(f"-----BEGIN CERTIFICATE-----\n{b64}-----END CERTIFICATE-----\n")
    if not pem_chunks:
        return ""
    fd, out_path = tempfile.mkstemp(prefix="nifi-jvm-trust-", suffix=".pem")
    os.close(fd)
    with open(out_path, "w", encoding="utf-8") as out:
        out.writelines(pem_chunks)
    return out_path


def _load_jvm_truststore_keystore(jvm: Any, ts_path: str, ts_pass: str) -> Any | None:
    global _LAST_JVM_TRUST_EXPORT_ERROR
    lowered = ts_path.lower()
    if lowered.endswith(".jks"):
        types: list[str | None] = ["JKS", None]
    elif lowered.endswith(".p12") or lowered.endswith(".pkcs12"):
        types = ["PKCS12", None]
    else:
        types = [None]
    seen: set[str | None] = set()
    for kstype in types:
        if kstype in seen:
            continue
        seen.add(kstype)
        try:
            if kstype:
                ks = jvm.java.security.KeyStore.getInstance(kstype)
            else:
                ks = jvm.java.security.KeyStore.getInstance(jvm.java.security.KeyStore.getDefaultType())
            fis = _java_new(jvm, "java.io.FileInputStream", ts_path)
            try:
                pwd = _jvm_char_array(jvm, ts_pass)
                if pwd is None:
                    ks.load(fis, None)
                else:
                    ks.load(fis, pwd)
            finally:
                fis.close()
            return ks
        except Exception as exc:
            _LAST_JVM_TRUST_EXPORT_ERROR = f"KeyStore.load({kstype or 'default'}): {exc}"
    return None


def _export_truststore_keytool(ts_path: str, ts_pass: str) -> str:
    global _LAST_JVM_TRUST_EXPORT_ERROR
    keytool = shutil.which("keytool")
    if not keytool or not os.path.isfile(ts_path):
        return ""
    attempts: list[list[str]] = []
    if ts_pass:
        attempts.append([keytool, "-list", "-rfc", "-keystore", ts_path, "-storepass", ts_pass])
    attempts.append([keytool, "-list", "-rfc", "-keystore", ts_path])
    for cmd in attempts:
        try:
            proc = subprocess.run(
                cmd,
                capture_output=True,
                text=True,
                timeout=60,
                check=False,
            )
        except (OSError, subprocess.TimeoutExpired) as exc:
            _LAST_JVM_TRUST_EXPORT_ERROR = f"keytool: {exc}"
            continue
        out = (proc.stdout or "") + (proc.stderr or "")
        if proc.returncode != 0 or "-----BEGIN CERTIFICATE-----" not in out:
            _LAST_JVM_TRUST_EXPORT_ERROR = f"keytool rc={proc.returncode}: {out[:300]}"
            continue
        fd, out_path = tempfile.mkstemp(prefix="nifi-keytool-trust-", suffix=".pem")
        os.close(fd)
        with open(out_path, "w", encoding="utf-8") as pem_out:
            for line in out.splitlines():
                if line.startswith("Warning:") or line.startswith("Keystore type:"):
                    continue
                if line.startswith("Your keystore contains") or line.startswith("Certificate fingerprint"):
                    continue
                pem_out.write(line + "\n")
        if _usable_pem(out_path):
            return out_path
        os.unlink(out_path)
    return ""


def _export_jvm_truststore_to_pem(jvm: Any) -> str:
    """Materialize NiFi JVM trustStore CAs for urllib3 (CDF pods without CM PEM on disk)."""
    global _JVM_TRUSTSTORE_PEM_CACHE, _LAST_JVM_TRUST_EXPORT_ERROR
    if _JVM_TRUSTSTORE_PEM_CACHE and _usable_pem(_JVM_TRUSTSTORE_PEM_CACHE):
        return _JVM_TRUSTSTORE_PEM_CACHE
    _LAST_JVM_TRUST_EXPORT_ERROR = ""
    try:
        System = jvm.java.lang.System
        ts_path = str(System.getProperty("javax.net.ssl.trustStore") or "").strip()
        if not ts_path or not _java_file(jvm, ts_path).isFile():
            _LAST_JVM_TRUST_EXPORT_ERROR = f"trustStore missing or not a file: {ts_path!r}"
            return ""
        if _usable_pem(ts_path):
            _JVM_TRUSTSTORE_PEM_CACHE = ts_path
            return ts_path
        ts_pass = str(System.getProperty("javax.net.ssl.trustStorePassword") or "")
        ks = _load_jvm_truststore_keystore(jvm, ts_path, ts_pass)
        if ks is not None:
            out_path = _keystore_aliases_to_pem(jvm, ks)
            if out_path:
                _JVM_TRUSTSTORE_PEM_CACHE = out_path
                return out_path
        kt = _export_truststore_keytool(ts_path, ts_pass)
        if kt:
            _JVM_TRUSTSTORE_PEM_CACHE = kt
            return kt
        return ""
    except Exception as exc:
        _LAST_JVM_TRUST_EXPORT_ERROR = str(exc)
        return ""


def _jvm_truststore_ca_path(jvm: Any | None) -> str:
    if jvm is None:
        return ""
    return _export_jvm_truststore_to_pem(jvm)


def _default_ca_bundle_configured(configured: str | None) -> bool:
    explicit = (configured or "").strip()
    return not explicit or Path(explicit).name == _CA_PEM_BASENAME


_MERGED_CA_PEM_CACHE: str = ""
_CERT_BLOCK_RE = re.compile(
    r"-----BEGIN CERTIFICATE-----.*?-----END CERTIFICATE-----",
    re.DOTALL,
)


def _append_pem_candidates(candidates: list[str], path: str) -> None:
    if path and _usable_pem(path) and path not in candidates:
        candidates.append(path)


def _merge_ca_pem_bundle(paths: list[str]) -> str:
    global _MERGED_CA_PEM_CACHE
    if len(paths) == 1:
        return paths[0]
    key = "|".join(paths)
    if _MERGED_CA_PEM_CACHE and _usable_pem(_MERGED_CA_PEM_CACHE):
        return _MERGED_CA_PEM_CACHE
    seen: set[str] = set()
    chunks: list[str] = []
    for path in paths:
        try:
            text = Path(path).read_text(encoding="utf-8", errors="ignore")
        except OSError:
            continue
        for block in _CERT_BLOCK_RE.findall(text):
            norm = block.strip()
            if norm and norm not in seen:
                seen.add(norm)
                chunks.append(norm + "\n")
    if not chunks:
        return paths[0] if paths else ""
    fd, out_path = tempfile.mkstemp(prefix="nifi-merged-ca-", suffix=".pem")
    os.close(fd)
    with open(out_path, "w", encoding="utf-8") as out:
        out.writelines(chunks)
    _MERGED_CA_PEM_CACHE = out_path
    return out_path


def _collect_ca_pem_candidates(configured: str | None, *, jvm: Any | None = None) -> list[str]:
    explicit = (configured or "").strip()
    candidates: list[str] = []
    if explicit and _usable_pem(explicit):
        return [explicit]
    for env_key in ("CA_CERTIFICATE_PATH", "TRITON_CA_CERTIFICATE_PATH"):
        env_val = (os.environ.get(env_key) or "").strip()
        if env_val:
            _append_pem_candidates(candidates, env_val)
    pem_name = Path(explicit).name if explicit else _CA_PEM_BASENAME
    if _default_ca_bundle_configured(configured):
        _append_pem_candidates(candidates, _jvm_truststore_ca_path(jvm))
        _append_pem_candidates(candidates, _discover_ca_certificate_path())
        _append_pem_candidates(candidates, str(_EXT_DIR / pem_name))
        if pem_name != _CA_PEM_BASENAME:
            _append_pem_candidates(candidates, str(_EXT_DIR / _CA_PEM_BASENAME))
        return candidates
    beside = _EXT_DIR / pem_name
    if beside:
        _append_pem_candidates(candidates, str(beside))
    _append_pem_candidates(candidates, _jvm_truststore_ca_path(jvm))
    _append_pem_candidates(candidates, _discover_ca_certificate_path())
    return candidates


def _resolve_certificate_path(configured: str | None, *, jvm: Any | None = None) -> str:
    candidates = _collect_ca_pem_candidates(configured, jvm=jvm)
    if not candidates:
        return ""
    if len(candidates) == 1:
        return candidates[0]
    return _merge_ca_pem_bundle(candidates)


def _https_opensearch_url(opensearch_url: str) -> bool:
    return (opensearch_url or "").strip().lower().startswith("https://")


def _opensearch_tls_params(
    opensearch_url: str,
    configured_cert: str | None,
    *,
    jvm: Any | None = None,
) -> dict:
    """urllib3/opensearch-py TLS kwargs for Knox HTTPS (trust CM AutoTLS, not only certifi)."""
    ca = _resolve_certificate_path(configured_cert, jvm=jvm)
    if not ca and _https_opensearch_url(opensearch_url):
        ts_hint = ""
        if jvm is not None:
            try:
                ts_hint = str(jvm.java.lang.System.getProperty("javax.net.ssl.trustStore") or "").strip()
            except Exception:
                ts_hint = ""
        detail = (_LAST_JVM_TRUST_EXPORT_ERROR or "").strip()
        if detail and len(detail) > 240:
            detail = detail[:240] + "…"
        extra = f" JVM trustStore={ts_hint!r} export failed."
        if detail:
            extra += f" ({detail})"
        elif not ts_hint:
            extra = " NiFi JVM trustStore was not available."
        raise RuntimeError(
            "HTTPS OpenSearch/Knox requires a CA bundle. Deploy "
            f"{_CA_PEM_BASENAME} beside PutOpenSearchVectorAzure.py on the NiFi node, set "
            "Certificate Path to /opt/cloudera/AutoTLS/cm-auto-global_cacerts.pem, or set "
            f"CA_CERTIFICATE_PATH.{extra} Without a CA Python uses public roots and Knox TLS fails "
            "(CERTIFICATE_VERIFY_FAILED / self-signed certificate in chain)."
        )
    if not ca:
        return {}
    params: dict = {
        "ca_certs": ca,
        "verify_certs": True,
        "ssl_show_warn": False,
        "use_ssl": True,
    }
    return params


def _normalize_azure_openai_config(
    endpoint: str,
    deployment: str,
    api_version: str,
) -> tuple[str, str, str]:
    """Same rules as triton_embed_opensearch (paste-safe endpoint/deployment)."""
    ep = (endpoint or "").strip()
    dep = (deployment or "").strip()
    ver = (api_version or "2024-02-01").strip()
    if ep and "/openai/deployments/" in ep:
        root = re.match(r"(https?://[^/?#]+)", ep, re.IGNORECASE)
        if root:
            ep = root.group(1)
        mdep = re.search(r"/openai/deployments/([^/?#]+)", endpoint, re.IGNORECASE)
        if mdep and (not dep or "CHANGEME" in dep.upper()):
            dep = mdep.group(1)
        mver = re.search(r"[?&]api-version=([^&]+)", endpoint, re.IGNORECASE)
        if mver:
            ver = mver.group(1)
    ep = ep.rstrip("/")
    if ep.lower().endswith("/openai"):
        ep = ep[: -len("/openai")]
    return ep, dep, ver


class PutOpenSearchVectorAzure(FlowFileTransform):
    class Java:
        implements = ["org.apache.nifi.python.processor.FlowFileTransform"]

    def __init__(self, jvm=None, **kwargs):
        if jvm is not None:
            JvmHolder.jvm = jvm
        kwargs.pop("jvm", None)
        super().__init__(**kwargs)

    class ProcessorDetails:
        version = "1.1.8"
        description = (
            "Like NiFi PutOpenSearchVector (LangChain OpenSearchVectorSearch) but embeddings "
            "from Azure OpenAI (deployment). OpenSearch: Username/Password + optional CA — "
            "not Kerberos."
        )
        dependencies = [
            "langchain==0.1.11",
            "langchain-community==0.0.38",
            "opensearch-py==2.5.0",
            "openai>=1.9.0",
            "tiktoken",
        ]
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

    # OpenSearch props must live on the class (not module-level) so CDF/NiFi manifest + versioned flow expose them.
    HTTP_HOST = PropertyDescriptor(
        name="HTTP Host",
        description="URL where OpenSearch is hosted; use #{nato.rag.opensearch.host} in TRITON flows.",
        default_value="http://localhost:9200",
        required=True,
        validators=[StandardValidators.URL_VALIDATOR],
    )
    USERNAME = PropertyDescriptor(
        name="Username",
        description="Basic auth to OpenSearch (Knox); #{nato.rag.opensearch.username}.",
        required=False,
        validators=[StandardValidators.NON_EMPTY_VALIDATOR],
    )
    PASSWORD = PropertyDescriptor(
        name="Password",
        description="Basic auth password; #{nato.rag.opensearch.password}.",
        required=False,
        sensitive=True,
        validators=[StandardValidators.NON_EMPTY_VALIDATOR],
    )
    CERTIFICATE_PATH = PropertyDescriptor(
        name="Certificate Path",
        description=(
            "CA PEM for Knox/OpenSearch HTTPS. Relative name resolves beside this .py; if missing, "
            "auto-discovers CM AutoTLS on the node or exports the NiFi JVM trustStore for Python TLS."
        ),
        default_value="cm-auto-global_cacerts.pem",
        required=False,
        validators=[StandardValidators.NON_EMPTY_VALIDATOR],
    )
    INDEX_NAME = PropertyDescriptor(
        name="Index Name",
        description="OpenSearch index; #{nato.rag.opensearch.index}.",
        required=True,
        validators=[StandardValidators.NON_EMPTY_VALIDATOR],
        expression_language_scope=ExpressionLanguageScope.FLOWFILE_ATTRIBUTES,
    )
    VECTOR_FIELD = PropertyDescriptor(
        name="Vector Field Name",
        description="knn_vector field; #{nato.rag.opensearch.vector.field}.",
        default_value="vector_field",
        required=True,
        validators=[StandardValidators.NON_EMPTY_VALIDATOR],
        expression_language_scope=ExpressionLanguageScope.FLOWFILE_ATTRIBUTES,
    )
    TEXT_FIELD = PropertyDescriptor(
        name="Text Field Name",
        description="Text field; #{nato.rag.opensearch.text.field}.",
        default_value="text",
        required=True,
        validators=[StandardValidators.NON_EMPTY_VALIDATOR],
        expression_language_scope=ExpressionLanguageScope.FLOWFILE_ATTRIBUTES,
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
        from langchain_community.embeddings import AzureOpenAIEmbeddings

        key = (context.getProperty(PutOpenSearchVectorAzure.AZURE_OPENAI_API_KEY).getValue() or "").strip()
        endpoint = (context.getProperty(PutOpenSearchVectorAzure.AZURE_ENDPOINT).getValue() or "").strip()
        deployment = (context.getProperty(PutOpenSearchVectorAzure.AZURE_DEPLOYMENT).getValue() or "").strip()
        version = (
            context.getProperty(PutOpenSearchVectorAzure.AZURE_API_VERSION).getValue() or "2024-02-01"
        ).strip()
        if not key or not endpoint or not deployment:
            raise RuntimeError("Azure OpenAI API Key, Endpoint, and Deployment Name are required")
        base, dep, ver = _normalize_azure_openai_config(endpoint, deployment, version)
        if not base or not dep or "CHANGEME" in dep.upper():
            raise RuntimeError(
                "Azure Endpoint and Deployment Name must be set (Portal deployment id, "
                "e.g. cemea-hol-text-embedding-3-large — not model name text-embedding-3-large)"
            )
        return AzureOpenAIEmbeddings(
            azure_endpoint=f"{base}/",
            azure_deployment=dep,
            api_key=key,
            api_version=ver,
        )

    @staticmethod
    def create_authentication_params(context, *, opensearch_url: str = "") -> dict:
        username = context.getProperty(PutOpenSearchVectorAzure.USERNAME).getValue()
        password = context.getProperty(PutOpenSearchVectorAzure.PASSWORD).getValue()
        certificate_path = context.getProperty(PutOpenSearchVectorAzure.CERTIFICATE_PATH).getValue()
        params: dict = {}
        if username is not None and password is not None:
            params["http_auth"] = (username, password)
        params.update(_opensearch_tls_params(opensearch_url, certificate_path, jvm=JvmHolder.jvm))
        return params

    @staticmethod
    def parse_documents(json_lines: str, id_field_name: str | None, file_name: str) -> dict:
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
            doc_id = metadata.get(id_field_name) if id_field_name else None
            if doc_id is None:
                doc_id = f"{file_name}-{i}"
            ids.append(doc_id)
        return {"texts": texts, "metadatas": metadatas, "ids": ids}

    def onScheduled(self, context):
        self.embeddings = self._azure_embeddings(context)

    def transform(self, context, flowfile):
        file_name = flowfile.getAttribute("filename")
        http_host = context.getProperty(self.HTTP_HOST).evaluateAttributeExpressions(flowfile).getValue()
        index_name = context.getProperty(self.INDEX_NAME).evaluateAttributeExpressions(flowfile).getValue()
        id_field_name = context.getProperty(self.DOC_ID_FIELD_NAME).evaluateAttributeExpressions(flowfile).getValue()
        vector_field = context.getProperty(self.VECTOR_FIELD).evaluateAttributeExpressions(flowfile).getValue()
        text_field = context.getProperty(self.TEXT_FIELD).evaluateAttributeExpressions(flowfile).getValue()
        new_index_strategy = context.getProperty(self.NEW_INDEX_STRATEGY).evaluateAttributeExpressions().getValue()

        params = {"vector_field": vector_field, "text_field": text_field}
        params.update(self.create_authentication_params(context, opensearch_url=http_host))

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
        parsed_documents = self.parse_documents(json_lines, id_field_name, file_name)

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