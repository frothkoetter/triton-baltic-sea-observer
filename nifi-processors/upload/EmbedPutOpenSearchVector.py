"""
NiFi Python: Azure OpenAI or OpenAI embeddings + OpenSearch _bulk index.

Drop-in after ChunkDocument / NatoRagChunkExtract (opensearch_jsonl NDJSON).
Replaces stock PutOpenSearchVector when using Azure API keys.
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

_EXTENSIONS_DIR = Path(__file__).resolve().parent
if _EXTENSIONS_DIR.as_posix() not in sys.path:
    sys.path.insert(0, _EXTENSIONS_DIR.as_posix())

from nifiapi.flowfiletransform import FlowFileTransform, FlowFileTransformResult
from nifiapi.properties import PropertyDescriptor, StandardValidators

try:
    from nifiapi.__jvm__ import JvmHolder
except ImportError:

    class JvmHolder:  # type: ignore[no-redef]
        jvm = None


from triton_embed_opensearch import ingest_flowfile_cloud
from triton_nifi_kerberos import (
    as_controller_service,
    kerberos_credential_diagnostics,
    kerberos_password_user_class_visible,
    legacy_kerberos_override_set,
    login_kerberos_principal_password,
    login_kerberos_user,
    resolve_kerberos_controller_service,
    resolved_property_value,
)
from triton_tls_ca import https_tls_viable, resolve_ca_certificate_path


class EmbedPutOpenSearchVector(FlowFileTransform):
    class Java:
        implements = ["org.apache.nifi.python.processor.FlowFileTransform"]

    class ProcessorDetails:
        version = "1.3.32"
        description = (
            "Azure OpenAI or public OpenAI embeddings + OpenSearch _bulk index. "
            "Kerberos User Service + CA path for CSS master:9200 (like FetchCDPObjectStore). "
            "Replaces stock PutOpenSearchVector for Azure API keys."
        )
        # Optional on NiFi: stdlib HTTP fallback when pip install of openai fails on the node.
        dependencies = ["openai>=1.40.0"]
        tags = ["triton", "rag", "opensearch", "azure", "embeddings"]

    EMBEDDING_API_TYPE = PropertyDescriptor(
        name="Embedding API Type",
        description="openai = api.openai.com; azure = Azure OpenAI deployment.",
        allowable_values=["openai", "azure"],
        default_value="azure",
        required=True,
    )
    AZURE_OPENAI_API_KEY = PropertyDescriptor(
        name="Azure OpenAI API Key",
        description="Azure key (#{nato.rag.azure.openai.api.key}). Used when API Type = azure.",
        required=False,
        sensitive=True,
    )
    OPENAI_API_KEY = PropertyDescriptor(
        name="OpenAI API Key",
        description="Public api.openai.com key (#{nato.rag.openai.api.key}). Used when API Type = openai.",
        required=False,
        sensitive=True,
    )
    OPENAI_MODEL = PropertyDescriptor(
        name="OpenAI Model",
        description="Public OpenAI embedding model (openai type only).",
        default_value="text-embedding-3-large",
        validators=[StandardValidators.NON_EMPTY_VALIDATOR],
        required=True,
    )
    AZURE_ENDPOINT = PropertyDescriptor(
        name="Azure OpenAI Endpoint",
        description="Resource base URL only, e.g. https://cemea-demo.openai.azure.com/ (not the /embeddings path).",
        validators=[StandardValidators.NON_EMPTY_VALIDATOR],
        required=False,
    )
    AZURE_DEPLOYMENT = PropertyDescriptor(
        name="Azure Deployment Name",
        description="Embedding deployment name (azure type).",
        validators=[StandardValidators.NON_EMPTY_VALIDATOR],
        required=False,
    )
    AZURE_API_VERSION = PropertyDescriptor(
        name="Azure API Version",
        description="Azure OpenAI API version.",
        default_value="2024-02-01",
        validators=[StandardValidators.NON_EMPTY_VALIDATOR],
        required=False,
    )
    VECTOR_DIMENSION = PropertyDescriptor(
        name="Vector Dimension",
        description="Validate embedding size (3072 for text-embedding-3-large). 0 = skip.",
        default_value="3072",
        validators=[StandardValidators.NON_NEGATIVE_INTEGER_VALIDATOR],
        required=True,
    )
    HTTP_HOST = PropertyDescriptor(
        name="HTTP Host",
        description="OpenSearch URL: CSS master :9200 (Kerberos) or Knox cdp-proxy-api base.",
        validators=[StandardValidators.NON_EMPTY_VALIDATOR],
        required=True,
    )
    INDEX_NAME = PropertyDescriptor(
        name="Index Name",
        description="Target index (must exist with matching knn_vector dimension).",
        default_value="triton_ttyd_nato_rag",
        validators=[StandardValidators.NON_EMPTY_VALIDATOR],
        required=True,
    )
    TEXT_FIELD = PropertyDescriptor(
        name="Text Field Name",
        description="OpenSearch document field for chunk text.",
        default_value="text",
        validators=[StandardValidators.NON_EMPTY_VALIDATOR],
        required=True,
    )
    VECTOR_FIELD = PropertyDescriptor(
        name="Vector Field Name",
        description="OpenSearch knn_vector field (e.g. vector_embedding).",
        default_value="vector_embedding",
        validators=[StandardValidators.NON_EMPTY_VALIDATOR],
        required=True,
    )
    KERBEROS_USER_SERVICE = PropertyDescriptor(
        name="Kerberos User Service",
        description=(
            "**Required on CDF for :9200:** same ENABLED KerberosPasswordUserService as FetchCDPObjectStore "
            "(asControllerService). Do not use Kerberos Service Override UUID on CDF Python."
        ),
        required=False,
        # CDF Python 2.11: KerberosUserService API in manifest wires drop-down but marks
        # nifi-kerberos-user-service-nar instances "Incompatible Service Configured" (1.3.5–1.3.6).
        # Broad ControllerService + runtime createKerberosUser() check (1.2.4 pattern).
        controller_service_definition="org.apache.nifi.controller.ControllerService",
    )
    KERBEROS_USER_SERVICE_HINT = PropertyDescriptor(
        name="Kerberos User Service Hint",
        description=(
            "CDF Python has no ControllerServiceLookup — UUID/Name here fails at runtime. "
            "Use **Kerberos User Service** above (same pick as FetchCDP). Leave empty on CDF."
        ),
        required=False,
        display_name="Kerberos Service Override",
    )
    KERBEROS_PRINCIPAL = PropertyDescriptor(
        name="Kerberos Principal",
        description=(
            "CDF Flow Designer when Kerberos User Service dropdown is empty: use "
            "#{CDP Workload User} (same principal as KerberosPasswordUserService on FetchCDP)."
        ),
        required=False,
    )
    KERBEROS_PASSWORD = PropertyDescriptor(
        name="Kerberos Password",
        description=(
            "CDF: #{CDP Workload User Password}. OpenSearch Knox uses Username/Password, not this."
        ),
        required=False,
        sensitive=True,
    )
    USERNAME = PropertyDescriptor(
        name="Username",
        description="Basic auth only (e.g. Knox cdp-proxy-api). Not used with Kerberos User Service.",
        required=False,
    )
    PASSWORD = PropertyDescriptor(
        name="Password",
        description="Basic auth password. Not used with Kerberos User Service.",
        required=False,
        sensitive=True,
    )
    CERTIFICATE_PATH = PropertyDescriptor(
        name="Certificate Path",
        description=(
            "Default cm-auto-global_cacerts.pem ships in upload/ beside processors. "
            "Leave default on Knox/sandbox; replace file with CM AutoTLS export for CSS master:9200. "
            "Empty still triggers pod discovery + JVM trustStore (1.3.1+)."
        ),
        default_value="cm-auto-global_cacerts.pem",
        required=False,
    )
    INSECURE_TLS = PropertyDescriptor(
        name="Insecure TLS",
        description="Skip TLS verify (dev only).",
        allowable_values=["true", "false"],
        default_value="false",
        required=True,
    )
    RANGER_ROLE = PropertyDescriptor(
        name="Ranger Role",
        description="Optional comma-separated ranger_role values for DLS.",
        required=False,
    )
    MAX_CHUNKS = PropertyDescriptor(
        name="Max Chunks Per FlowFile",
        description="0 = no limit; use 1 for per-chunk flowfiles from ChunkDocument.",
        default_value="0",
        validators=[StandardValidators.NON_NEGATIVE_INTEGER_VALIDATOR],
        required=True,
    )

    property_descriptors = [
        EMBEDDING_API_TYPE,
        AZURE_OPENAI_API_KEY,
        OPENAI_API_KEY,
        OPENAI_MODEL,
        AZURE_ENDPOINT,
        AZURE_DEPLOYMENT,
        AZURE_API_VERSION,
        VECTOR_DIMENSION,
        HTTP_HOST,
        INDEX_NAME,
        TEXT_FIELD,
        VECTOR_FIELD,
        KERBEROS_USER_SERVICE_HINT,
        KERBEROS_PRINCIPAL,
        KERBEROS_PASSWORD,
        USERNAME,
        PASSWORD,
        CERTIFICATE_PATH,
        INSECURE_TLS,
        RANGER_ROLE,
        MAX_CHUNKS,
    ]

    def __init__(self, jvm=None, **kwargs):
        if jvm is not None:
            JvmHolder.jvm = jvm
        kwargs.pop("jvm", None)
        super().__init__(**kwargs)
        self._kerberos_user = None
        self._kerberos_error: str | None = None
        self._kerberos_transform_retry = False

    def getPropertyDescriptors(self):
        # KERBEROS_USER_SERVICE omitted from property_descriptors (CDF broken CS picker).
        return self.property_descriptors + [self.KERBEROS_USER_SERVICE]

    @staticmethod
    def _expects_kerberos(host: str, user: str, password: str) -> bool:
        if (user or "").strip() or (password or "").strip():
            return False
        return ":9200" in (host or "")

    def _kerberos_explicit(self, context) -> bool:
        krb_prop = context.getProperty(self.KERBEROS_USER_SERVICE)
        if krb_prop is not None and krb_prop.isSet():
            return True
        prop = context.getProperty(self.KERBEROS_USER_SERVICE_HINT)
        if prop is not None and bool((prop.getValue() or "").strip()):
            return True
        return legacy_kerberos_override_set(context)

    @staticmethod
    def _azure_key_diagnostics(api_type: str, azure_key: str) -> dict[str, str]:
        """Safe 401 hints (length only, no secret)."""
        if (api_type or "").strip().lower() != "azure":
            return {}
        k = azure_key or ""
        out: dict[str, str] = {"rag.azure.key.len": str(len(k))}
        upper = k.upper()
        if "CHANGEME" in upper:
            out["rag.azure.key.hint"] = "placeholder_in_key"
        elif len(k) < 20:
            out["rag.azure.key.hint"] = "key_too_short_for_azure"
        elif k and sum(1 for c in k if c == "*") >= max(4, len(k) // 2):
            out["rag.azure.key.hint"] = "masked_asterisks_not_a_real_key"
        return out

    def _init_kerberos_session(self, context) -> None:
        from triton_nifi_kerberos import controller_service_lookup

        self._kerberos_cs_lookup = False
        self._kerberos_cs_wired = False
        krb_cs_prop = context.getProperty(self.KERBEROS_USER_SERVICE)
        if krb_cs_prop is not None and krb_cs_prop.isSet():
            self._kerberos_cs_wired = as_controller_service(krb_cs_prop) is not None
        self._kerberos_cs_lookup = controller_service_lookup(
            context, JvmHolder.jvm
        ) is not None
        service = resolve_kerberos_controller_service(
            context,
            krb_descriptor=self.KERBEROS_USER_SERVICE,
            krb_hint_descriptor=self.KERBEROS_USER_SERVICE_HINT,
            jvm=JvmHolder.jvm,
            allow_singleton=True,
        )
        if service is not None:
            self._kerberos_user = login_kerberos_user(service)
            self._kerberos_login_path = "controller_service"
            self._kerberos_error = None
            return
        krb_principal = resolved_property_value(
            context.getProperty(self.KERBEROS_PRINCIPAL)
        ).strip()
        krb_password = resolved_property_value(
            context.getProperty(self.KERBEROS_PASSWORD)
        )
        if krb_principal and krb_password:
            self._kerberos_user = login_kerberos_principal_password(
                JvmHolder.jvm, krb_principal, krb_password
            )
            self._kerberos_login_path = "principal_password"
            self._kerberos_error = None
            return
        self._kerberos_user = None
        self._kerberos_error = (
            "CDF: wire Kerberos User Service to the same ENABLED KerberosPasswordUserService "
            "as FetchCDP (rag.kerberos.cs.wired=true), or set Kerberos Principal / Password "
            "to the exact #{CDP Workload User} / #{CDP Workload User Password} on that CS. "
            "Kerberos Service Override UUID does not work without ControllerServiceLookup."
        )

    def onScheduled(self, context):
        self._kerberos_user = None
        self._kerberos_error = None
        self._kerberos_login_path = ""
        self._kerberos_transform_retry = False
        user = (context.getProperty(self.USERNAME).getValue() or "").strip()
        password = (context.getProperty(self.PASSWORD).getValue() or "").strip()
        host = context.getProperty(self.HTTP_HOST).getValue() or ""
        if not self._expects_kerberos(host, user, password):
            return
        try:
            self._init_kerberos_session(context)
        except Exception as exc:
            self._kerberos_error = str(exc)[:2000]
            self._kerberos_user = None

    def onStopped(self, context):
        if self._kerberos_user is not None:
            try:
                self._kerberos_user.logout()
            except Exception:
                pass
        self._kerberos_user = None
        self._kerberos_error = None

    def transform(self, context, flowfile):
        api_type = context.getProperty(self.EMBEDDING_API_TYPE).getValue()
        from triton_embed_opensearch import sanitize_azure_secret

        azure_key = sanitize_azure_secret(
            context.getProperty(self.AZURE_OPENAI_API_KEY).getValue() or ""
        )
        openai_key = sanitize_azure_secret(
            context.getProperty(self.OPENAI_API_KEY).getValue() or ""
        )
        model = context.getProperty(self.OPENAI_MODEL).getValue()
        azure_ep = sanitize_azure_secret(
            context.getProperty(self.AZURE_ENDPOINT).getValue() or ""
        )
        azure_dep = sanitize_azure_secret(
            context.getProperty(self.AZURE_DEPLOYMENT).getValue() or ""
        )
        azure_ver = context.getProperty(self.AZURE_API_VERSION).getValue() or "2024-02-01"
        dim = int(context.getProperty(self.VECTOR_DIMENSION).getValue() or "0")
        host = context.getProperty(self.HTTP_HOST).getValue()
        index = context.getProperty(self.INDEX_NAME).getValue()
        text_f = context.getProperty(self.TEXT_FIELD).getValue()
        vec_f = context.getProperty(self.VECTOR_FIELD).getValue()
        user = context.getProperty(self.USERNAME).getValue() or ""
        password = context.getProperty(self.PASSWORD).getValue() or ""
        ca_path = resolve_ca_certificate_path(
            context.getProperty(self.CERTIFICATE_PATH).getValue(),
            jvm=JvmHolder.jvm,
        )
        insecure = (
            context.getProperty(self.INSECURE_TLS).getValue() or "false"
        ).lower() == "true"
        ranger_raw = (context.getProperty(self.RANGER_ROLE).getValue() or "").strip()
        ranger = (
            [r.strip() for r in ranger_raw.split(",") if r.strip()] if ranger_raw else None
        )
        max_chunks = int(context.getProperty(self.MAX_CHUNKS).getValue() or "0")

        if api_type == "azure" and not azure_ep:
            return FlowFileTransformResult(
                relationship="failure",
                attributes={"rag.error": "Azure OpenAI Endpoint required for azure type"},
            )
        if api_type == "azure" and not azure_key:
            return FlowFileTransformResult(
                relationship="failure",
                attributes={"rag.error": "Azure OpenAI API Key required for azure type"},
            )
        if api_type == "openai" and not openai_key:
            return FlowFileTransformResult(
                relationship="failure",
                attributes={"rag.error": "OpenAI API Key required for openai type"},
            )
        if self._expects_kerberos(host, user, password):
            if self._kerberos_error and not self._kerberos_transform_retry:
                self._kerberos_transform_retry = True
                try:
                    self._init_kerberos_session(context)
                except Exception as exc:
                    self._kerberos_error = str(exc)[:2000]
                    self._kerberos_user = None
            if self._kerberos_error:
                krb_principal = resolved_property_value(
                    context.getProperty(self.KERBEROS_PRINCIPAL)
                )
                krb_password = resolved_property_value(
                    context.getProperty(self.KERBEROS_PASSWORD)
                )
                fail = {"rag.error": self._kerberos_error}
                fail.update(
                    kerberos_credential_diagnostics(krb_principal, krb_password)
                )
                if self._kerberos_login_path:
                    fail["rag.kerberos.login.path"] = self._kerberos_login_path
                fail["rag.kerberos.cs.lookup"] = str(
                    getattr(self, "_kerberos_cs_lookup", False)
                ).lower()
                fail["rag.kerberos.cs.wired"] = str(
                    getattr(self, "_kerberos_cs_wired", False)
                ).lower()
                fail["rag.kerberos.kpu.class.visible"] = str(
                    kerberos_password_user_class_visible(JvmHolder.jvm)
                ).lower()
                if not getattr(self, "_kerberos_cs_wired", False):
                    fail["rag.kerberos.fix"] = (
                        "wire_kerberos_user_service_same_as_fetchcdp"
                    )
                elif "Pre-authentication failed" in self._kerberos_error:
                    fail["rag.kerberos.fix"] = (
                        "principal_password_mismatch_vs_enabled_cs_or_pod_kinit"
                    )
                return FlowFileTransformResult(
                    relationship="failure",
                    attributes=fail,
                )
            if not self._kerberos_user:
                krb_principal = resolved_property_value(
                    context.getProperty(self.KERBEROS_PRINCIPAL)
                )
                krb_password = resolved_property_value(
                    context.getProperty(self.KERBEROS_PASSWORD)
                )
                fail = {
                    "rag.error": (
                        "Kerberos required for CSS :9200 but no login — stop/start processor "
                        "after PG KerberosPasswordUserService is ENABLED (same as FetchCDP)"
                    ),
                }
                fail.update(
                    kerberos_credential_diagnostics(krb_principal, krb_password)
                )
                return FlowFileTransformResult(
                    relationship="failure",
                    attributes=fail,
                )
        if self._kerberos_explicit(context) and (user or password):
            return FlowFileTransformResult(
                relationship="failure",
                attributes={
                    "rag.error": "Use Kerberos User Service OR Username/Password, not both",
                },
            )
        host_l = (host or "").strip().lower()
        if host_l.startswith("https://") and not https_tls_viable(
            ca_certificate_path=ca_path,
            insecure_tls=insecure,
            jvm=JvmHolder.jvm,
        ):
            return FlowFileTransformResult(
                relationship="failure",
                attributes={
                    "rag.error": (
                        "No TLS trust for HTTPS OpenSearch on this NiFi node "
                        "(no cm-auto-global_cacerts.pem found; JVM trustStore fallback failed). "
                        "Set Certificate Path, or Insecure TLS=true for dev only."
                    ),
                },
            )

        try:
            result = ingest_flowfile_cloud(
                flowfile.getContentsAsBytes(),
                index=index,
                text_field=text_f,
                vector_field=vec_f,
                api_type=api_type,
                azure_api_key=azure_key,
                openai_api_key=openai_key,
                model=model,
                azure_endpoint=azure_ep,
                azure_deployment=azure_dep,
                azure_api_version=azure_ver,
                expected_dim=dim,
                host=host,
                username=user,
                password=password,
                ca_certificate_path=ca_path,
                insecure_tls=insecure,
                ranger_role=ranger,
                max_chunks_per_flowfile=max_chunks,
                jvm=JvmHolder.jvm,
                kerberos_user=self._kerberos_user,
            )
        except Exception as exc:
            err = str(exc)[:2000]
            fail_attrs = dict(flowfile.getAttributes())
            fail_attrs["rag.error"] = err
            from triton_opensearch_kerberos import MODULE_VERSION

            fail_attrs["rag.jvm.helper"] = MODULE_VERSION
            fail_attrs["rag.embedput.version"] = self.ProcessorDetails.version
            if "embeddings HTTP 401" in err:
                fail_attrs.update(
                    self._azure_key_diagnostics(api_type, azure_key)
                )
            return FlowFileTransformResult(
                relationship="failure",
                attributes=fail_attrs,
            )

        if result.get("errors") or int(result.get("http_status", 500)) >= 400:
            err = json.dumps(result.get("opensearch", {}), ensure_ascii=False)[:2000]
            fail_attrs = {
                "rag.error": err,
                "rag.chunk.count": str(result.get("chunk_count", 0)),
                "rag.embedput.version": self.ProcessorDetails.version,
                "rag.jvm.helper": str(result.get("jvm_helper", "")),
                "rag.opensearch.bulk.url": str(result.get("bulk_url", ""))[:500],
                "rag.opensearch.bulk.bytes": str(result.get("bulk_bytes", 0)),
            }
            if "Service connectivity error" in err and "wait_for" in fail_attrs.get(
                "rag.opensearch.bulk.url", ""
            ):
                fail_attrs["rag.opensearch.hint"] = (
                    "bulk still uses refresh=wait_for — redeploy triton_opensearch_kerberos.py 1.3.17+"
                )
            return FlowFileTransformResult(
                relationship="failure",
                attributes=fail_attrs,
            )

        attrs = dict(flowfile.getAttributes())
        attrs["rag.chunk.count"] = str(result["chunk_count"])
        attrs["rag.opensearch.status"] = str(result["http_status"])
        return FlowFileTransformResult(
            relationship="success",
            attributes=attrs,
            contents=json.dumps(
                {"indexed": result["chunk_count"], "index": index},
                ensure_ascii=False,
            ).encode("utf-8"),
        )