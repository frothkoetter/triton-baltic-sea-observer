"""
NiFi Python: full Kerberos classloader + login + :9200 bulk matrix (same path as EmbedPut).

Deploy in the same PG as EmbedPut, wire Timer/GenerateFlowFile, set same Principal/Password/Host.
Output FlowFile JSON must show "ok": true before trusting EmbedPut on CDF.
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

class EmbedPutKerberosLiveTest(FlowFileTransform):
    class Java:
        implements = ["org.apache.nifi.python.processor.FlowFileTransform"]

    class ProcessorDetails:
        version = "1.0.7"
        description = (
            "Live matrix: JVM classloader probes, Kerberos login (EmbedPut path), "
            "3072-d _bulk to OpenSearch :9200. Run once before EmbedPut ingest."
        )
        tags = ["triton", "rag", "kerberos", "diagnostics"]

    HTTP_HOST = PropertyDescriptor(
        name="HTTP Host",
        description="https://triton-css-master0…:9200 (same as EmbedPut).",
        required=True,
        validators=[StandardValidators.URL_VALIDATOR],
    )
    INDEX_NAME = PropertyDescriptor(
        name="Index Name",
        description="e.g. triton-rag-3072",
        default_value="triton-rag-3072",
        validators=[StandardValidators.NON_EMPTY_VALIDATOR],
        required=True,
    )
    KERBEROS_PRINCIPAL = PropertyDescriptor(
        name="Kerberos Principal",
        description="#{CDP Workload User}",
        validators=[StandardValidators.ALWAYS_VALID],
        required=False,
    )
    KERBEROS_PASSWORD = PropertyDescriptor(
        name="Kerberos Password",
        description="#{CDP Workload User Password}",
        validators=[StandardValidators.ALWAYS_VALID],
        required=False,
        sensitive=True,
    )
    KERBEROS_USER_SERVICE = PropertyDescriptor(
        name="Kerberos User Service",
        description="Optional: same ENABLED KerberosPasswordUserService as FetchCDP.",
        required=False,
        controller_service_definition="org.apache.nifi.controller.ControllerService",
    )
    CERTIFICATE_PATH = PropertyDescriptor(
        name="Certificate Path",
        description="TLS CA path (empty = auto like EmbedPut).",
        validators=[StandardValidators.ALWAYS_VALID],
        required=False,
    )
    INSECURE_TLS = PropertyDescriptor(
        name="Insecure TLS",
        description="Skip TLS verify (dev only).",
        allowable_values=["true", "false"],
        default_value="false",
        required=True,
    )
    VECTOR_DIM = PropertyDescriptor(
        name="Vector Dimension",
        description="Probe bulk vector size (3072 for text-embedding-3-large).",
        default_value="3072",
        validators=[StandardValidators.POSITIVE_INTEGER_VALIDATOR],
        required=True,
    )

    property_descriptors = [
        HTTP_HOST,
        INDEX_NAME,
        KERBEROS_PRINCIPAL,
        KERBEROS_PASSWORD,
        KERBEROS_USER_SERVICE,
        CERTIFICATE_PATH,
        INSECURE_TLS,
        VECTOR_DIM,
    ]

    def __init__(self, jvm=None, **kwargs):
        if jvm is not None:
            JvmHolder.jvm = jvm
        kwargs.pop("jvm", None)
        super().__init__(**kwargs)
        self._matrix_json = "{}"
        self._matrix_ok = False

    def getPropertyDescriptors(self):
        return list(self.property_descriptors)

    def onScheduled(self, context):
        from triton_kerberos_live_matrix import (
            format_matrix_report,
            run_embedput_kerberos_live_matrix,
        )
        from triton_nifi_kerberos import resolve_kerberos_controller_service
        from triton_tls_ca import resolve_ca_certificate_path
        self._matrix_json = "{}"
        self._matrix_ok = False
        principal = (context.getProperty(self.KERBEROS_PRINCIPAL).getValue() or "").strip()
        pwd_prop = context.getProperty(self.KERBEROS_PASSWORD)
        password = (pwd_prop.getValue() if pwd_prop is not None else None) or ""
        host = context.getProperty(self.HTTP_HOST).getValue() or ""
        index = context.getProperty(self.INDEX_NAME).getValue() or "triton-rag-3072"
        ca = resolve_ca_certificate_path(
            context.getProperty(self.CERTIFICATE_PATH).getValue() or "",
            jvm=JvmHolder.jvm,
        )
        insecure = (
            (context.getProperty(self.INSECURE_TLS).getValue() or "false").lower() == "true"
        )
        dim = int((context.getProperty(self.VECTOR_DIM).getValue() or "3072") or "3072")
        service = resolve_kerberos_controller_service(
            context,
            krb_descriptor=self.KERBEROS_USER_SERVICE,
            krb_hint_descriptor=None,
            jvm=JvmHolder.jvm,
            allow_singleton=True,
        )
        use_principal_login = service is None and principal and password
        try:
            report = run_embedput_kerberos_live_matrix(
                jvm=JvmHolder.jvm,
                principal=principal if use_principal_login else "",
                password=password if use_principal_login else "",
                http_host=host,
                index=index,
                kerberos_service=service,
                nifi_context=context,
                ca_certificate_path=ca,
                insecure_tls=insecure,
                vector_dim=dim,
                run_host_kinit=bool(principal and password),
            )
            if report.get("steps", {}).get("login", {}).get("user") is not None:
                report["steps"]["login"] = {
                    k: v for k, v in report["steps"]["login"].items() if k != "user"
                }
            self._matrix_ok = bool(report.get("ok"))
            self._matrix_json = format_matrix_report(report)
        except Exception as exc:
            self._matrix_ok = False
            self._matrix_json = json.dumps(
                {
                    "ok": False,
                    "error": str(exc)[:2000],
                    "blockers": ["onScheduled_exception"],
                },
                indent=2,
            )

    def transform(self, context, flowfile):
        rel = "success" if self._matrix_ok else "failure"
        body = self._matrix_json or '{"ok":false,"error":"empty matrix output"}'
        return FlowFileTransformResult(
            relationship=rel,
            attributes={
                "rag.kerberos.matrix.ok": str(self._matrix_ok).lower(),
                "rag.kerberos.matrix.chars": str(len(body)),
                "mime.type": "application/json",
            },
            contents=body,
        )