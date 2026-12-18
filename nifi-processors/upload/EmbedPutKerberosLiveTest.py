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
        version = "1.1.2"
        description = (
            "Live matrix: JVM classloader probes, Kerberos login (EmbedPut path), "
            "3072-d _bulk to OpenSearch :9200. Run once before EmbedPut ingest "
            "(matrix runs per FlowFile in transform for PG parameter resolution)."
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
        description=(
            "CDF Python: drop-down / Add Service often shows **No data to display** — normal. "
            "Do not create CS here. Use PG **Configure → Controller Services** (wrench on process group). "
            "Leave empty when exactly one ENABLED KerberosPasswordUserService exists (runtime auto-wire). "
            "Otherwise set Principal/Password to #{CDP Workload User} / Password (1.1.0+)."
        ),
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
        self._matrix_json = "{}"
        self._matrix_ok = False

    def _run_kerberos_matrix(self, context, flowfile) -> None:
        from triton_kerberos_live_matrix import (
            format_matrix_report,
            run_embedput_kerberos_live_matrix,
        )
        from triton_nifi_kerberos import (
            resolve_kerberos_controller_service,
            resolved_property_value_for_flowfile,
        )
        from triton_tls_ca import resolve_ca_certificate_path

        principal = resolved_property_value_for_flowfile(
            context.getProperty(self.KERBEROS_PRINCIPAL),
            flowfile,
        ).strip()
        password = resolved_property_value_for_flowfile(
            context.getProperty(self.KERBEROS_PASSWORD),
            flowfile,
        )
        host = (
            resolved_property_value_for_flowfile(
                context.getProperty(self.HTTP_HOST),
                flowfile,
            )
            or ""
        )
        index = (
            resolved_property_value_for_flowfile(
                context.getProperty(self.INDEX_NAME),
                flowfile,
            )
            or "triton-rag-3072"
        )
        ca = resolve_ca_certificate_path(
            resolved_property_value_for_flowfile(
                context.getProperty(self.CERTIFICATE_PATH),
                flowfile,
            ),
            jvm=JvmHolder.jvm,
        )
        insecure = (
            resolved_property_value_for_flowfile(
                context.getProperty(self.INSECURE_TLS),
                flowfile,
            )
            or "false"
        ).lower() == "true"
        dim_raw = resolved_property_value_for_flowfile(
            context.getProperty(self.VECTOR_DIM),
            flowfile,
        )
        dim = int(dim_raw or "3072")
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
                    "blockers": ["matrix_exception"],
                },
                indent=2,
            )

    def _matrix_summary_attributes(self, body: str) -> dict[str, str]:
        attrs: dict[str, str] = {
            "rag.kerberos.matrix.ok": str(self._matrix_ok).lower(),
            "rag.kerberos.matrix.chars": str(len(body)),
            "mime.type": "application/json",
        }
        try:
            report = json.loads(body)
        except json.JSONDecodeError:
            return attrs
        err = report.get("error")
        if err:
            attrs["rag.kerberos.matrix.error"] = str(err)[:1024]
        blockers = report.get("blockers")
        if isinstance(blockers, list) and blockers:
            attrs["rag.kerberos.matrix.blockers"] = "; ".join(str(b) for b in blockers)[
                :1024
            ]
        steps = report.get("steps") or {}
        login = steps.get("login") or {}
        if login.get("ok") is True:
            attrs["rag.kerberos.matrix.login"] = "true"
        elif login:
            attrs["rag.kerberos.matrix.login"] = "false"
        host_kinit = steps.get("host_kinit") or {}
        if host_kinit:
            attrs["rag.kerberos.matrix.host_kinit"] = str(
                host_kinit.get("ok", False)
            ).lower()
        cs = steps.get("controller_services") or {}
        if cs.get("enabled_kerberos_password_services") is not None:
            attrs["rag.kerberos.matrix.cs.enabled"] = str(
                cs.get("enabled_kerberos_password_services")
            )
        if cs.get("sole_enabled_id"):
            attrs["rag.kerberos.matrix.cs.auto_id"] = str(cs.get("sole_enabled_id"))[:64]
        bulk = steps.get("bulk_3072") or {}
        if bulk:
            if bulk.get("http_status") is not None:
                attrs["rag.kerberos.matrix.bulk.http"] = str(bulk.get("http_status"))
            if bulk.get("ok") is not None:
                attrs["rag.kerberos.matrix.bulk.ok"] = str(bulk.get("ok")).lower()
        cred = report.get("credential") or {}
        for src, dest in (
            ("rag.kerberos.principal.len", "rag.kerberos.matrix.principal.len"),
            ("rag.kerberos.principal.has_at", "rag.kerberos.matrix.principal.has_at"),
            ("rag.kerberos.principal.has_slash", "rag.kerberos.matrix.principal.has_slash"),
            ("rag.kerberos.principal.realm", "rag.kerberos.matrix.principal.realm"),
        ):
            if cred.get(src) is not None and str(cred.get(src)).strip():
                attrs[dest] = str(cred.get(src))[:256]
        pw_len = cred.get("rag.kerberos.password.len") or cred.get("password_len")
        if pw_len is not None:
            attrs["rag.kerberos.matrix.password.len"] = str(pw_len)
        pw_empty = cred.get("rag.kerberos.password.empty")
        if pw_empty is not None:
            attrs["rag.kerberos.matrix.password.empty"] = str(pw_empty)
        if cred.get("rag.kerberos.principal.hint"):
            attrs["rag.kerberos.matrix.principal.hint"] = str(
                cred["rag.kerberos.principal.hint"]
            )[:256]
        if cred.get("rag.kerberos.password.hint"):
            attrs["rag.kerberos.matrix.password.hint"] = str(
                cred["rag.kerberos.password.hint"]
            )[:256]
        login_paths = (report.get("steps") or {}).get("login_paths") or {}
        path_cred = login_paths.get("credential") or {}
        if path_cred.get("password_empty") is True:
            attrs["rag.kerberos.matrix.password.empty"] = "true"
        return attrs

    def transform(self, context, flowfile):
        try:
            flowfile.getContentsAsBytes()
        except Exception:
            pass
        self._run_kerberos_matrix(context, flowfile)
        rel = "success" if self._matrix_ok else "failure"
        body = self._matrix_json or '{"ok":false,"error":"empty matrix output"}'
        body_bytes = body.encode("utf-8")
        attrs = self._matrix_summary_attributes(body)
        attrs["rag.kerberos.matrix.bytes"] = str(len(body_bytes))
        return FlowFileTransformResult(
            relationship=rel,
            attributes=attrs,
            contents=body_bytes,
        )