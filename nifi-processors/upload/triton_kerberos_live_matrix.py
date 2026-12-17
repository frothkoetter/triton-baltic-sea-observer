"""Live Kerberos / classloader checks (NiFi JVM + host kinit). Used by EmbedPutKerberosLiveTest."""
from __future__ import annotations

import json
import os
import shutil
import subprocess
from typing import Any

from triton_embed_opensearch import document_from_record
from triton_nifi_kerberos import (
    KERBEROS_PASSWORD_USER_FQN,
    jvm_load_class,
    login_kerberos_principal_password,
    login_kerberos_user,
    sync_krb5_env_from_jvm,
)
from triton_opensearch_kerberos import (
    normalize_opensearch_host,
    opensearch_bulk_url,
    opensearch_ingest_documents,
)

CLASSLOADER_PROBE_FQNS = (
    KERBEROS_PASSWORD_USER_FQN,
    "org.apache.nifi.security.krb.ConfigurationUtil",
    "org.apache.nifi.kerberos.KerberosPasswordUserService",
    "org.apache.nifi.kerberos.KerberosUserService",
    "com.sun.security.auth.module.Krb5LoginModule",
)


def probe_jvm_classloader(jvm: Any) -> dict[str, str]:
    out: dict[str, str] = {}
    for fqn in CLASSLOADER_PROBE_FQNS:
        try:
            jvm_load_class(jvm, fqn)
            out[fqn] = "visible"
        except Exception as exc:
            out[fqn] = f"MISSING: {str(exc)[:200]}"
    return out


def probe_host_kinit(principal: str, password: str, jvm: Any | None = None) -> dict[str, Any]:
    sync_krb5_env_from_jvm(jvm)
    kinit_bin = shutil.which("kinit") or "/usr/bin/kinit"
    if not os.path.isfile(kinit_bin) and not shutil.which("kinit"):
        return {"ok": False, "error": f"kinit not found (tried {kinit_bin})"}
    err_text = ""
    for argv in ([kinit_bin, "-E", principal], [kinit_bin, principal]):
        proc = subprocess.run(
            argv,
            input=(password + "\n").encode("utf-8"),
            capture_output=True,
            check=False,
            env=os.environ.copy(),
        )
        if proc.returncode == 0:
            klist = subprocess.run(
                [shutil.which("klist") or "klist"],
                capture_output=True,
                check=False,
            )
            return {
                "ok": True,
                "argv": argv,
                "klist": (klist.stdout or b"").decode("utf-8", errors="replace")[:800],
            }
        err_text = (proc.stderr or proc.stdout or b"").decode("utf-8", errors="replace")
    return {"ok": False, "error": err_text[:500]}


def probe_kerberos_login(
    jvm: Any,
    *,
    principal: str,
    password: str,
    kerberos_service: Any | None = None,
) -> dict[str, Any]:
    try:
        if kerberos_service is not None:
            user = login_kerberos_user(kerberos_service)
            path = "controller_service"
        else:
            user = login_kerberos_principal_password(jvm, principal, password)
            path = type(user).__name__
        return {"ok": True, "path": path, "user": user}
    except Exception as exc:
        return {"ok": False, "error": str(exc)[:1500]}


def probe_opensearch_kerberos_bulk(
    jvm: Any,
    kerberos_user: Any,
    *,
    http_host: str,
    index: str,
    vector_dim: int = 3072,
    ca_certificate_path: str = "",
    insecure_tls: bool = False,
) -> dict[str, Any]:
    host = normalize_opensearch_host(http_host)
    doc_id = "embedput-matrix-probe"
    doc = document_from_record(
        {"text": "kerberos live matrix", "metadata": {"chunk_id": doc_id}},
        [0.001] * vector_dim,
        text_field="text",
        vector_field="vector_embedding",
        ranger_role=None,
    )
    status, payload, url, nbytes = opensearch_ingest_documents(
        host,
        index,
        [doc],
        username="",
        password="",
        ca_certificate_path=ca_certificate_path,
        insecure_tls=insecure_tls,
        jvm=jvm,
        kerberos_user=kerberos_user,
    )
    ok = status < 400 and payload.get("errors") is not True
    return {
        "ok": ok,
        "http_status": status,
        "url": url,
        "bytes": nbytes,
        "bulk_url": opensearch_bulk_url(host),
        "payload": payload if isinstance(payload, dict) else str(payload)[:500],
    }


def run_embedput_kerberos_live_matrix(
    *,
    jvm: Any | None,
    principal: str,
    password: str,
    http_host: str,
    index: str,
    kerberos_service: Any | None = None,
    ca_certificate_path: str = "",
    insecure_tls: bool = False,
    vector_dim: int = 3072,
    run_host_kinit: bool = True,
) -> dict[str, Any]:
    """
    Full matrix. On NiFi: jvm required. On CDSW: jvm=None runs host kinit + skip JVM login
    (use scripts/embedput_live_regression.py for HTTP bulk there).
    """
    report: dict[str, Any] = {
        "ok": False,
        "principal_set": bool((principal or "").strip()),
        "http_host": http_host,
        "index": index,
        "steps": {},
    }
    if run_host_kinit and principal and password:
        report["steps"]["host_kinit"] = probe_host_kinit(principal, password, jvm)

    if jvm is None:
        report["error"] = "JvmHolder.jvm missing — run EmbedPutKerberosLiveTest on NiFi"
        report["host_kinit_ok"] = bool(report["steps"].get("host_kinit", {}).get("ok"))
        report["ok"] = False
        return report

    report["steps"]["classloader"] = probe_jvm_classloader(jvm)
    login = probe_kerberos_login(
        jvm,
        principal=principal,
        password=password,
        kerberos_service=kerberos_service,
    )
    report["steps"]["login"] = login
    if not login.get("ok"):
        report["error"] = login.get("error", "login failed")
        return report

    kerberos_user = login["user"]
    bulk = probe_opensearch_kerberos_bulk(
        jvm,
        kerberos_user,
        http_host=http_host,
        index=index,
        vector_dim=vector_dim,
        ca_certificate_path=ca_certificate_path,
        insecure_tls=insecure_tls,
    )
    report["steps"]["bulk_3072"] = bulk
    try:
        kerberos_user.logout()
    except Exception:
        pass

    report["ok"] = bool(bulk.get("ok"))
    if not report["ok"]:
        report["error"] = f"bulk failed HTTP {bulk.get('http_status')}"
    return report


def format_matrix_report(report: dict[str, Any]) -> str:
    return json.dumps(report, indent=2, ensure_ascii=False)