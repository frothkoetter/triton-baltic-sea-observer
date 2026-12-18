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
    _enabled_kerberos_password_service_ids,
    controller_service_lookup,
    diagnose_kerberos_login_paths,
    jvm_load_class,
    kerberos_credential_diagnostics,
    login_kerberos_principal_password,
    login_kerberos_user,
    normalize_kerberos_password,
    normalize_kerberos_principal,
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

NIFI_CLASSLOADER_OPTIONAL_FOR_JAAS = frozenset(
    {
        "org.apache.nifi.security.krb.ConfigurationUtil",
        KERBEROS_PASSWORD_USER_FQN,
    }
)


def probe_controller_service_resolution(
    nifi_context: Any | None,
    jvm: Any | None,
) -> dict[str, Any]:
    if nifi_context is None or jvm is None:
        return {"lookup_available": False}
    lookup = controller_service_lookup(nifi_context, jvm)
    out: dict[str, Any] = {"lookup_available": lookup is not None}
    if lookup is None:
        return out
    ids = _enabled_kerberos_password_service_ids(lookup, jvm)
    out["enabled_kerberos_password_services"] = len(ids)
    if len(ids) == 1:
        out["sole_enabled_id"] = ids[0]
    elif ids:
        out["enabled_ids_sample"] = ids[:3]
    return out


def probe_krb5_environment(jvm: Any | None) -> dict[str, str]:
    """Safe krb5/JVM properties (no secrets)."""
    sync_krb5_env_from_jvm(jvm)
    out: dict[str, str] = {}
    for key in ("KRB5_CONFIG", "KRB5CCNAME", "KRB5_REALM", "KRB5_KDC"):
        val = os.environ.get(key, "")
        if val:
            out[key] = val[:500]
    if jvm is not None:
        system = jvm.java.lang.System
        for prop in (
            "java.security.krb5.conf",
            "java.security.krb5.realm",
            "java.security.krb5.kdc",
            "java.security.krb5.ccache",
            "KRB5CCNAME",
        ):
            val = system.getProperty(prop)
            if val is not None and str(val).strip():
                out[f"jvm.{prop}"] = str(val).strip()[:500]
        out["jvm.kinit"] = shutil.which("kinit") or "/usr/bin/kinit"
    return out


def summarize_classloader(probe: dict[str, str]) -> dict[str, Any]:
    missing = [fqn for fqn, st in probe.items() if str(st).startswith("MISSING")]
    required_missing = [
        fqn for fqn in missing if fqn not in NIFI_CLASSLOADER_OPTIONAL_FOR_JAAS
    ]
    return {
        "ok": len(required_missing) == 0,
        "missing": missing,
        "required_missing": required_missing,
    }


def embedput_login_blockers(
    *,
    classloader: dict[str, str],
    host_kinit: dict[str, Any] | None,
    login_paths: dict[str, Any] | None,
    login_error: str,
) -> list[str]:
    """Human-readable blockers matching typical EmbedPut rag.error patterns."""
    blockers: list[str] = []
    cl = summarize_classloader(classloader)
    for fqn in cl.get("missing", []):
        if "ConfigurationUtil" in fqn or "KerberosPasswordUser" in fqn:
            blockers.append(
                f"classloader:{fqn.split('.')[-1]} not visible to Python JVM "
                "(nifi-security-utils / nifi-kerberos-user-service-nar)"
            )
    cred = (login_paths or {}).get("credential") or {}
    if cred.get("password_empty"):
        blockers.append("kerberos_password_empty — set #{CDP Workload User Password}")
    if not cred.get("principal_has_realm", True) and cred.get("principal_set"):
        blockers.append("kerberos_principal_missing_@REALM")

    kinit_msg = str((login_paths or {}).get("kinit") or "")
    if host_kinit and not host_kinit.get("ok"):
        kinit_msg = kinit_msg or str(host_kinit.get("error", ""))
    if "kinit failed" in kinit_msg or kinit_msg not in ("", "ok"):
        if "Cryptosystem" in kinit_msg or "Pre-authentication failed" in kinit_msg:
            blockers.append(
                "kinit_preauth_failed — verify workload password/principal on NiFi pod "
                "(same as CDSW kinit -E); check PG parameter resolution"
            )
        elif kinit_msg and kinit_msg != "ok":
            blockers.append(f"kinit_failed — {kinit_msg[:200]}")

    cb = str((login_paths or {}).get("jaas_callback") or "")
    if "Py4J" in cb or "Python Proxy" in cb or "Cannot convert java.lang.Integer to char" in cb:
        blockers.append(
            "jaas_py4j_callback_broken — primary path must be kinit + ticket cache (1.3.27+)"
        )
    if login_error and "JAAS Kerberos login failed" in login_error and not blockers:
        blockers.append("jaas_all_paths_failed — see steps.login_paths and steps.login.error")
    return blockers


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
    login_paths: dict[str, Any] | None = None,
) -> dict[str, Any]:
    base: dict[str, Any] = {}
    if login_paths is not None:
        base["paths"] = login_paths
    try:
        if kerberos_service is not None:
            user = login_kerberos_user(kerberos_service)
            path = "controller_service"
        else:
            user = login_kerberos_principal_password(jvm, principal, password)
            path = type(user).__name__
        return {**base, "ok": True, "path": path, "user": user}
    except Exception as exc:
        err = str(exc)[:1500]
        return {**base, "ok": False, "error": err}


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
    nifi_context: Any | None = None,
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

    report["steps"]["krb5_env"] = probe_krb5_environment(jvm)
    report["steps"]["controller_services"] = probe_controller_service_resolution(
        nifi_context, jvm
    )
    report["credential"] = kerberos_credential_diagnostics(principal, password)
    princ = normalize_kerberos_principal(principal)
    pwd = normalize_kerberos_password(password)
    report["steps"]["classloader"] = probe_jvm_classloader(jvm)
    report["steps"]["classloader_summary"] = summarize_classloader(
        report["steps"]["classloader"]
    )
    login_paths: dict[str, Any] | None = None
    if kerberos_service is None and princ and pwd:
        login_paths = diagnose_kerberos_login_paths(jvm, princ, pwd)
        report["steps"]["login_paths"] = login_paths

    login = probe_kerberos_login(
        jvm,
        principal=principal,
        password=password,
        kerberos_service=kerberos_service,
        login_paths=login_paths,
    )
    report["steps"]["login"] = login
    if not login.get("ok"):
        report["error"] = login.get("error", "login failed")
        report["blockers"] = embedput_login_blockers(
            classloader=report["steps"]["classloader"],
            host_kinit=report["steps"].get("host_kinit"),
            login_paths=login_paths,
            login_error=report["error"],
        )
        cs = report["steps"].get("controller_services") or {}
        if cs.get("enabled_kerberos_password_services", 0) >= 1 and kerberos_service is None:
            report["blockers"].insert(
                0,
                "enabled_kerberos_password_user_service_in_pg — deploy 1.3.28+ "
                "(runtime auto-wire / FetchCDP path) or wire Kerberos User Service",
            )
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