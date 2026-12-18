"""Resolve CM AutoTLS CA bundle on CDP NiFi / workload nodes."""
from __future__ import annotations

import os
from pathlib import Path
from typing import Any

CA_PEM_BASENAME = "cm-auto-global_cacerts.pem"

# Common fixed paths (CDP Data Hub / classic agent layout).
NIFI_NODE_CA_CANDIDATES: tuple[str, ...] = (
    "/opt/nifi/nifi-current/python/extensions/cm-auto-global_cacerts.pem",
    "/opt/cloudera/AutoTLS/cm-auto-global_cacerts.pem",
    "/etc/cloudera/autotls/cm-auto-global_cacerts.pem",
    "/var/lib/cloudera-scm-agent/certs/cm-auto-global_cacerts.pem",
    "/var/lib/cloudera-scm-agent/agent-cert/cm-auto-global_cacerts.pem",
    "/home/cdsw/cm-auto-global_cacerts.pem",
    "/etc/nifi/certs/cm-auto-global_cacerts.pem",
    "/opt/nifi/nifi-current/conf/cm-auto-global_cacerts.pem",
)

CA_SEARCH_ROOTS: tuple[str, ...] = (
    "/opt/cloudera",
    "/etc/cloudera",
    "/etc/nifi",
    "/var/lib/nifi",
    "/var/lib/cloudera-scm-agent",
    "/opt/nifi",
)


def _usable_pem(path: str) -> bool:
    p = Path(path)
    if not p.is_file():
        return False
    try:
        if p.stat().st_size == 0:
            return False
    except OSError:
        return False
    return True


def _usable_truststore(path: str) -> bool:
    p = Path(path)
    if not p.is_file():
        return False
    try:
        return p.stat().st_size > 0
    except OSError:
        return False


def discover_ca_certificate_path() -> str:
    """Walk common NiFi / CDP roots for cm-auto-global_cacerts.pem."""
    for candidate in NIFI_NODE_CA_CANDIDATES:
        if _usable_pem(candidate):
            return candidate
    for root in CA_SEARCH_ROOTS:
        if not os.path.isdir(root):
            continue
        for dirpath, dirnames, filenames in os.walk(root):
            depth = dirpath[len(root) :].count(os.sep) if dirpath.startswith(root) else 0
            if depth > 6:
                dirnames.clear()
                continue
            if CA_PEM_BASENAME in filenames:
                found = os.path.join(dirpath, CA_PEM_BASENAME)
                if _usable_pem(found):
                    return found
    return ""


def jvm_has_truststore(jvm: Any) -> bool:
    """True when the NiFi JVM has a trustStore we can use for HTTPS (JKS/PKCS12 or PEM)."""
    if jvm is None:
        return False
    try:
        System = jvm.java.lang.System
        ts = System.getProperty("javax.net.ssl.trustStore")
        if ts:
            ts_s = str(ts).strip()
            if _usable_truststore(ts_s) or _usable_pem(ts_s):
                return True
        # Default SSLContext is configured for the NiFi process on CDP.
        jvm.javax.net.ssl.SSLContext.getDefault()
        return True
    except Exception:
        return False


def upload_extensions_dir() -> Path:
    """Directory where NiFi syncs python extension modules (this repo's upload/)."""
    return Path(__file__).resolve().parent


def resolve_upload_relative_ca(configured: str | None) -> str:
    """
    Resolve Certificate Path for LangChain / stock-style processors.
    Relative names (e.g. cm-auto-global_cacerts.pem) resolve next to bundled upload/*.py.
    """
    return _bundled_ca_path(configured) or (configured or "").strip() or CA_PEM_BASENAME


def _bundled_ca_path(configured: str | None) -> str:
    name = (configured or "").strip() or CA_PEM_BASENAME
    path = Path(name)
    if path.is_absolute() and _usable_pem(str(path)):
        return str(path)
    beside = upload_extensions_dir() / path.name
    if _usable_pem(str(beside)):
        return str(beside)
    default_beside = upload_extensions_dir() / CA_PEM_BASENAME
    if _usable_pem(str(default_beside)):
        return str(default_beside)
    return ""


def resolve_ca_certificate_path(configured: str | None, jvm: Any = None) -> str:
    """
    Explicit Certificate Path if set and present; else env; else discover on disk.
    Does not return JVM paths — use jvm_has_truststore() when PEM is absent.
    """
    explicit = (configured or "").strip()
    if explicit and _usable_pem(explicit):
        return explicit
    if explicit:
        bundled = _bundled_ca_path(explicit)
        if bundled:
            return bundled
    for env_key in ("CA_CERTIFICATE_PATH", "TRITON_CA_CERTIFICATE_PATH"):
        env_val = (os.environ.get(env_key) or "").strip()
        if env_val and _usable_pem(env_val):
            return env_val
    found = discover_ca_certificate_path()
    if found:
        return found
    bundled = _bundled_ca_path(explicit or None)
    if bundled:
        return bundled
    return explicit


def https_tls_viable(*, ca_certificate_path: str, insecure_tls: bool, jvm: Any = None) -> bool:
    if insecure_tls:
        return True
    if (ca_certificate_path or "").strip() and _usable_pem(ca_certificate_path):
        return True
    return jvm_has_truststore(jvm)