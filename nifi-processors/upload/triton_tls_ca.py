"""Resolve CM AutoTLS CA bundle on CDP NiFi / workload nodes."""
from __future__ import annotations

import os
from pathlib import Path

# Typical CDP / CDF NiFi pod paths (see nato.rag.opensearch.ca.path in parameter groups).
NIFI_NODE_CA_CANDIDATES: tuple[str, ...] = (
    "/opt/cloudera/AutoTLS/cm-auto-global_cacerts.pem",
    "/etc/cloudera/autotls/cm-auto-global_cacerts.pem",
    "/var/lib/cloudera-scm-agent/certs/cm-auto-global_cacerts.pem",
    "/home/cdsw/cm-auto-global_cacerts.pem",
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


def resolve_ca_certificate_path(configured: str | None) -> str:
    """
    Use explicit Certificate Path when set and present; else first existing
    cm-auto-global_cacerts.pem on the node; else CA_CERTIFICATE_PATH env.
    """
    explicit = (configured or "").strip()
    if explicit and _usable_pem(explicit):
        return explicit
    for env_key in ("CA_CERTIFICATE_PATH", "TRITON_CA_CERTIFICATE_PATH"):
        env_val = (os.environ.get(env_key) or "").strip()
        if env_val and _usable_pem(env_val):
            return env_val
    for candidate in NIFI_NODE_CA_CANDIDATES:
        if _usable_pem(candidate):
            return candidate
    return explicit