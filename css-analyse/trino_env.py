"""Normalize TRINO_* from LAGEBILD_TRINO_* and TRINO_JDBC_URL (CML project env)."""
from __future__ import annotations

import os
import re


def sync_trino_env_from_lagebild() -> None:
    """Copy LAGEBILD_TRINO_* → TRINO_* only when TRINO_* is unset."""
    mapping = {
        "LAGEBILD_TRINO_USER": "TRINO_USER",
        "LAGEBILD_TRINO_PASSWORD": "TRINO_PASSWORD",
        "LAGEBILD_TRINO_HOST": "TRINO_HOST",
        "LAGEBILD_TRINO_PORT": "TRINO_PORT",
        "LAGEBILD_TRINO_CATALOG": "TRINO_CATALOG",
        "LAGEBILD_TRINO_SCHEMA": "TRINO_SCHEMA",
        "LAGEBILD_TRINO_HTTP_SCHEME": "TRINO_HTTP_SCHEME",
        "LAGEBILD_TRINO_JDBC_URL": "TRINO_JDBC_URL",
    }
    for src, dst in mapping.items():
        val = (os.environ.get(src) or "").strip()
        if val and not (os.environ.get(dst) or "").strip():
            os.environ[dst] = val


def ensure_trino_host_from_jdbc() -> None:
    """Set TRINO_HOST / TRINO_PORT from jdbc:trino://host:port/... when host missing."""
    if (os.environ.get("TRINO_HOST") or "").strip():
        return
    jdbc = (os.environ.get("TRINO_JDBC_URL") or "").strip()
    if not jdbc:
        return
    m = re.match(r"^jdbc:trino://([^:/?#]+)(?::(\d+))?", jdbc, re.I)
    if not m:
        return
    os.environ.setdefault("TRINO_HOST", m.group(1))
    if m.group(2):
        os.environ.setdefault("TRINO_PORT", m.group(2))


def prepare_trino_env() -> None:
    sync_trino_env_from_lagebild()
    ensure_trino_host_from_jdbc()