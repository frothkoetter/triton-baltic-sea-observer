"""kinit for css-analyse OpenSearch (CML project / scheduled jobs)."""
from __future__ import annotations

import os
import shutil
import subprocess

from opensearch_client import _kerberos_ticket_valid


def _principal_and_password() -> tuple[str, str]:
    for pkey, wkey in (
        ("KERBEROS_PRINCIPAL", "KERBEROS_PASSWORD"),
        ("OPENSEARCH_KERBEROS_PRINCIPAL", "OPENSEARCH_KERBEROS_PASSWORD"),
    ):
        principal = (os.environ.get(pkey) or "").strip()
        password = (os.environ.get(wkey) or "").strip()
        if principal and password:
            return principal, password
    principal = (os.environ.get("TRINO_USER") or "").strip()
    password = (os.environ.get("TRINO_PASSWORD") or "").strip()
    if principal and password and "@" in principal:
        return principal, password
    return "", ""


def opensearch_uses_kerberos_host() -> bool:
    host = (os.environ.get("OPENSEARCH_HOST") or "").strip()
    if not host:
        return False
    auth = (os.environ.get("OPENSEARCH_AUTH") or "kerberos").lower()
    return auth == "kerberos"


def kinit_workload_principal(principal: str, password: str) -> None:
    kinit_bin = shutil.which("kinit") or "/usr/bin/kinit"
    if not shutil.which(kinit_bin.split("/")[-1]) and not os.path.isfile(kinit_bin):
        raise RuntimeError(f"kinit not found (tried {kinit_bin})")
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
            if not _kerberos_ticket_valid():
                raise RuntimeError("kinit succeeded but klist -s still fails")
            return
        err_text = (proc.stderr or proc.stdout or b"").decode("utf-8", errors="replace")
    raise RuntimeError(f"kinit failed for OpenSearch kerberos: {err_text[:400]}")


def ensure_opensearch_kerberos_ticket() -> None:
    if not opensearch_uses_kerberos_host():
        return
    if _kerberos_ticket_valid():
        return
    principal, password = _principal_and_password()
    if not principal or not password:
        raise RuntimeError(
            "OpenSearch kerberos (OPENSEARCH_HOST) needs a ticket: set KERBEROS_PRINCIPAL and "
            "KERBEROS_PASSWORD on the CML project (workload user with @REALM), or run kinit "
            "in the notebook before ingest. TRINO_USER/PASSWORD is used only when USER contains @."
        )
    kinit_workload_principal(principal, password)