"""kinit for css-analyse OpenSearch (CML project / scheduled jobs)."""
from __future__ import annotations

import os
import re
import shutil
import subprocess

from opensearch_client import _kerberos_ticket_valid

_CML_INSTANCE_PRINCIPAL = re.compile(r"^[^/]+/[0-9a-f-]+\.mlx\.cloudera\.site@", re.I)


def _principal_and_password() -> tuple[str, str]:
    for pkey, wkey in (
        ("KERBEROS_PRINCIPAL", "KERBEROS_PASSWORD"),
        ("OPENSEARCH_KERBEROS_PRINCIPAL", "OPENSEARCH_KERBEROS_PASSWORD"),
        ("KRB5_PRINCIPAL", "KRB5_PASSWORD"),
    ):
        principal = (os.environ.get(pkey) or "").strip()
        password = os.environ.get(wkey) or ""
        if principal and password.strip():
            return principal, password.strip()
    principal = (os.environ.get("TRINO_USER") or "").strip()
    password = (os.environ.get("TRINO_PASSWORD") or "").strip()
    if principal and password and "@" in principal:
        return principal, password
    return "", ""


def _normalize_workload_principal(principal: str) -> str:
    p = principal.strip().replace("\\@", "@").replace("\\", "")
    lower = p.lower()
    if lower.startswith("krbtgt/"):
        raise RuntimeError(
            "KERBEROS_PRINCIPAL must be your CDP workload user (e.g. user@REALM), not krbtgt/…"
        )
    return _canonical_workload_principal(p)


def _canonical_workload_principal(principal: str) -> str:
    """Normalize kinit/klist forms (enterprise principal, escaped @) for comparison."""
    p = principal.strip().replace("\\@", "@").replace("\\", "")
    if not p:
        return p
    if p.count("@") >= 2:
        body, realm = p.rsplit("@", 1)
        if body.endswith("@" + realm):
            return body
    return p


def _klist_default_principal() -> str:
    klist = shutil.which("klist") or "klist"
    try:
        proc = subprocess.run(
            [klist],
            capture_output=True,
            timeout=10,
            check=False,
            text=True,
        )
    except (OSError, subprocess.TimeoutExpired):
        return ""
    for line in (proc.stdout or "").splitlines():
        if "Default principal:" in line:
            return line.split(":", 1)[1].strip()
    return ""


def _ticket_matches_principal(ticket_principal: str, desired: str) -> bool:
    if not ticket_principal or not desired:
        return False
    raw_ticket = ticket_principal.strip()
    if _CML_INSTANCE_PRINCIPAL.match(raw_ticket):
        return False
    t = _canonical_workload_principal(ticket_principal).lower()
    d = _canonical_workload_principal(desired).lower()
    if t == d:
        return True
    # frothkoetter/host@REALM vs frothkoetter@REALM
    t_base = t.split("/", 1)[0]
    d_base = d.split("/", 1)[0].split("@", 1)[0]
    t_realm = t.rsplit("@", 1)[-1] if "@" in t else ""
    d_realm = d.rsplit("@", 1)[-1] if "@" in d else ""
    return t_base == d_base and t_realm == d_realm


def ticket_usable_for_opensearch() -> bool:
    if not _kerberos_ticket_valid():
        return False
    desired, _ = _principal_and_password()
    current = _klist_default_principal()
    if desired:
        try:
            desired = _normalize_workload_principal(desired)
        except RuntimeError:
            return False
        return _ticket_matches_principal(current, desired)
    # CML auto ticket (…mlx.cloudera.site) is not accepted by CSS OpenSearch SPNEGO.
    if _CML_INSTANCE_PRINCIPAL.match(current):
        return False
    if current.lower().startswith("krbtgt/"):
        return False
    return True


def opensearch_uses_kerberos_host() -> bool:
    host = (os.environ.get("OPENSEARCH_HOST") or "").strip()
    if not host:
        return False
    auth = (os.environ.get("OPENSEARCH_AUTH") or "kerberos").lower()
    return auth == "kerberos"


def kinit_workload_principal(principal: str, password: str) -> None:
    principal = _normalize_workload_principal(principal)
    kinit_bin = shutil.which("kinit") or "/usr/bin/kinit"
    if not shutil.which(kinit_bin.split("/")[-1]) and not os.path.isfile(kinit_bin):
        raise RuntimeError(f"kinit not found (tried {kinit_bin})")
    err_text = ""
    argv_variants = ([kinit_bin, "-E", principal], [kinit_bin, principal])
    if "/" in principal.split("@", 1)[0]:
        argv_variants = ([kinit_bin, "-E", principal], [kinit_bin, principal])
    for argv in argv_variants:
        proc = subprocess.run(
            argv,
            input=(password + "\n").encode("utf-8"),
            capture_output=True,
            check=False,
            env=os.environ.copy(),
        )
        if proc.returncode == 0:
            if not ticket_usable_for_opensearch():
                raise RuntimeError(
                    f"kinit succeeded but ticket principal {_klist_default_principal()!r} "
                    f"does not match workload {principal!r}"
                )
            return
        err_text = (proc.stderr or proc.stdout or b"").decode("utf-8", errors="replace")
    raise RuntimeError(f"kinit failed for OpenSearch kerberos: {err_text[:400]}")


def ensure_opensearch_kerberos_ticket() -> None:
    if not opensearch_uses_kerberos_host():
        return
    if ticket_usable_for_opensearch():
        return
    principal, password = _principal_and_password()
    current = _klist_default_principal()
    if principal and password:
        kinit_workload_principal(principal, password)
        return
    if _kerberos_ticket_valid() and _CML_INSTANCE_PRINCIPAL.match(current):
        raise RuntimeError(
            "CML session Kerberos ticket "
            f"({current}) is not valid for CSS OpenSearch. Set KERBEROS_PRINCIPAL to your "
            "CDP workload user (frothkoetter@SE-SANDB….CLOUDERA.SITE) and KERBEROS_PASSWORD, "
            "then re-run (cml_job.py runs kinit -E automatically)."
        )
    if not _kerberos_ticket_valid():
        raise RuntimeError(
            "OpenSearch kerberos (OPENSEARCH_HOST) needs a ticket: set KERBEROS_PRINCIPAL and "
            "KERBEROS_PASSWORD on the CML project (workload user with @REALM), or run "
            "kinit -E 'user@REALM' in the shell."
        )
    raise RuntimeError(
        f"Kerberos ticket {current!r} was rejected by OpenSearch (401). "
        "kinit -E with KERBEROS_PRINCIPAL=workload@REALM (not krbtgt, not the mlx.cloudera.site "
        "session principal)."
    )