#!/usr/bin/env python3
# CML Scheduled Job — incremental OpenSearch ops-text ingest.
# Requires project env: TRINO_*, OPENSEARCH_* (see css-analyse/README.md).
# Optional job env: OPS_TEXT_INCREMENTAL_OVERLAP_MINUTES=5
from __future__ import annotations

import os
import sys
from pathlib import Path


def _package_root() -> Path:
    if globals().get("__file__"):
        r = Path(__file__).resolve().parent
        if (r / "ops_text_ingest.py").is_file():
            return r
    for c in (
        Path("/home/cdsw/css-analyse"),
        Path.home() / "css-analyse",
        Path.cwd() / "css-analyse",
    ):
        if (c / "ops_text_ingest.py").is_file():
            return c.resolve()
    raise RuntimeError("css-analyse not found — job script must be css-analyse/cml_job.py")


def _sync_trino_env_from_lagebild() -> None:
    mapping = {
        "LAGEBILD_TRINO_USER": "TRINO_USER",
        "LAGEBILD_TRINO_PASSWORD": "TRINO_PASSWORD",
        "LAGEBILD_TRINO_HOST": "TRINO_HOST",
        "LAGEBILD_TRINO_PORT": "TRINO_PORT",
        "LAGEBILD_TRINO_CATALOG": "TRINO_CATALOG",
        "LAGEBILD_TRINO_SCHEMA": "TRINO_SCHEMA",
        "LAGEBILD_TRINO_HTTP_SCHEME": "TRINO_HTTP_SCHEME",
    }
    for src, dst in mapping.items():
        val = os.environ.get(src, "").strip()
        if val and not os.environ.get(dst, "").strip():
            os.environ[dst] = val


def _in_jupyter_kernel() -> bool:
    return (
        "ipykernel" in sys.modules
        or "IPython" in sys.modules
        or (bool(sys.argv) and "ipykernel" in sys.argv[0])
    )


def _exit_job(rc: int) -> None:
    if _in_jupyter_kernel() and rc == 0:
        return
    raise SystemExit(rc)


def _run() -> int:
    root = _package_root()
    os.chdir(root)
    sys.path.insert(0, str(root))
    _sync_trino_env_from_lagebild()
    from kerberos_ticket import ensure_opensearch_kerberos_ticket
    from opensearch_client import sync_opensearch_env_aliases

    sync_opensearch_env_aliases()
    ensure_opensearch_kerberos_ticket()
    import ops_text_ingest

    return int(ops_text_ingest.main(["--incremental"]))


if __name__ == "__main__":
    _exit_job(_run())