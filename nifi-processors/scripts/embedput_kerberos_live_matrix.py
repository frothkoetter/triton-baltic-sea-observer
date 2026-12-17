#!/usr/bin/env python3
"""Host-side Kerberos matrix (CDSW / NiFi pod shell). JVM steps require EmbedPutKerberosLiveTest on NiFi.

  export KRB5_PRINCIPAL='user/instance@REALM'
  export KRB5_PASSWORD='...'   # or kinit first and omit password
  export OPENSEARCH_HOST='https://triton-css-master0…:9200'
  export OPENSEARCH_INDEX='triton-rag-3072'

  cd nifi-processors
  PYTHONPATH=upload python3 scripts/embedput_kerberos_live_matrix.py
  PYTHONPATH=upload python3 scripts/embedput_live_regression.py   # HTTP bulk w/ ticket
"""
from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

_UPLOAD = Path(__file__).resolve().parents[1] / "upload"
if _UPLOAD.as_posix() not in sys.path:
    sys.path.insert(0, _UPLOAD.as_posix())

from triton_kerberos_live_matrix import format_matrix_report, run_embedput_kerberos_live_matrix


def main() -> int:
    principal = os.environ.get("KRB5_PRINCIPAL", "").strip()
    password = os.environ.get("KRB5_PASSWORD", "")
    host = os.environ.get("OPENSEARCH_HOST", "").strip()
    index = os.environ.get("OPENSEARCH_INDEX", "triton-rag-3072")
    if not host:
        print("Set OPENSEARCH_HOST", file=sys.stderr)
        return 2

    report = run_embedput_kerberos_live_matrix(
        jvm=None,
        principal=principal,
        password=password,
        http_host=host,
        index=index,
        run_host_kinit=bool(principal and password),
    )
    print(format_matrix_report(report))
    if not report.get("ok"):
        print(
            "\nHost-only checks done. For JVM classloader + EmbedPut login path, "
            "deploy EmbedPutKerberosLiveTest on NiFi (same PG) and run once.",
            file=sys.stderr,
        )
        if not principal or not password:
            return 2
        if report.get("steps", {}).get("host_kinit", {}).get("ok"):
            print("Running embedput_live_regression (ticket cache HTTP)...", file=sys.stderr)
            reg = subprocess.run(
                [sys.executable, "scripts/embedput_live_regression.py"],
                env={**os.environ, "PYTHONPATH": "upload"},
                cwd=os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
            )
            return reg.returncode
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())