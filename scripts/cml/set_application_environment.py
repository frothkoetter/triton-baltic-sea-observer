#!/usr/bin/env python3
"""
Set Cloudera AI Application environment variables via API v2 (merge or replace).

Use for triton-ui DCS/Ranger/CDP IAM params without redeploying the full manifest.

Usage:
  export CML_API_KEY='...'
  export CML_HOST='https://ml-xxxx.cloudera.site'

  cp scripts/cml/triton-application-dcs.env.example scripts/cml/triton-application-dcs.env.local
  # edit secrets in .env.local

  python3 scripts/cml/set_application_environment.py \\
    --project triton \\
    --application triton-ui \\
    --env-file scripts/cml/triton-application-dcs.env.local \\
    --dry-run

  python3 scripts/cml/set_application_environment.py \\
    --project triton \\
    --application triton-ui \\
    --env-file scripts/cml/triton-application-dcs.env.local \\
    --restart
"""
from __future__ import annotations

import argparse
import os
import sys
import urllib.parse
from pathlib import Path
from typing import Any

_SCRIPT_DIR = Path(__file__).resolve().parent
if str(_SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(_SCRIPT_DIR))

from cml_v2_common import env_for_api, http_json, resolve_project_id, strip_host
from deploy_applications import (
    _list_applications,
    _restart_application,
    _update_application,
)
from set_project_environment import _mask, _merge_env, _parse_dotenv, _parse_env_field


def _find_application(
    apps: list[dict[str, Any]], name: str
) -> dict[str, Any] | None:
    want = name.strip().lower()
    for app in apps:
        if str(app.get("name") or "").strip().lower() == want:
            return app
    return None


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cml-host", default=os.environ.get("CML_HOST", ""))
    parser.add_argument("--api-key", default=os.environ.get("CML_API_KEY", ""))
    parser.add_argument("--project", help="Project name")
    parser.add_argument("--project-id", help="Project UUID")
    parser.add_argument(
        "--application",
        default="triton-ui",
        help="Application name (default: triton-ui)",
    )
    parser.add_argument("--env-file", type=Path, required=True, help="KEY=VALUE file")
    parser.add_argument(
        "--replace",
        action="store_true",
        help="Replace entire application environment (default: merge)",
    )
    parser.add_argument(
        "--restart",
        action="store_true",
        help="POST …/applications/{id}/restart after PATCH",
    )
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--ca-cert", default=os.environ.get("CML_CA_CERT", ""))
    args = parser.parse_args()

    if not args.api_key:
        print("Set CML_API_KEY or pass --api-key", file=sys.stderr)
        return 2
    if not args.cml_host:
        print("Set CML_HOST or pass --cml-host", file=sys.stderr)
        return 2
    if not args.env_file.is_file():
        print(f"Missing env file: {args.env_file}", file=sys.stderr)
        return 2

    base = strip_host(args.cml_host)
    token = args.api_key.strip()
    updates = _parse_dotenv(args.env_file.resolve())
    if not updates:
        print("No variables in env file", file=sys.stderr)
        return 2

    ca = args.ca_cert.strip() or None
    pid, pname = resolve_project_id(
        base, token, project_id=args.project_id, project_name=args.project, ca_cert=ca
    )

    apps = _list_applications(base, token, pid, ca_cert=ca)
    app = _find_application(apps, args.application)
    if not app:
        names = sorted({str(a.get("name")) for a in apps if a.get("name")})
        print(
            f"Application {args.application!r} not found in project {pname!r}. "
            f"Existing: {', '.join(names) or '(none)'}",
            file=sys.stderr,
        )
        return 2

    app_id = str(app.get("id") or app.get("Id") or "")
    if not app_id:
        print("Application has no id", file=sys.stderr)
        return 2

    print(f"Project: {pname} ({pid})")
    print(f"Application: {args.application} ({app_id})")
    print(f"Variables to apply: {len(updates)}")
    for k in sorted(updates):
        print(f"  {k}={_mask(k, updates[k])}")

    if args.replace:
        merged = updates
    else:
        merged = _merge_env(_parse_env_field(app.get("environment")), updates)

    body = {"environment": env_for_api(merged)}

    if args.dry_run:
        print("Dry run — no API write.")
        return 0

    _update_application(base, token, pid, app_id, body, ca_cert=ca)
    print("OK — application environment updated.")
    if args.restart:
        _restart_application(base, token, pid, app_id, ca_cert=ca)
        print("Restart requested.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())