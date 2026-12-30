#!/usr/bin/env python3
"""
Set Cloudera AI (CML) project engine environment variables via API v2.

Docs: https://docs.cloudera.com/machine-learning/cloud/api/topics/ml-api-v2.html
Update project `environment`: see CML_AMP_APIv2 / update_project.

Usage:
  export CML_API_KEY='...'   # User Settings → API Keys (Audience: API)
  export CML_HOST='https://ml-xxxx.cloudera.site'

  python3 scripts/cml/set_project_environment.py \\
    --project css-analyse \\
    --env-file scripts/cml/triton-project.env.local \\
    --dry-run

  # Or set CML_PROJECT_NAME=css-analyse in the env file (not pushed to CML).

Secrets belong in the local env file only (never commit *.local.env).
"""
from __future__ import annotations

import argparse
import json
import os
import re
import sys
from pathlib import Path
from typing import Any

_SCRIPT_DIR = Path(__file__).resolve().parent
if str(_SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(_SCRIPT_DIR))

from cml_v2_common import (
    env_for_api,
    http_json,
    resolve_project_id,
    strip_host,
)

_SECRET_KEY = re.compile(
    r"(PASSWORD|SECRET|API_KEY|TOKEN|PRIVATE|ACCESS_KEY)", re.IGNORECASE
)


def _parse_dotenv(path: Path) -> dict[str, str]:
    out: dict[str, str] = {}
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[7:].strip()
        if "=" not in line:
            continue
        key, _, val = line.partition("=")
        key = key.strip()
        val = val.strip().strip("'\"")
        if key:
            out[key] = val
    return out


def _mask(key: str, value: str) -> str:
    if _SECRET_KEY.search(key):
        if len(value) <= 4:
            return "***"
        return value[:2] + "***" + value[-2:]
    return value


def _merge_env(existing: dict[str, str] | None, updates: dict[str, str]) -> dict[str, str]:
    merged = dict(existing or {})
    merged.update(updates)
    return merged


def _parse_env_field(raw: Any) -> dict[str, str]:
    """CML often returns `environment` as a JSON string, not an object."""
    if raw is None:
        return {}
    if isinstance(raw, dict):
        return {str(k): str(v) for k, v in raw.items()}
    if isinstance(raw, str):
        text = raw.strip()
        if not text:
            return {}
        try:
            parsed = json.loads(text)
            if isinstance(parsed, dict):
                return {str(k): str(v) for k, v in parsed.items()}
        except json.JSONDecodeError:
            return {}
    return {}


def _patch_via_rest(
    base: str,
    token: str,
    project_id: str,
    merged: dict[str, str],
    *,
    ca_cert: str | None,
    replace: bool,
) -> None:
    if replace:
        env = merged
    else:
        current = http_json(
            "GET", f"{base}/api/v2/projects/{project_id}", token, ca_cert=ca_cert
        )
        raw = current.get("environment") if isinstance(current, dict) else None
        env = _merge_env(_parse_env_field(raw), merged)
    body = {"environment": env_for_api(env)}

    # API accepts PATCH or PUT with partial Project body (see CML_AMP_APIv2).
    for method in ("PATCH", "PUT"):
        try:
            http_json(
                method,
                f"{base}/api/v2/projects/{project_id}",
                token,
                body,
                ca_cert=ca_cert,
            )
            return
        except RuntimeError as exc:
            if "HTTP 404" in str(exc) or "HTTP 405" in str(exc):
                continue
            raise
    raise RuntimeError("PATCH and PUT both failed for update_project")


def _patch_via_cmlapi(
    base: str,
    token: str,
    project_id: str,
    merged: dict[str, str],
    *,
    replace: bool,
    ca_cert: str | None,
) -> None:
    import cmlapi  # type: ignore

    if ca_cert:
        client = cmlapi.default_client(base, token, ssl_ca_cert=ca_cert)
    else:
        client = cmlapi.default_client(base, token)
    if replace:
        env = merged
    else:
        proj = client.get_project(project_id=project_id)
        env = _merge_env(_parse_env_field(getattr(proj, "environment", None)), merged)
    body = cmlapi.Project(environment=env_for_api(env))
    client.update_project(body, project_id)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cml-host", default=os.environ.get("CML_HOST", ""))
    parser.add_argument("--api-key", default=os.environ.get("CML_API_KEY", ""))
    parser.add_argument(
        "--project",
        default=os.environ.get("CML_PROJECT_NAME", ""),
        help="Project name (exact or search substring); default: CML_PROJECT_NAME env",
    )
    parser.add_argument("--project-id", help="Project UUID (skips name lookup)")
    parser.add_argument(
        "--env-file",
        type=Path,
        required=True,
        help="KEY=VALUE file (use triton-project.env.local, gitignored)",
    )
    parser.add_argument(
        "--replace",
        action="store_true",
        help="Replace entire project environment with file contents (default: merge)",
    )
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--use-cmlapi", action="store_true", help="pip install HOST/api/v2/python.tar.gz")
    parser.add_argument("--ca-cert", default=os.environ.get("CML_CA_CERT", ""))
    args = parser.parse_args()

    if not args.api_key:
        print("Set CML_API_KEY or pass --api-key", file=sys.stderr)
        return 2
    if not args.cml_host:
        print("Set CML_HOST (https://your-workbench-domain) or pass --cml-host", file=sys.stderr)
        return 2
    if not args.env_file.is_file():
        print(f"Missing env file: {args.env_file}", file=sys.stderr)
        return 2

    base = strip_host(args.cml_host)
    token = args.api_key.strip()
    updates = _parse_dotenv(args.env_file.resolve())
    file_project = updates.pop("CML_PROJECT_NAME", "").strip()
    project_name = (args.project or file_project or "").strip()
    if not args.project_id and not project_name:
        print(
            "Set --project, export CML_PROJECT_NAME, or add CML_PROJECT_NAME=<workbench project> "
            "to the env file (that key is not sent to CML).",
            file=sys.stderr,
        )
        return 2

    if not updates:
        print("No variables in env file", file=sys.stderr)
        return 2

    ca = args.ca_cert.strip() or None
    pid, pname = resolve_project_id(
        base, token, project_id=args.project_id, project_name=project_name or None, ca_cert=ca
    )

    print(f"Project: {pname} ({pid})")
    print(f"Variables to apply: {len(updates)}")
    for k in sorted(updates):
        print(f"  {k}={_mask(k, updates[k])}")

    if args.dry_run:
        print("Dry run — no API write.")
        return 0

    if args.use_cmlapi:
        _patch_via_cmlapi(
            base, token, pid, updates, replace=args.replace, ca_cert=ca
        )
    else:
        _patch_via_rest(
            base, token, pid, updates, ca_cert=ca, replace=args.replace
        )

    print("OK — project environment updated.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())