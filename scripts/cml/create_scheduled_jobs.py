#!/usr/bin/env python3
"""
Create or update Cloudera AI scheduled jobs via API v2 (same fields as the UI wizard).

Docs: https://docs.cloudera.com/machine-learning/cloud/api/topics/ml-api-v2.html
Manifest: scripts/cml/triton-scheduled-jobs.json (aligned with CML_UC_JOBS_SETUP.md)

Prerequisites:
  - Project env (TRINO_*, LAGEBILD_*, NBA_*) via set_project_environment.py
  - Per-job env in manifest overrides project env (TRINO_JOB, DQ_PROFILE, …)
  - ML Runtime projects: pass --runtime-identifier, set CML_RUNTIME_IDENTIFIER,
    or let the script auto-pick a Python 3.13–3.10 Workbench runtime (--list-runtimes to inspect)

Usage:
  export CML_HOST='https://ml-xxxx.cloudera.site'
  export CML_API_KEY='...'

  python3 scripts/cml/create_scheduled_jobs.py \\
    --project your-cml-project \\
    --manifest scripts/cml/triton-scheduled-jobs.json \\
    --dry-run

  python3 scripts/cml/create_scheduled_jobs.py --project your-cml-project --upsert
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import urllib.parse
from pathlib import Path
from typing import Any

_SCRIPT_DIR = Path(__file__).resolve().parent
if str(_SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(_SCRIPT_DIR))

from cml_v2_common import (
    body_with_environment_for_write,
    fetch_project,
    http_json,
    list_runtimes,
    project_uses_ml_runtime,
    project_engine_type,
    resolve_job_runtime_identifier,
    resolve_project_id,
    runtime_image_identifier,
    runtime_required_error,
    strip_host,
)


def _list_jobs(base: str, token: str, project_id: str, *, ca_cert: str | None) -> list[dict]:
    jobs: list[dict] = []
    page_token: str | None = None
    while True:
        params: dict[str, str] = {"pageSize": "50"}
        if page_token:
            params["pageToken"] = page_token
        url = f"{base}/api/v2/projects/{project_id}/jobs?{urllib.parse.urlencode(params)}"
        payload = http_json("GET", url, token, ca_cert=ca_cert)
        batch = payload.get("jobs") if isinstance(payload, dict) else None
        if batch:
            jobs.extend(batch)
        page_token = payload.get("nextPageToken") or payload.get("next_page_token")
        if not page_token:
            break
    return jobs


def _job_body(
    spec: dict[str, Any],
    defaults: dict[str, Any],
    *,
    runtime_identifier: str | None,
) -> dict[str, Any]:
    name = str(spec["name"])
    script = str(spec["script"])
    schedule = str(spec.get("schedule", "")).strip()
    env = {str(k): str(v) for k, v in (spec.get("environment") or {}).items()}

    body: dict[str, Any] = {
        "name": name,
        "script": script,
    }
    if schedule:
        body["schedule"] = schedule

    if runtime_identifier:
        body["runtimeIdentifier"] = runtime_identifier
        body["runtime_identifier"] = runtime_identifier
    else:
        body["kernel"] = str(spec.get("kernel") or defaults.get("kernel") or "python3")

    for api_key, manifest_key in (
        ("cpu", "cpu"),
        ("memory", "memory"),
        ("timeout", "timeout"),
        ("nvidiaGpu", "nvidia_gpu"),
    ):
        val = spec.get(manifest_key, defaults.get(manifest_key))
        if val is not None:
            body[api_key] = val

    # POST create: map; PATCH update: JSON string (see body_with_environment_for_write).
    if env:
        body["environment"] = env

    args = spec.get("arguments")
    if args:
        body["arguments"] = str(args)

    return body


def _create_job(
    base: str, token: str, project_id: str, body: dict[str, Any], *, ca_cert: str | None
) -> dict:
    url = f"{base}/api/v2/projects/{project_id}/jobs"
    payload = body_with_environment_for_write(body, update=False)
    return http_json("POST", url, token, payload, ca_cert=ca_cert)


def _update_job(
    base: str,
    token: str,
    project_id: str,
    job_id: str,
    body: dict[str, Any],
    *,
    ca_cert: str | None,
) -> dict:
    url = f"{base}/api/v2/projects/{project_id}/jobs/{job_id}"
    payload = body_with_environment_for_write(body, update=True)
    for method in ("PATCH", "PUT"):
        try:
            return http_json(method, url, token, payload, ca_cert=ca_cert)
        except RuntimeError as exc:
            if "HTTP 404" in str(exc) or "HTTP 405" in str(exc):
                continue
            raise
    raise RuntimeError(f"PATCH/PUT failed for job {job_id}")


def _print_runtimes(base: str, token: str, *, ca_cert: str | None) -> None:
    runtimes = list_runtimes(base, token, ca_cert=ca_cert)
    if not runtimes:
        print("No runtimes returned from GET /api/v2/runtimes")
        return
    print(f"{'imageIdentifier':<72} kernel")
    print("-" * 96)
    for rt in runtimes:
        rid = runtime_image_identifier(rt) or "?"
        kernel = rt.get("kernel") or "?"
        edition = rt.get("edition") or ""
        editor = rt.get("editor") or ""
        label = kernel
        if edition or editor:
            label = f"{kernel} ({edition}, {editor})".strip()
        print(f"{rid:<72} {label}")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cml-host", default=os.environ.get("CML_HOST", ""))
    parser.add_argument("--api-key", default=os.environ.get("CML_API_KEY", ""))
    parser.add_argument("--project", help="Project name")
    parser.add_argument("--project-id", help="Project UUID")
    parser.add_argument(
        "--manifest",
        type=Path,
        default=Path(__file__).resolve().parent / "triton-scheduled-jobs.json",
    )
    parser.add_argument(
        "--runtime-identifier",
        default=os.environ.get("CML_RUNTIME_IDENTIFIER", ""),
        help="ML Runtime image id (required for Runtime projects; do not set kernel)",
    )
    parser.add_argument(
        "--list-runtimes",
        action="store_true",
        help="Print GET /api/v2/runtimes and exit (pick imageIdentifier for --runtime-identifier)",
    )
    parser.add_argument(
        "--no-auto-runtime",
        action="store_true",
        help="Do not auto-pick a Python runtime on ML Runtime projects",
    )
    parser.add_argument(
        "--legacy-engine",
        action="store_true",
        help="Force kernel (legacy_engine) even if the project uses ML Runtimes",
    )
    parser.add_argument(
        "--upsert",
        action="store_true",
        help="Update existing jobs with the same name; otherwise only create missing",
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
    if not args.manifest.is_file():
        print(f"Missing manifest: {args.manifest}", file=sys.stderr)
        return 2

    manifest = json.loads(args.manifest.read_text(encoding="utf-8"))
    defaults = manifest.get("defaults") or {}
    specs = manifest.get("jobs") or []
    if not specs:
        print("No jobs in manifest", file=sys.stderr)
        return 2

    base = strip_host(args.cml_host)
    token = args.api_key.strip()
    ca = args.ca_cert.strip() or None
    runtime = args.runtime_identifier.strip() or None

    pid, pname = resolve_project_id(
        base, token, project_id=args.project_id, project_name=args.project, ca_cert=ca
    )

    if args.list_runtimes:
        print(f"Project: {pname} ({pid})")
        _print_runtimes(base, token, ca_cert=ca)
        return 0

    project = fetch_project(base, token, pid, ca_cert=ca)
    print(f"Project: {pname} ({pid})")
    print(f"Manifest: {args.manifest} ({len(specs)} jobs)")
    eng = project_engine_type(project)
    if eng:
        print(f"Project engine: {eng}")
    elif not args.legacy_engine:
        print("Project engine: (unset — site default, using ML Runtime / runtimeIdentifier)")

    uses_runtime = project_uses_ml_runtime(project) and not args.legacy_engine

    existing_by_name: dict[str, dict] = {}
    existing_list: list[dict] = []
    if args.upsert or uses_runtime:
        existing_list = _list_jobs(base, token, pid, ca_cert=ca)
        for j in existing_list:
            n = j.get("name")
            if n:
                existing_by_name[str(n)] = j

    if uses_runtime and not runtime:
        if args.no_auto_runtime:
            print(
                "ML Runtime project requires runtimeIdentifier. "
                "Pass --runtime-identifier, set CML_RUNTIME_IDENTIFIER, or omit --no-auto-runtime.",
                file=sys.stderr,
            )
            return 2
        runtime = resolve_job_runtime_identifier(
            base,
            token,
            explicit=None,
            manifest_defaults=defaults,
            existing_jobs=existing_list,
            ca_cert=ca,
        )
        if runtime:
            print(f"ML Runtime project: auto-selected runtimeIdentifier={runtime}")
        else:
            print(
                "ML Runtime project requires runtimeIdentifier. "
                "Run with --list-runtimes or pass --runtime-identifier / CML_RUNTIME_IDENTIFIER.",
                file=sys.stderr,
            )
            return 2

    for spec in specs:
        body = _job_body(spec, defaults, runtime_identifier=runtime)
        name = body["name"]
        print(f"\n— {name}")
        print(f"  script={body['script']} schedule={body.get('schedule', '(manual)')}")
        if body.get("environment"):
            print(f"  environment={body['environment']}")
        if args.dry_run:
            print("  dry-run (no API write)")
            continue

        try:
            if args.upsert and name in existing_by_name:
                jid = str(existing_by_name[name].get("id"))
                _update_job(base, token, pid, jid, body, ca_cert=ca)
                print(f"  updated job id={jid}")
            elif name in existing_by_name:
                print(
                    f"  skip — job exists (use --upsert to update), id={existing_by_name[name].get('id')}"
                )
            else:
                created = _create_job(base, token, pid, body, ca_cert=ca)
                print(f"  created job id={created.get('id', '?')}")
        except RuntimeError as exc:
            if not runtime and runtime_required_error(exc):
                runtime = resolve_job_runtime_identifier(
                    base,
                    token,
                    explicit=None,
                    manifest_defaults=defaults,
                    existing_jobs=existing_list,
                    ca_cert=ca,
                )
                if not runtime:
                    raise
                print(f"  retry with runtimeIdentifier={runtime}")
                body = _job_body(spec, defaults, runtime_identifier=runtime)
                if args.upsert and name in existing_by_name:
                    jid = str(existing_by_name[name].get("id"))
                    _update_job(base, token, pid, jid, body, ca_cert=ca)
                    print(f"  updated job id={jid}")
                else:
                    created = _create_job(base, token, pid, body, ca_cert=ca)
                    print(f"  created job id={created.get('id', '?')}")
            else:
                raise

    if args.dry_run:
        print("\nDry run complete.")
    else:
        print("\nOK — scheduled jobs applied.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())