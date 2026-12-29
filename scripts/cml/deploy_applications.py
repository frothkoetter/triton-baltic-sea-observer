#!/usr/bin/env python3
"""
Create or update Cloudera AI Applications via API v2 (triton-ui and peers).

Manifest: scripts/cml/triton-applications.json

Usage:
  export CML_HOST='https://ml-xxxx.cloudera.site'
  export CML_API_KEY='...'
  export CML_RUNTIME_IDENTIFIER='docker.repository.cloudera.com/...python3.13-standard:...'

  # Once per project (persists dist/ + node_modules for the Application engine):
  bash triton-ui/cdsw-build.sh

  python3 scripts/cml/deploy_applications.py --project triton --dry-run
  python3 scripts/cml/deploy_applications.py --project triton --upsert
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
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
    project_engine_type,
    project_uses_ml_runtime,
    resolve_job_runtime_identifier,
    resolve_project_id,
    strip_host,
)


def _get_field(obj: dict[str, Any], *keys: str) -> Any:
    for key in keys:
        if key in obj and obj[key] is not None:
            return obj[key]
    return None


def _status(obj: dict[str, Any]) -> str:
    return str(_get_field(obj, "status", "Status") or "").strip().lower()


def _list_applications(
    base: str, token: str, project_id: str, *, ca_cert: str | None
) -> list[dict[str, Any]]:
    apps: list[dict[str, Any]] = []
    page_token: str | None = None
    while True:
        params: dict[str, str] = {"pageSize": "50"}
        if page_token:
            params["pageToken"] = page_token
        url = f"{base}/api/v2/projects/{project_id}/applications?{urllib.parse.urlencode(params)}"
        payload = http_json("GET", url, token, ca_cert=ca_cert)
        batch = payload.get("applications") if isinstance(payload, dict) else None
        if batch:
            apps.extend(batch)
        page_token = payload.get("nextPageToken") or payload.get("next_page_token")
        if not page_token:
            break
    return apps


def _validate_app_spec(spec: dict[str, Any]) -> None:
    name = spec.get("name", "?")
    for key in ("name", "subdomain", "script"):
        if not str(spec.get(key) or "").strip():
            raise SystemExit(f"Application {name!r}: manifest must set {key!r}")


def _application_body(
    spec: dict[str, Any],
    defaults: dict[str, Any],
    *,
    runtime_identifier: str | None,
    include_name: bool,
) -> dict[str, Any]:
    _validate_app_spec(spec)
    body: dict[str, Any] = {
        "script": str(spec["script"]),
        "subdomain": str(spec["subdomain"]),
    }
    if include_name:
        body["name"] = str(spec["name"])
    desc = spec.get("description")
    if desc:
        body["description"] = str(desc)
    if runtime_identifier:
        body["runtimeIdentifier"] = runtime_identifier
        body["runtime_identifier"] = runtime_identifier
    else:
        kernel = spec.get("kernel") or defaults.get("kernel") or "python3"
        body["kernel"] = str(kernel)
    for api_camel, api_snake, key in (
        ("cpu", "cpu", "cpu"),
        ("memory", "memory", "memory"),
        ("nvidiaGpu", "nvidia_gpus", "nvidia_gpus"),
    ):
        val = spec.get(key, defaults.get(key))
        if val is None:
            continue
        if key == "nvidia_gpus" and int(val) == 0:
            continue
        body[api_camel] = val
        if api_camel != api_snake:
            body[api_snake] = val
    env = {str(k): str(v) for k, v in (spec.get("environment") or {}).items()}
    if env:
        body["environment"] = env
    if spec.get("bypass_authentication") is not None:
        body["bypassAuthentication"] = bool(spec["bypass_authentication"])
        body["bypass_authentication"] = bool(spec["bypass_authentication"])
    return body


def _create_application(
    base: str, token: str, project_id: str, body: dict[str, Any], *, ca_cert: str | None
) -> dict[str, Any]:
    url = f"{base}/api/v2/projects/{project_id}/applications"
    payload = body_with_environment_for_write(body, update=False)
    return http_json("POST", url, token, payload, ca_cert=ca_cert)


def _update_application(
    base: str,
    token: str,
    project_id: str,
    application_id: str,
    body: dict[str, Any],
    *,
    ca_cert: str | None,
) -> dict[str, Any]:
    url = f"{base}/api/v2/projects/{project_id}/applications/{application_id}"
    payload = body_with_environment_for_write(body, update=True)
    return http_json("PATCH", url, token, payload, ca_cert=ca_cert)


def _restart_application(
    base: str,
    token: str,
    project_id: str,
    application_id: str,
    *,
    ca_cert: str | None,
) -> dict[str, Any]:
    url = f"{base}/api/v2/projects/{project_id}/applications/{application_id}/restart"
    return http_json("POST", url, token, {}, ca_cert=ca_cert)


def _get_application(
    base: str,
    token: str,
    project_id: str,
    application_id: str,
    *,
    ca_cert: str | None,
) -> dict[str, Any]:
    url = f"{base}/api/v2/projects/{project_id}/applications/{application_id}"
    payload = http_json("GET", url, token, ca_cert=ca_cert)
    return payload if isinstance(payload, dict) else {}


def _wait_application(
    base: str,
    token: str,
    project_id: str,
    application_id: str,
    *,
    ca_cert: str | None,
    poll_seconds: int,
    timeout_seconds: int,
) -> dict[str, Any]:
    deadline = time.monotonic() + timeout_seconds
    ok = {"running", "deployed"}
    fail = {"failed", "stopped", "stop_requested", "stopped_requested"}
    app = _get_application(base, token, project_id, application_id, ca_cert=ca_cert)
    while _status(app) not in ok | fail:
        if time.monotonic() > deadline:
            raise TimeoutError(
                f"application {application_id} status={_status(app) or '?'} "
                f"after {timeout_seconds}s"
            )
        print(f"  status={_status(app) or '?'} — waiting {poll_seconds}s")
        time.sleep(poll_seconds)
        app = _get_application(base, token, project_id, application_id, ca_cert=ca_cert)
    if _status(app) in fail:
        raise RuntimeError(f"application {application_id} failed: status={_status(app)}")
    return app


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cml-host", default=os.environ.get("CML_HOST", ""))
    parser.add_argument("--api-key", default=os.environ.get("CML_API_KEY", ""))
    parser.add_argument("--project", help="Project name")
    parser.add_argument("--project-id", help="Project UUID")
    parser.add_argument(
        "--manifest",
        type=Path,
        default=Path(__file__).resolve().parent / "triton-applications.json",
    )
    parser.add_argument(
        "--runtime-identifier",
        default=os.environ.get("CML_RUNTIME_IDENTIFIER", ""),
        help="ML Runtime image id for applications",
    )
    parser.add_argument(
        "--only",
        action="append",
        metavar="NAME",
        help="Deploy only these application names (repeatable)",
    )
    parser.add_argument(
        "--upsert",
        action="store_true",
        help="Update existing application (same name) and restart; otherwise create only",
    )
    parser.add_argument(
        "--restart-only",
        action="store_true",
        help="With --upsert: only restart, do not PATCH spec",
    )
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--skip-wait", action="store_true")
    parser.add_argument("--legacy-engine", action="store_true")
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
    specs = manifest.get("applications") or []
    if args.only:
        want = {n.lower() for n in args.only}
        specs = [s for s in specs if str(s.get("name", "")).lower() in want]
    if not specs:
        print("No applications in manifest", file=sys.stderr)
        return 2

    base = strip_host(args.cml_host)
    token = args.api_key.strip()
    ca = args.ca_cert.strip() or None
    runtime = args.runtime_identifier.strip() or None

    pid, pname = resolve_project_id(
        base, token, project_id=args.project_id, project_name=args.project, ca_cert=ca
    )
    project = fetch_project(base, token, pid, ca_cert=ca)
    print(f"Project: {pname} ({pid})")
    eng = project_engine_type(project)
    if eng:
        print(f"Project engine: {eng}")

    uses_runtime = project_uses_ml_runtime(project) and not args.legacy_engine
    if uses_runtime and not runtime:
        runtime = resolve_job_runtime_identifier(
            base,
            token,
            explicit=None,
            manifest_defaults=defaults,
            existing_jobs=[],
            ca_cert=ca,
        )
        if runtime:
            print(f"ML Runtime: using runtimeIdentifier={runtime}")
        else:
            print("Set CML_RUNTIME_IDENTIFIER or pass --runtime-identifier", file=sys.stderr)
            return 2

    existing = _list_applications(base, token, pid, ca_cert=ca)
    by_name = {str(a.get("name")): a for a in existing if a.get("name")}

    poll = int(defaults.get("status_poll_seconds") or 15)
    timeout = int(defaults.get("status_timeout_seconds") or 3600)

    for spec in specs:
        name = str(spec["name"])
        print(f"\n— {name}")
        print(f"  script={spec['script']} subdomain={spec['subdomain']}")

        create_body = _application_body(
            spec, defaults, runtime_identifier=runtime if uses_runtime else None, include_name=True
        )
        update_body = _application_body(
            spec, defaults, runtime_identifier=runtime if uses_runtime else None, include_name=False
        )

        if args.dry_run:
            print(f"  dry-run create {json.dumps(create_body, ensure_ascii=False)}")
            continue

        app_id: str | None = None
        if args.upsert and name in by_name:
            app_id = str(_get_field(by_name[name], "id", "Id"))
            print(f"  application exists id={app_id}")
            if not args.restart_only:
                _update_application(base, token, pid, app_id, update_body, ca_cert=ca)
                print("  patched application")
            _restart_application(base, token, pid, app_id, ca_cert=ca)
            print("  restart requested")
        elif name in by_name:
            print(f"  skip — exists (use --upsert), id={by_name[name].get('id')}")
            continue
        else:
            created = _create_application(base, token, pid, create_body, ca_cert=ca)
            app_id = str(_get_field(created, "id", "Id") or "?")
            print(f"  created application id={app_id} status={_status(created) or '?'}")

        if args.skip_wait or not app_id:
            continue

        app = _wait_application(
            base, token, pid, app_id, ca_cert=ca, poll_seconds=poll, timeout_seconds=timeout
        )
        url = _get_field(app, "url", "applicationUrl", "application_url")
        if url:
            print(f"  running url={url}")
        else:
            print(f"  running status={_status(app)} (subdomain={spec['subdomain']})")

    if args.dry_run:
        print("\nDry run complete.")
    else:
        print("\nOK — application(s) applied.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())