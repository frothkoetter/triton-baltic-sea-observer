#!/usr/bin/env python3
"""
Create Cloudera AI model builds and deployments via API v2.

Flow per model (same as UI): CreateModel (once) → CreateModelBuild → wait →
CreateModelDeployment → wait.

Manifest: scripts/cml/triton-model-deployments.json

Usage:
  export CML_HOST='https://ml-xxxx.cloudera.site'
  export CML_API_KEY='...'

  # Both classify_vessel + predict_das_object (build + deploy)
  python3 scripts/cml/deploy_models.py --project triton

  # One model
  python3 scripts/cml/deploy_models.py --project triton --only classify_vessel

  # Pin runtime (ML Runtime projects — same image as Project → Runtime)
  export CML_RUNTIME_IDENTIFIER='docker.repository.cloudera.com/...python3.13-standard:2026.08.3-b4'
  python3 scripts/cml/deploy_models.py --project triton

Before first deploy on CML, ensure artifacts exist:
  cd cai-workbench/lidar-vessel-classifier && bash cdsw-build.sh
  cd cai-workbench/das-cable-classifier && bash cdsw-build.sh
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
    env_for_api,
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


def _list_models(
    base: str, token: str, project_id: str, *, ca_cert: str | None
) -> list[dict[str, Any]]:
    models: list[dict[str, Any]] = []
    page_token: str | None = None
    while True:
        params: dict[str, str] = {"pageSize": "50"}
        if page_token:
            params["pageToken"] = page_token
        url = f"{base}/api/v2/projects/{project_id}/models?{urllib.parse.urlencode(params)}"
        payload = http_json("GET", url, token, ca_cert=ca_cert)
        batch = payload.get("models") if isinstance(payload, dict) else None
        if batch:
            models.extend(batch)
        page_token = payload.get("nextPageToken") or payload.get("next_page_token")
        if not page_token:
            break
    return models


def _try_delete_model(
    base: str,
    token: str,
    project_id: str,
    model_id: str,
    *,
    ca_cert: str | None,
) -> str:
    """Return 'deleted', 'not_implemented', or 'missing'. Raise on other errors."""
    url = f"{base}/api/v2/projects/{project_id}/models/{model_id}"
    try:
        http_json("DELETE", url, token, ca_cert=ca_cert)
        return "deleted"
    except RuntimeError as exc:
        msg = str(exc)
        if "HTTP 501" in msg:
            return "not_implemented"
        if "HTTP 404" in msg:
            return "missing"
        raise


def _allocate_alt_model_name(base_name: str, existing_by_name: dict[str, dict]) -> str:
    for n in range(2, 50):
        candidate = f"{base_name}_v{n}"
        if candidate not in existing_by_name:
            return candidate
    raise RuntimeError(f"No free alternate name for {base_name!r} (_v2 … _v49 taken)")


def _api_model_missing(msg: str) -> bool:
    lower = msg.lower().replace("_", "")
    return "buildmodelnotfound" in lower or "modelnotfound" in lower


def _ensure_model(
    base: str,
    token: str,
    project_id: str,
    spec: dict[str, Any],
    existing_by_name: dict[str, dict],
    *,
    ca_cert: str | None,
    dry_run: bool,
    register_name: str | None = None,
) -> str:
    name = (register_name or str(spec["name"])).strip()
    if name in existing_by_name:
        mid = str(_get_field(existing_by_name[name], "id", "Id"))
        print(f"  model exists id={mid}")
        return mid
    body: dict[str, Any] = {"name": name}
    desc = spec.get("description")
    if desc:
        body["description"] = str(desc)
    if dry_run:
        print(f"  dry-run create model {name!r}")
        return "dry-run-model-id"
    url = f"{base}/api/v2/projects/{project_id}/models"
    created = http_json("POST", url, token, body, ca_cert=ca_cert)
    mid = str(_get_field(created, "id", "Id") or "?")
    print(f"  created model id={mid}")
    existing_by_name[name] = created if isinstance(created, dict) else {"id": mid, "name": name}
    return mid


def _path_under_model_root(path: str, model_root: str) -> str:
    """API file_path / build_script_path are relative to model_root_dir when set."""
    path = path.strip().replace("\\", "/")
    root = model_root.strip().rstrip("/")
    if path == root:
        return "."
    prefix = f"{root}/"
    if path.startswith(prefix):
        return path[len(prefix) :]
    return path


def _validate_model_spec(spec: dict[str, Any]) -> None:
    name = spec.get("name", "?")
    for key in ("name", "file_path", "function_name", "model_root_dir", "build_script_path"):
        if not str(spec.get(key) or "").strip():
            raise SystemExit(
                f"Model {name!r}: manifest must set {key!r} "
                "(model_root_dir is required — repo-root /home/cdsw breaks imports and build context)."
            )


def _build_body(
    spec: dict[str, Any],
    defaults: dict[str, Any],
    *,
    runtime_identifier: str | None,
) -> dict[str, Any]:
    _validate_model_spec(spec)
    model_root = str(spec["model_root_dir"]).strip().rstrip("/")
    file_path = _path_under_model_root(str(spec["file_path"]), model_root)
    build_script = _path_under_model_root(str(spec["build_script_path"]), model_root)
    function_name = str(spec["function_name"])
    body: dict[str, Any] = {
        "filePath": file_path,
        "file_path": file_path,
        "functionName": function_name,
        "function_name": function_name,
        "comment": str(spec.get("comment") or defaults.get("build_comment") or "deploy_models.py"),
        "modelRootDir": model_root,
        "model_root_dir": model_root,
        "buildScriptPath": build_script,
        "build_script_path": build_script,
    }
    if runtime_identifier:
        body["runtimeIdentifier"] = runtime_identifier
        body["runtime_identifier"] = runtime_identifier
    else:
        kernel = spec.get("kernel") or defaults.get("kernel") or "python3"
        body["kernel"] = str(kernel)
    return body


def _create_build(
    base: str,
    token: str,
    project_id: str,
    model_id: str,
    body: dict[str, Any],
    *,
    ca_cert: str | None,
) -> dict[str, Any]:
    url = f"{base}/api/v2/projects/{project_id}/models/{model_id}/builds"
    try:
        return http_json("POST", url, token, body, ca_cert=ca_cert)
    except RuntimeError as exc:
        if _api_model_missing(str(exc)):
            raise RuntimeError(
                f"{exc}\n"
                "  The v2 API lists this model id, but the workbench has no model record "
                "(buildModelNotFound). Re-run with --recreate-model to delete the stale entry "
                "and create a fresh model, then build+deploy."
            ) from exc
        raise


def _get_build(
    base: str,
    token: str,
    project_id: str,
    model_id: str,
    build_id: str,
    *,
    ca_cert: str | None,
) -> dict[str, Any]:
    url = f"{base}/api/v2/projects/{project_id}/models/{model_id}/builds/{build_id}"
    payload = http_json("GET", url, token, ca_cert=ca_cert)
    return payload if isinstance(payload, dict) else {}


def _wait_build(
    base: str,
    token: str,
    project_id: str,
    model_id: str,
    build_id: str,
    *,
    ca_cert: str | None,
    poll_seconds: int,
    timeout_seconds: int,
) -> dict[str, Any]:
    deadline = time.monotonic() + timeout_seconds
    ok = {"built", "succeeded"}
    fail = {"build failed", "failed", "timedout", "timed out"}
    build = _get_build(base, token, project_id, model_id, build_id, ca_cert=ca_cert)
    while _status(build) not in ok | fail:
        if time.monotonic() > deadline:
            raise TimeoutError(f"model build {build_id} not finished after {timeout_seconds}s")
        print(f"  build status={_status(build) or '?'} — waiting {poll_seconds}s")
        time.sleep(poll_seconds)
        build = _get_build(base, token, project_id, model_id, build_id, ca_cert=ca_cert)
    if _status(build) in fail:
        raise RuntimeError(f"model build {build_id} failed: status={_status(build)}")
    return build


def _deployment_body(spec: dict[str, Any], defaults: dict[str, Any]) -> dict[str, Any]:
    body: dict[str, Any] = {}
    for api_camel, api_snake, key in (
        ("cpu", "cpu", "cpu"),
        ("memory", "memory", "memory"),
        ("nvidiaGpus", "nvidia_gpus", "nvidia_gpus"),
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
        body["environment"] = env_for_api(env)
    return body


def _list_model_builds(
    base: str,
    token: str,
    project_id: str,
    model_id: str,
    *,
    ca_cert: str | None,
) -> list[dict[str, Any]]:
    builds: list[dict[str, Any]] = []
    page_token: str | None = None
    while True:
        params: dict[str, str] = {"pageSize": "50", "sort": "-created_at"}
        if page_token:
            params["pageToken"] = page_token
        url = (
            f"{base}/api/v2/projects/{project_id}/models/{model_id}/builds?"
            f"{urllib.parse.urlencode(params)}"
        )
        payload = http_json("GET", url, token, ca_cert=ca_cert)
        batch = payload.get("builds") if isinstance(payload, dict) else None
        if batch:
            builds.extend(batch)
        page_token = payload.get("nextPageToken") or payload.get("next_page_token")
        if not page_token:
            break
    return builds


def _list_deployments_for_build(
    base: str,
    token: str,
    project_id: str,
    model_id: str,
    build_id: str,
    *,
    ca_cert: str | None,
) -> list[dict[str, Any]]:
    deployments: list[dict[str, Any]] = []
    page_token: str | None = None
    while True:
        params: dict[str, str] = {"pageSize": "50"}
        if page_token:
            params["pageToken"] = page_token
        url = (
            f"{base}/api/v2/projects/{project_id}/models/{model_id}/builds/{build_id}/deployments?"
            f"{urllib.parse.urlencode(params)}"
        )
        payload = http_json("GET", url, token, ca_cert=ca_cert)
        batch = payload.get("deployments") if isinstance(payload, dict) else None
        if batch:
            deployments.extend(batch)
        page_token = payload.get("nextPageToken") or payload.get("next_page_token")
        if not page_token:
            break
    return deployments


def _pick_built_build_id(
    builds: list[dict[str, Any]], *, explicit: str | None
) -> str | None:
    if explicit:
        return explicit
    ok = {"built", "succeeded"}
    for b in builds:
        if _status(b) in ok:
            return str(_get_field(b, "id", "Id"))
    return None


def _deploy_post_error_kind(msg: str) -> str:
    lower = msg.lower()
    if "deploymodelnotfound" in lower.replace("_", ""):
        return "build_not_deployable"
    if "deadline exceeded" in lower:
        return "transient_timeout"
    return "other"


def _find_deployment_on_model(
    base: str,
    token: str,
    project_id: str,
    model_id: str,
    *,
    ca_cert: str | None,
    builds: list[dict[str, Any]] | None = None,
) -> tuple[dict[str, Any], str] | None:
    """Return (deployment, build_id) for an in-flight or live deployment, if any."""
    active = {"deploying", "deployed", "scheduled", "starting"}
    if builds is None:
        builds = _list_model_builds(base, token, project_id, model_id, ca_cert=ca_cert)
    for b in builds:
        bid = str(_get_field(b, "id", "Id") or "")
        if not bid:
            continue
        for dep in _list_deployments_for_build(
            base, token, project_id, model_id, bid, ca_cert=ca_cert
        ):
            if _status(dep) in active:
                return dep, bid
    return None


def _create_deployment(
    base: str,
    token: str,
    project_id: str,
    model_id: str,
    build_id: str,
    body: dict[str, Any],
    *,
    ca_cert: str | None,
    retries: int = 3,
) -> dict[str, Any]:
    url = (
        f"{base}/api/v2/projects/{project_id}/models/{model_id}/builds/{build_id}/deployments"
    )
    last_exc: RuntimeError | None = None
    for attempt in range(max(1, retries)):
        try:
            return http_json("POST", url, token, body or {}, ca_cert=ca_cert, timeout=300)
        except RuntimeError as exc:
            last_exc = exc
            msg = str(exc)
            kind = _deploy_post_error_kind(msg)
            existing = _list_deployments_for_build(
                base, token, project_id, model_id, build_id, ca_cert=ca_cert
            )
            if existing:
                print("  deployment already exists after API error — reusing")
                return existing[0]
            elsewhere = _find_deployment_on_model(
                base, token, project_id, model_id, ca_cert=ca_cert
            )
            if elsewhere:
                dep, other_build = elsewhere
                dep_id = str(_get_field(dep, "id", "Id") or "?")
                print(
                    f"  deployment found on build {other_build} "
                    f"(id={dep_id} status={_status(dep) or '?'}) — reusing"
                )
                return dep
            if kind == "build_not_deployable":
                raise RuntimeError(
                    f"{msg}\n"
                    "  Workbench reports deployModelNotFound for this build — common after "
                    "a timed-out deploy attempt. Do not retry --deploy-only on the same build-id.\n"
                    "  Next: check the model in the UI for a deploying replica; "
                    "if none, run a full build+deploy (omit --deploy-only and --build-id)."
                ) from exc
            transient = kind == "transient_timeout" and "HTTP 500" in msg
            if not transient or attempt >= retries - 1:
                raise
            wait = 45 * (attempt + 1)
            print(
                f"  deploy API overloaded (server timeout) — retry in {wait}s "
                f"({attempt + 2}/{retries})"
            )
            time.sleep(wait)
    assert last_exc is not None
    raise last_exc


def _get_deployment(
    base: str,
    token: str,
    project_id: str,
    model_id: str,
    build_id: str,
    deployment_id: str,
    *,
    ca_cert: str | None,
) -> dict[str, Any]:
    url = (
        f"{base}/api/v2/projects/{project_id}/models/{model_id}/builds/{build_id}"
        f"/deployments/{deployment_id}"
    )
    payload = http_json("GET", url, token, ca_cert=ca_cert)
    return payload if isinstance(payload, dict) else {}


def _wait_deployment(
    base: str,
    token: str,
    project_id: str,
    model_id: str,
    build_id: str,
    deployment_id: str,
    *,
    ca_cert: str | None,
    poll_seconds: int,
    timeout_seconds: int,
) -> dict[str, Any]:
    deadline = time.monotonic() + timeout_seconds
    ok = {"deployed"}
    fail = {"failed", "stopped"}
    dep = _get_deployment(
        base, token, project_id, model_id, build_id, deployment_id, ca_cert=ca_cert
    )
    while _status(dep) not in ok | fail:
        if time.monotonic() > deadline:
            raise TimeoutError(f"deployment {deployment_id} not finished after {timeout_seconds}s")
        print(f"  deploy status={_status(dep) or '?'} — waiting {poll_seconds}s")
        time.sleep(poll_seconds)
        dep = _get_deployment(
            base, token, project_id, model_id, build_id, deployment_id, ca_cert=ca_cert
        )
    if _status(dep) != "deployed":
        raise RuntimeError(f"deployment {deployment_id} failed: status={_status(dep)}")
    return dep


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cml-host", default=os.environ.get("CML_HOST", ""))
    parser.add_argument("--api-key", default=os.environ.get("CML_API_KEY", ""))
    parser.add_argument("--project", help="Project name")
    parser.add_argument("--project-id", help="Project UUID")
    parser.add_argument(
        "--manifest",
        type=Path,
        default=Path(__file__).resolve().parent / "triton-model-deployments.json",
    )
    parser.add_argument(
        "--runtime-identifier",
        default=os.environ.get("CML_RUNTIME_IDENTIFIER", ""),
        help="ML Runtime image id for model builds",
    )
    parser.add_argument(
        "--only",
        action="append",
        metavar="NAME",
        help="Deploy only these model names (repeatable)",
    )
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--skip-wait", action="store_true", help="Do not poll build/deploy status")
    parser.add_argument(
        "--build-only",
        action="store_true",
        help="Stop after model build succeeds (skip deployment POST)",
    )
    parser.add_argument(
        "--deploy-only",
        action="store_true",
        help="Deploy an existing build (use --build-id or latest built)",
    )
    parser.add_argument("--build-id", help="Model build UUID for --deploy-only")
    parser.add_argument(
        "--recreate-model",
        action="store_true",
        help="Delete existing model by name and register a new one before build (fixes buildModelNotFound)",
    )
    parser.add_argument(
        "--register-as",
        metavar="NAME",
        help="CML model name to create when --recreate-model cannot DELETE (HTTP 501); default: <name>_v2, _v3, …",
    )
    parser.add_argument("--legacy-engine", action="store_true", help="Use kernel=python3 on builds")
    parser.add_argument("--ca-cert", default=os.environ.get("CML_CA_CERT", ""))
    args = parser.parse_args()
    if args.recreate_model and args.deploy_only:
        print("--recreate-model cannot be used with --deploy-only", file=sys.stderr)
        return 2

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
    specs = manifest.get("models") or []
    if args.only:
        want = {n.lower() for n in args.only}
        specs = [s for s in specs if str(s.get("name", "")).lower() in want]
    if not specs:
        print("No models to deploy", file=sys.stderr)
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
            print(
                "Set CML_RUNTIME_IDENTIFIER or pass --runtime-identifier "
                "(Project → Runtime image).",
                file=sys.stderr,
            )
            return 2

    existing_by_name = {str(m.get("name")): m for m in _list_models(base, token, pid, ca_cert=ca)}

    build_poll = int(defaults.get("build_poll_seconds") or 15)
    build_timeout = int(defaults.get("build_timeout_seconds") or 3600)
    deploy_poll = int(defaults.get("deploy_poll_seconds") or 15)
    deploy_timeout = int(defaults.get("deploy_timeout_seconds") or 1800)

    for spec in specs:
        name = str(spec["name"])
        print(f"\n— {name}")
        print(f"  file={spec['file_path']} function={spec['function_name']}")
        build_req_preview = _build_body(
            spec, defaults, runtime_identifier=runtime if uses_runtime else None
        )
        print(f"  model_root_dir={build_req_preview.get('modelRootDir')}")
        print(
            f"  api file_path={build_req_preview.get('filePath')} "
            f"build_script_path={build_req_preview.get('buildScriptPath')}"
        )

        register_name: str | None = None
        if args.recreate_model and not args.deploy_only:
            if name in existing_by_name:
                old_id = str(_get_field(existing_by_name[name], "id", "Id"))
                print(f"  --recreate-model: deleting {name!r} id={old_id}")
                if not args.dry_run:
                    outcome = _try_delete_model(base, token, pid, old_id, ca_cert=ca)
                    if outcome in ("deleted", "missing"):
                        existing_by_name.pop(name, None)
                    elif outcome == "not_implemented":
                        register_name = (args.register_as or "").strip() or _allocate_alt_model_name(
                            name, existing_by_name
                        )
                        print(
                            "  DELETE model not supported on this workbench (HTTP 501) — "
                            f"will register a new model as {register_name!r}. "
                            f"Remove orphan {name!r} in the UI when convenient."
                        )
                else:
                    register_name = args.register_as or f"{name}_v2"

        if args.deploy_only:
            if name not in existing_by_name:
                print(f"  skip — no model {name!r} (create a build first)", file=sys.stderr)
                continue
            model_id = str(_get_field(existing_by_name[name], "id", "Id"))
        else:
            model_id = _ensure_model(
                base,
                token,
                pid,
                spec,
                existing_by_name,
                ca_cert=ca,
                dry_run=args.dry_run,
                register_name=register_name,
            )
            if register_name:
                print(f"  using CML model name {register_name!r} (manifest entry {name!r})")
        build_req = _build_body(spec, defaults, runtime_identifier=runtime if uses_runtime else None)
        if args.dry_run:
            print(f"  dry-run build {json.dumps(build_req, ensure_ascii=False)}")
            print(f"  dry-run deploy cpu={defaults.get('cpu')} memory={defaults.get('memory')}")
            continue

        build_id: str | None = None
        if args.deploy_only:
            builds = _list_model_builds(base, token, pid, model_id, ca_cert=ca)
            build_id = _pick_built_build_id(builds, explicit=args.build_id)
            if not build_id:
                print("  no built model build found — pass --build-id", file=sys.stderr)
                return 2
            build = _get_build(base, token, pid, model_id, build_id, ca_cert=ca)
            print(
                f"  deploy-only build id={build_id} status={_status(build) or '?'}"
            )
            found = _find_deployment_on_model(
                base, token, pid, model_id, ca_cert=ca, builds=builds
            )
            if found:
                dep, dep_build = found
                dep_id = str(_get_field(dep, "id", "Id") or "?")
                print(
                    f"  existing deployment id={dep_id} on build {dep_build} "
                    f"status={_status(dep) or '?'}"
                )
                wait_build = dep_build
                if not args.skip_wait:
                    dep = _wait_deployment(
                        base,
                        token,
                        pid,
                        model_id,
                        wait_build,
                        dep_id,
                        ca_cert=ca,
                        poll_seconds=deploy_poll,
                        timeout_seconds=deploy_timeout,
                    )
                    url = _get_field(dep, "url", "modelUrl", "model_url")
                    if url:
                        print(f"  deployed url={url}")
                    else:
                        print(f"  deployed status={_status(dep)}")
                continue
        else:
            build = _create_build(base, token, pid, model_id, build_req, ca_cert=ca)
            build_id = str(_get_field(build, "id", "Id") or "?")
            print(f"  started build id={build_id} status={_status(build) or '?'}")

            if not args.skip_wait:
                build = _wait_build(
                    base,
                    token,
                    pid,
                    model_id,
                    build_id,
                    ca_cert=ca,
                    poll_seconds=build_poll,
                    timeout_seconds=build_timeout,
                )
                print(f"  build finished status={_status(build)}")

        if args.build_only:
            print("  build-only — skip deployment")
            continue

        dep_body = _deployment_body(spec, defaults)
        dep = _create_deployment(base, token, pid, model_id, build_id, dep_body, ca_cert=ca)
        dep_id = str(_get_field(dep, "id", "Id") or "?")
        print(f"  started deployment id={dep_id} status={_status(dep) or '?'}")

        if not args.skip_wait:
            dep = _wait_deployment(
                base,
                token,
                pid,
                model_id,
                build_id,
                dep_id,
                ca_cert=ca,
                poll_seconds=deploy_poll,
                timeout_seconds=deploy_timeout,
            )
            url = _get_field(dep, "url", "modelUrl", "model_url")
            if url:
                print(f"  deployed url={url}")
            else:
                print(f"  deployed status={_status(dep)}")

    if args.dry_run:
        print("\nDry run complete.")
    else:
        print("\nOK — model build(s) and deployment(s) submitted.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())