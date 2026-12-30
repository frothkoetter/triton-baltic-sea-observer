"""Shared Cloudera AI (CML) API v2 helpers for scripts/cml/*.py."""

from __future__ import annotations

import json
import ssl
import urllib.error
import urllib.parse
import urllib.request
from typing import Any


def strip_host(host: str) -> str:
    host = host.strip().rstrip("/")
    if not host.startswith("http"):
        host = "https://" + host
    return host


def http_json(
    method: str,
    url: str,
    token: str,
    body: dict[str, Any] | None = None,
    *,
    ca_cert: str | None = None,
    timeout: int = 120,
) -> Any:
    data = json.dumps(body).encode("utf-8") if body is not None else None
    req = urllib.request.Request(
        url,
        data=data,
        method=method,
        headers={
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
            "Accept": "application/json",
        },
    )
    ctx = ssl.create_default_context()
    if ca_cert:
        ctx.load_verify_locations(ca_cert)
    try:
        with urllib.request.urlopen(req, context=ctx, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8")
            return json.loads(raw) if raw else None
    except urllib.error.HTTPError as exc:
        detail = exc.read().decode("utf-8", errors="replace")
        raise RuntimeError(f"{method} {url} → HTTP {exc.code}: {detail}") from exc


def project_search_filter(name: str) -> str:
    return json.dumps({"name": name})


def list_projects(
    base: str,
    token: str,
    *,
    search_filter_json: str | None = None,
    ca_cert: str | None,
) -> list[dict]:
    projects: list[dict] = []
    page_token: str | None = None
    while True:
        params: dict[str, str] = {"pageSize": "50"}
        if search_filter_json:
            params["searchFilter"] = search_filter_json
        if page_token:
            params["pageToken"] = page_token
        url = f"{base}/api/v2/projects?{urllib.parse.urlencode(params)}"
        payload = http_json("GET", url, token, ca_cert=ca_cert)
        batch = payload.get("projects") if isinstance(payload, dict) else None
        if batch:
            projects.extend(batch)
        page_token = payload.get("nextPageToken") or payload.get("next_page_token")
        if not page_token:
            break
    return projects


def resolve_project_id(
    base: str,
    token: str,
    *,
    project_id: str | None,
    project_name: str | None,
    ca_cert: str | None,
) -> tuple[str, str]:
    if project_id:
        p = http_json("GET", f"{base}/api/v2/projects/{project_id}", token, ca_cert=ca_cert)
        name = p.get("name") or project_id
        return project_id, str(name)

    if not project_name:
        raise SystemExit("Provide --project-id or --project")

    want = project_name.lower()
    hits = list_projects(
        base,
        token,
        search_filter_json=project_search_filter(project_name),
        ca_cert=ca_cert,
    )
    exact = [p for p in hits if (p.get("name") or "").lower() == want]
    if len(exact) == 1:
        return str(exact[0]["id"]), str(exact[0]["name"])
    if len(exact) > 1:
        raise SystemExit(f"Multiple projects named {project_name!r}")

    if not exact and hits:
        exact = [p for p in hits if (p.get("name") or "").lower() == want]

    if not exact:
        all_proj = list_projects(base, token, search_filter_json=None, ca_cert=ca_cert)
        exact = [p for p in all_proj if (p.get("name") or "").lower() == want]

    if len(exact) == 1:
        return str(exact[0]["id"]), str(exact[0]["name"])
    if not exact:
        raise SystemExit(f"No project named {project_name!r}. Use --project-id from the UI.")
    names = ", ".join(sorted({p.get("name", "?") for p in exact}))
    raise SystemExit(f"Ambiguous name {project_name!r}: {names}. Use --project-id.")


def env_for_api(env: dict[str, str]) -> str:
    """Project/application PATCH: environment is a JSON string in API v2."""
    return json.dumps(env, ensure_ascii=False)


def body_with_environment_for_write(
    body: dict[str, Any],
    *,
    update: bool,
) -> dict[str, Any]:
    """
    Jobs (and some Applications): POST create expects environment as a map;
    PATCH update expects the same map JSON-encoded as a string.
    """
    out = dict(body)
    env = out.get("environment")
    if env is None:
        return out
    if update:
        if isinstance(env, dict):
            out["environment"] = env_for_api(env)
        return out
    if isinstance(env, str):
        try:
            parsed = json.loads(env)
            if isinstance(parsed, dict):
                out["environment"] = {str(k): str(v) for k, v in parsed.items()}
        except json.JSONDecodeError:
            pass
    return out


def fetch_project(
    base: str,
    token: str,
    project_id: str,
    *,
    ca_cert: str | None,
) -> dict[str, Any]:
    payload = http_json("GET", f"{base}/api/v2/projects/{project_id}", token, ca_cert=ca_cert)
    return payload if isinstance(payload, dict) else {}


def project_engine_type(project: dict[str, Any]) -> str | None:
    for key in ("defaultProjectEngineType", "default_project_engine_type"):
        val = project.get(key)
        if val is not None and str(val).strip():
            return str(val).strip().lower()
    return None


def project_uses_ml_runtime(project: dict[str, Any]) -> bool:
    """True when jobs must use runtimeIdentifier instead of kernel."""
    eng = project_engine_type(project)
    if eng == "legacy_engine":
        return False
    if eng in {"ml_runtime", "mlruntime", "runtime"}:
        return True
    # Unset inherits site default (ml_runtime on current Cloudera AI workbenches).
    return True


def runtime_required_error(exc: BaseException) -> bool:
    return "runtime ID must be specified" in str(exc)


def list_runtimes(
    base: str,
    token: str,
    *,
    search_filter: dict[str, str] | None = None,
    ca_cert: str | None,
) -> list[dict[str, Any]]:
    runtimes: list[dict[str, Any]] = []
    page_token: str | None = None
    while True:
        params: dict[str, str] = {"pageSize": "50"}
        if search_filter:
            params["searchFilter"] = json.dumps(search_filter, ensure_ascii=False)
        if page_token:
            params["pageToken"] = page_token
        url = f"{base}/api/v2/runtimes?{urllib.parse.urlencode(params)}"
        payload = http_json("GET", url, token, ca_cert=ca_cert)
        batch = payload.get("runtimes") if isinstance(payload, dict) else None
        if batch:
            runtimes.extend(batch)
        page_token = payload.get("nextPageToken") or payload.get("next_page_token")
        if not page_token:
            break
    return runtimes


def runtime_image_identifier(runtime: dict[str, Any]) -> str | None:
    for key in ("imageIdentifier", "image_identifier"):
        val = runtime.get(key)
        if val:
            return str(val)
    return None


def pick_python_runtime_identifier(
    base: str,
    token: str,
    *,
    ca_cert: str | None,
) -> str | None:
    """Pick a Workbench Standard Python runtime (newest minor first)."""
    search_candidates: list[dict[str, str]] = [
        {"kernel": "Python 3.13", "edition": "Standard", "editor": "Workbench"},
        {"kernel": "Python 3.12", "edition": "Standard", "editor": "Workbench"},
        {"kernel": "Python 3.11", "edition": "Standard", "editor": "Workbench"},
        {"kernel": "Python 3.10", "edition": "Standard", "editor": "Workbench"},
    ]
    for search_filter in search_candidates:
        for rt in list_runtimes(base, token, search_filter=search_filter, ca_cert=ca_cert):
            rid = runtime_image_identifier(rt)
            if rid:
                return rid
    for rt in list_runtimes(base, token, ca_cert=ca_cert):
        kernel = str(rt.get("kernel") or "").lower()
        if "python" not in kernel:
            continue
        rid = runtime_image_identifier(rt)
        if rid:
            return rid
    return None


def resolve_job_runtime_identifier(
    base: str,
    token: str,
    *,
    explicit: str | None,
    manifest_defaults: dict[str, Any],
    existing_jobs: list[dict[str, Any]],
    ca_cert: str | None,
) -> str | None:
    if explicit:
        return explicit
    for key in ("runtime_identifier", "runtimeIdentifier"):
        val = manifest_defaults.get(key)
        if val:
            return str(val)
    for job in existing_jobs:
        rid = job.get("runtimeIdentifier") or job.get("runtime_identifier")
        if rid:
            return str(rid)
    return pick_python_runtime_identifier(base, token, ca_cert=ca_cert)