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
        with urllib.request.urlopen(req, context=ctx, timeout=120) as resp:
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
    """Job/project environment maps are JSON strings in API v2."""
    return json.dumps(env, ensure_ascii=False)