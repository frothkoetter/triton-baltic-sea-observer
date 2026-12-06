"""Resolve CDW Trino HTTP endpoint (host, port, statement path) from env."""

from __future__ import annotations

import base64
import os
import re
import ssl
from typing import List, Tuple
from urllib.error import HTTPError, URLError
from urllib.parse import urlparse
from urllib.request import Request, urlopen


def normalize_trino_coordinator_host(host: str) -> str:
    """DW overview host ``cdw-triton.*`` is not the Trino coordinator (``triton-trino.*``)."""
    if re.match(r"^cdw-triton\.", host, re.I):
        return re.sub(r"^cdw-triton\.", "triton-trino.", host, count=1, flags=re.I)
    return host


_JDBC_TRINO_RE = re.compile(
    r"^jdbc:trino://([^:/?#]+)(?::(\d+))?(?:/([^/?#]+))?(?:/([^/?#]+))?",
    re.IGNORECASE,
)


def parse_jdbc_trino_url(url: str) -> Tuple[str, str | None, str | None, str | None]:
    """Return (host, port, catalog, schema) from a Trino JDBC URL."""
    m = _JDBC_TRINO_RE.match(url.strip())
    if not m:
        raise ValueError(f"Invalid Trino JDBC URL: {url}")
    host, port, catalog, schema = m.groups()
    return normalize_trino_coordinator_host(host), port, catalog, schema


def _apply_jdbc_fields(host: str, port: str | None, catalog: str | None, schema: str | None) -> None:
    os.environ["TRINO_HOST"] = host
    if port:
        os.environ.setdefault("TRINO_PORT", port)
    if catalog:
        os.environ.setdefault("TRINO_CATALOG", catalog)
    if schema:
        os.environ.setdefault("TRINO_SCHEMA", schema)


def apply_jdbc_url_env() -> None:
    """Populate TRINO_HOST/PORT/CATALOG/SCHEMA from TRINO_JDBC_URL when set."""
    url = os.environ.get("TRINO_JDBC_URL", "").strip()
    if not url:
        return
    host, port, catalog, schema = parse_jdbc_trino_url(url)
    _apply_jdbc_fields(host, port, catalog, schema)


def apply_trino_server_env() -> None:
    """
    TRINO_SERVER = HTTPS URL from CDW **Copy Trino URL** (not ``jdbc:trino://``).

    Example: https://triton-trino.env-hash.region.cloudera.site:443

    If a JDBC URL was pasted here by mistake, it is parsed like TRINO_JDBC_URL (no crash).
    """
    server = os.environ.get("TRINO_SERVER", "").strip()
    if not server:
        return
    if _JDBC_TRINO_RE.match(server):
        host, port, catalog, schema = parse_jdbc_trino_url(server)
        _apply_jdbc_fields(host, port, catalog, schema)
        return
    if not re.match(r"^[a-zA-Z][a-zA-Z0-9+.-]*://", server):
        server = "https://" + server
    parsed = urlparse(server)
    # ``jdbc:trino://host:443`` is misparsed as scheme=jdbc path=trino://host:443
    if not parsed.hostname and parsed.path.lower().startswith("trino://"):
        try:
            host, port, catalog, schema = parse_jdbc_trino_url("jdbc:" + parsed.path)
            _apply_jdbc_fields(host, port, catalog, schema)
            return
        except ValueError:
            pass
    if parsed.hostname:
        os.environ["TRINO_HOST"] = normalize_trino_coordinator_host(parsed.hostname)
    port_val: str | None = None
    try:
        if parsed.port is not None:
            port_val = str(parsed.port)
    except ValueError:
        port_val = None
    if port_val:
        os.environ["TRINO_PORT"] = port_val
    elif parsed.scheme == "https":
        os.environ.setdefault("TRINO_PORT", "443")
    if parsed.path and parsed.path not in ("", "/"):
        base = parsed.path.rstrip("/")
        os.environ["TRINO_STATEMENT_PATH"] = f"{base}/v1/statement"


def apply_all_trino_env() -> None:
    apply_jdbc_url_env()
    apply_trino_server_env()
    raw = os.environ.get("TRINO_HOST", "").strip()
    if raw:
        os.environ["TRINO_HOST"] = normalize_trino_coordinator_host(raw)


def trino_connectivity_warnings() -> List[str]:
    """Hints when .env still points at the DW overview host instead of Copy Trino URL."""
    lines: List[str] = []
    server = os.environ.get("TRINO_SERVER", "")
    jdbc = os.environ.get("TRINO_JDBC_URL", "")
    if re.search(r"cdw-triton\.", server, re.I) or re.search(r"cdw-triton\.", jdbc, re.I):
        lines.append(
            "TRINO_SERVER / TRINO_JDBC_URL use host cdw-triton.* (DW UI overview). "
            "Open the **Trino Virtual Warehouse** row → ⋮ → **Copy Trino URL** and use "
            "that HTTPS host (usually triton-trino.<same-env>.cloudera.site:443)."
        )
    host = os.environ.get("TRINO_HOST", "")
    if host and not re.search(r"triton-trino\.|cdw-triton\.", host, re.I):
        lines.append(
            f"TRINO_HOST={host!r} is not a typical CDW Trino hostname — confirm Copy Trino URL."
        )
    return lines


def apply_statement_path_to_client() -> None:
    """Mirror run_trino_ddl._apply_statement_path_override for dbapi clients."""
    path = os.environ.get("TRINO_STATEMENT_PATH", "").strip()
    if path:
        import trino.constants as trino_constants

        trino_constants.URL_STATEMENT_PATH = path


def statement_paths_to_try() -> List[str]:
    explicit = os.environ.get("TRINO_STATEMENT_PATH", "").strip()
    if explicit:
        return [explicit]
    return [
        "/v1/statement",
        "/trino/v1/statement",
        "/cloudera/trino/v1/statement",
        "/cdw/trino/v1/statement",
        "/cdp-proxy-api/trino/v1/statement",
    ]


def statement_post_url(host: str, port: str, path: str, use_tls: bool = True) -> str:
    scheme = "https" if use_tls else "http"
    return f"{scheme}://{host}:{port}{path}"


def probe_trino_http(
    *,
    timeout: float = 25.0,
) -> Tuple[bool, str, List[str]]:
    """
    Raw POST SELECT 1 without the Python dbapi. Returns (ok, working_url, log_lines).
    """
    apply_all_trino_env()
    host = os.environ.get("TRINO_HOST", "").strip()
    port = os.environ.get("TRINO_PORT", "443").strip()
    user = os.environ.get("TRINO_USER", "").strip()
    password = os.environ.get("TRINO_PASSWORD", "")
    catalog = os.environ.get("TRINO_CATALOG", "iceberg")
    schema = os.environ.get("TRINO_SCHEMA", "defense")
    if not host or not user:
        return False, "", ["Missing TRINO_HOST or TRINO_USER"]

    logs: List[str] = []
    ctx = ssl.create_default_context()
    auth = base64.b64encode(f"{user}:{password}".encode()).decode()

    for path in statement_paths_to_try():
        url = statement_post_url(host, port, path)
        req = Request(url, data=b"SELECT 1", method="POST")
        req.add_header("X-Trino-User", user)
        req.add_header("X-Trino-Catalog", catalog)
        req.add_header("X-Trino-Schema", schema)
        req.add_header("Authorization", f"Basic {auth}")
        req.add_header("Content-Type", "text/plain; charset=utf-8")
        try:
            with urlopen(req, timeout=timeout, context=ctx) as resp:
                snippet = resp.read(400).decode("utf-8", errors="replace")
                logs.append(f"HTTP {resp.status} POST {url} body[:200]={snippet[:200]!r}")
                if resp.status == 200 and "nextUri" in snippet:
                    if path != "/v1/statement":
                        os.environ["TRINO_STATEMENT_PATH"] = path
                        logs.append(f"Set TRINO_STATEMENT_PATH={path}")
                    return True, url, logs
                logs.append("200 but unexpected body (not Trino JSON?)")
        except HTTPError as exc:
            body = exc.read(300).decode("utf-8", errors="replace")
            logs.append(f"HTTP {exc.code} POST {url} body[:120]={body[:120]!r}")
            if exc.code == 401 and path == "/v1/statement":
                logs.append(
                    "Coordinator reachable; HTTP 401 = invalid user/password (not a DDL issue)."
                )
                return False, url, logs
        except URLError as exc:
            logs.append(f"URL error POST {url}: {exc}")

    return False, "", logs