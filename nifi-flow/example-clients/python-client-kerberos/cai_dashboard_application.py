#!/usr/bin/env python3
"""Cloudera AI Application: HTTP on CDSW_APP_PORT -> HTTPS Dashboards via SSH -L.

CAI edge terminates TLS and forwards plain HTTP to 127.0.0.1:CDSW_APP_PORT.
Dashboards on the cluster listens on HTTPS :5601 — use an HTTP reverse proxy, not TCP passthrough.

Health (optional): GET /healthz -> 200 OK. All other paths proxy to the tunnel.

Script: example-clients/python-client-kerberos/cai_dashboard_application.py
Env: SSH_IDENTITY, SSH_USER, SSH_JUMP_HOST, DASHBOARD_HOST
"""
from __future__ import annotations

import http.client
import os
import socket
import ssl
import subprocess
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


def _env(name: str) -> str:
    v = os.environ.get(name, "").strip()
    if not v:
        raise SystemExit(f"Missing required env: {name}")
    return v


def _wait_port(host: str, port: int, timeout: float) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with socket.create_connection((host, port), timeout=2):
                return
        except OSError:
            time.sleep(0.25)
    raise SystemExit(f"Timeout waiting for {host}:{port}")


_tunnel_ready = threading.Event()
_backend_host = "127.0.0.1"
_backend_port = 15601
_ssl_context: ssl.SSLContext | None = None


def _ssl() -> ssl.SSLContext:
    global _ssl_context
    if _ssl_context is None:
        _ssl_context = ssl.create_default_context()
        _ssl_context.check_hostname = False
        _ssl_context.verify_mode = ssl.CERT_NONE
    return _ssl_context


class _DashboardsProxyHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt: str, *args) -> None:
        print(f"{self.address_string()} - {fmt % args}", flush=True)

    def do_GET(self) -> None:
        self._dispatch()

    def do_HEAD(self) -> None:
        self._dispatch()

    def do_POST(self) -> None:
        self._dispatch()

    def do_PUT(self) -> None:
        self._dispatch()

    def do_DELETE(self) -> None:
        self._dispatch()

    def do_PATCH(self) -> None:
        self._dispatch()

    def do_OPTIONS(self) -> None:
        self._dispatch()

    def _dispatch(self) -> None:
        if self.path.split("?", 1)[0] in ("/healthz", "/health", "/status"):
            body = b"OK\n"
            self.send_response(200)
            self.send_header("Content-Type", "text/plain")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(body)
            return

        if not _tunnel_ready.is_set():
            if not _tunnel_ready.wait(timeout=120):
                body = b"Dashboards tunnel not ready\n"
                self.send_response(503)
                self.send_header("Content-Type", "text/plain")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                if self.command != "HEAD":
                    self.wfile.write(body)
                return

        length = int(self.headers.get("Content-Length", "0") or "0")
        body = self.rfile.read(length) if length else None

        headers = {k: v for k, v in self.headers.items()}
        # CAI sets Host to subdomain; Dashboards expects cluster host or accepts any
        dash_fqdn = os.environ.get("DASHBOARD_HOST", "").strip()
        if dash_fqdn:
            headers["Host"] = f"{dash_fqdn}:{os.environ.get('DASHBOARD_REMOTE_PORT', '5601')}"
        headers.pop("Connection", None)

        try:
            conn = http.client.HTTPSConnection(
                _backend_host,
                _backend_port,
                context=_ssl(),
                timeout=120,
            )
            conn.request(self.command, self.path, body=body, headers=headers)
            resp = conn.getresponse()
            self.send_response(resp.status, resp.reason)
            skip = {"transfer-encoding", "connection", "keep-alive"}
            for key, val in resp.getheaders():
                if key.lower() not in skip:
                    self.send_header(key, val)
            self.end_headers()
            if self.command != "HEAD":
                while True:
                    chunk = resp.read(65536)
                    if not chunk:
                        break
                    self.wfile.write(chunk)
            resp.close()
            conn.close()
        except OSError as exc:
            print(f"proxy error: {exc}", file=sys.stderr, flush=True)
            err = f"proxy error: {exc}\n".encode()
            self.send_response(502)
            self.send_header("Content-Type", "text/plain")
            self.send_header("Content-Length", str(len(err)))
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(err)


def _start_ssh_tunnel(ssh_cmd: list[str], backend_port: int) -> None:
    print("SSH tunnel:", " ".join(ssh_cmd), flush=True)
    ssh = subprocess.Popen(ssh_cmd, stdin=subprocess.DEVNULL)
    time.sleep(1.0)
    if ssh.poll() is not None:
        print(f"SSH failed (exit {ssh.returncode})", file=sys.stderr, flush=True)
        return
    print(f"Waiting for tunnel {_backend_host}:{backend_port} …", flush=True)
    try:
        _wait_port(_backend_host, backend_port, 120.0)
    except SystemExit as e:
        print(str(e), file=sys.stderr, flush=True)
        return
    _tunnel_ready.set()
    print("SSH tunnel ready — proxying HTTP -> HTTPS Dashboards.", flush=True)
    ssh.wait()


def main() -> int:
    global _backend_port
    app_port = int(
        os.environ.get("CDSW_APP_PORT")
        or os.environ.get("CDSW_READONLY_PORT")
        or "8090"
    )
    _backend_port = int(os.environ.get("DASHBOARD_TUNNEL_LOCAL_PORT", "15601"))

    identity = os.path.expanduser(_env("SSH_IDENTITY"))
    user = _env("SSH_USER")
    jump = _env("SSH_JUMP_HOST")
    dash = os.environ.get("DASHBOARD_HOST", jump).strip() or jump
    remote_dashboard_port = int(os.environ.get("DASHBOARD_REMOTE_PORT", "5601"))

    bind = f"127.0.0.1:{_backend_port}:{dash}:{remote_dashboard_port}"
    ssh_cmd = [
        "ssh",
        "-i",
        identity,
        "-o",
        "BatchMode=yes",
        "-o",
        "StrictHostKeyChecking=accept-new",
        "-o",
        "ServerAliveInterval=60",
        "-N",
        "-L",
        bind,
        f"{user}@{jump}",
    ]

    threading.Thread(
        target=_start_ssh_tunnel,
        args=(ssh_cmd, _backend_port),
        daemon=True,
    ).start()

    server = ThreadingHTTPServer(("127.0.0.1", app_port), _DashboardsProxyHandler)
    print(
        f"CAI HTTP proxy on 127.0.0.1:{app_port} "
        f"-> https://{_backend_host}:{_backend_port}/ (OpenSearch Dashboards)",
        flush=True,
    )
    print("Open the application from the CAI Applications subdomain link.", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())