#!/usr/bin/env python3
"""Cloudera AI Application: expose OpenSearch Dashboards on CDSW_APP_PORT.

CAI proxies https://<subdomain>.<ml-domain>/ to a process listening on 127.0.0.1:CDSW_APP_PORT.
Binds APP_PORT immediately (avoids stuck Starting) and answers plain HTTP health probes locally;
other traffic is TCP-forwarded to SSH -L -> gateway:5601 (HTTPS Dashboards).

Project Application → Script: example-clients/python-client-kerberos/cai_dashboard_application.py
Env: SSH_IDENTITY, SSH_USER, SSH_JUMP_HOST, DASHBOARD_HOST
"""
from __future__ import annotations

import os
import socket
import subprocess
import sys
import threading
import time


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


def _is_platform_health(data: bytes) -> bool:
    if not data:
        return False
    first = data.split(b"\r\n", 1)[0].decode("latin-1", errors="replace")
    if not (first.startswith("GET ") or first.startswith("HEAD ")):
        return False
    if not (first.endswith(" HTTP/1.0") or first.endswith(" HTTP/1.1")):
        return False
    # CAI readiness probes are simple GET / (not Dashboards assets)
    path = first.split(" ", 2)[1] if first.count(" ") >= 2 else "/"
    return path in {"/", "/health", "/status", "/healthz"}


def _http_response(status: int, body: str) -> bytes:
    reason = {200: "OK", 503: "Service Unavailable"}.get(status, "OK")
    blob = body.encode("utf-8")
    hdr = (
        f"HTTP/1.1 {status} {reason}\r\n"
        f"Content-Type: text/plain; charset=utf-8\r\n"
        f"Content-Length: {len(blob)}\r\n"
        f"Connection: close\r\n\r\n"
    )
    return hdr.encode("ascii") + blob


def _pipe(a: socket.socket, b: socket.socket) -> None:
    try:
        while True:
            data = a.recv(65536)
            if not data:
                break
            b.sendall(data)
    except OSError:
        pass


def _relay(client: socket.socket, first: bytes, backend: tuple[str, int]) -> None:
    try:
        upstream = socket.create_connection(backend, timeout=30)
    except OSError as e:
        print(f"backend connect failed: {e}", file=sys.stderr, flush=True)
        client.close()
        return
    try:
        if first:
            upstream.sendall(first)
        t1 = threading.Thread(target=_pipe, args=(client, upstream), daemon=True)
        t2 = threading.Thread(target=_pipe, args=(upstream, client), daemon=True)
        t1.start()
        t2.start()
        t1.join()
        t2.join()
    finally:
        client.close()
        upstream.close()


def _start_ssh_tunnel(
    ssh_cmd: list[str],
    backend_port: int,
    ready: threading.Event,
) -> None:
    print("SSH tunnel:", " ".join(ssh_cmd), flush=True)
    ssh = subprocess.Popen(ssh_cmd, stdin=subprocess.DEVNULL)
    time.sleep(1.0)
    if ssh.poll() is not None:
        print(f"SSH failed (exit {ssh.returncode})", file=sys.stderr, flush=True)
        return
    print(f"Waiting for tunnel 127.0.0.1:{backend_port} …", flush=True)
    try:
        _wait_port("127.0.0.1", backend_port, 120.0)
    except SystemExit as e:
        print(str(e), file=sys.stderr, flush=True)
        return
    ready.set()
    print("SSH tunnel ready.", flush=True)
    ssh.wait()


def _handle_client(
    client: socket.socket,
    backend: tuple[str, int],
    tunnel_ready: threading.Event,
) -> None:
    try:
        client.settimeout(30)
        first = client.recv(4096)
    except OSError:
        client.close()
        return

    if _is_platform_health(first):
        if tunnel_ready.is_set():
            client.sendall(_http_response(200, "OK"))
        else:
            client.sendall(_http_response(503, "tunnel starting"))
        client.close()
        return

    if not tunnel_ready.wait(timeout=120):
        try:
            client.sendall(_http_response(503, "tunnel timeout"))
        except OSError:
            pass
        client.close()
        return

    _relay(client, first, backend)


def main() -> int:
    app_port = int(
        os.environ.get("CDSW_APP_PORT")
        or os.environ.get("CDSW_READONLY_PORT")
        or "8090"
    )
    backend_port = int(os.environ.get("DASHBOARD_TUNNEL_LOCAL_PORT", "15601"))

    identity = os.path.expanduser(_env("SSH_IDENTITY"))
    user = _env("SSH_USER")
    jump = _env("SSH_JUMP_HOST")
    dash = os.environ.get("DASHBOARD_HOST", jump).strip() or jump
    remote_dashboard_port = int(os.environ.get("DASHBOARD_REMOTE_PORT", "5601"))

    bind = f"127.0.0.1:{backend_port}:{dash}:{remote_dashboard_port}"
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

    tunnel_ready = threading.Event()
    threading.Thread(
        target=_start_ssh_tunnel,
        args=(ssh_cmd, backend_port, tunnel_ready),
        daemon=True,
    ).start()

    listen = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    listen.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    listen.bind(("127.0.0.1", app_port))
    listen.listen(64)
    print(
        f"CAI Application listening 127.0.0.1:{app_port} "
        f"(health on GET /; HTTPS proxy -> 127.0.0.1:{backend_port} when tunnel up)",
        flush=True,
    )
    print(
        "Open the application from CAI Applications page (subdomain URL).",
        flush=True,
    )

    backend = ("127.0.0.1", backend_port)
    try:
        while True:
            client, _addr = listen.accept()
            threading.Thread(
                target=_handle_client,
                args=(client, backend, tunnel_ready),
                daemon=True,
            ).start()
    except KeyboardInterrupt:
        pass
    finally:
        listen.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())