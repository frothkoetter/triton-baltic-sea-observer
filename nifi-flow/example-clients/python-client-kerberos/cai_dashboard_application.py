#!/usr/bin/env python3
"""Cloudera AI Application: expose OpenSearch Dashboards on CDSW_APP_PORT.

CAI proxies https://<subdomain>.<ml-domain>/ to a process listening on 127.0.0.1:CDSW_APP_PORT.
There is no separate Port field in the Create Application UI — bind this port (TCP proxy to SSH -L).

Project Application → Script: example-clients/python-client-kerberos/cai_dashboard_application.py
Set env: SSH_IDENTITY, SSH_USER, SSH_JUMP_HOST, DASHBOARD_HOST, OPENSEARCH_INSECURE=1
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


def _pipe(a: socket.socket, b: socket.socket) -> None:
    try:
        while True:
            data = a.recv(65536)
            if not data:
                break
            b.sendall(data)
    except OSError:
        pass
    finally:
        try:
            a.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        try:
            b.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass


def _handle(client: socket.socket, backend: tuple[str, int]) -> None:
    try:
        upstream = socket.create_connection(backend, timeout=30)
    except OSError as e:
        client.close()
        print(f"backend connect failed: {e}", file=sys.stderr)
        return
    t1 = threading.Thread(target=_pipe, args=(client, upstream), daemon=True)
    t2 = threading.Thread(target=_pipe, args=(upstream, client), daemon=True)
    t1.start()
    t2.start()
    t1.join()
    t2.join()
    client.close()
    upstream.close()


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
    print("SSH tunnel:", " ".join(ssh_cmd), flush=True)
    ssh = subprocess.Popen(ssh_cmd, stdin=subprocess.DEVNULL)
    time.sleep(1.0)
    if ssh.poll() is not None:
        raise SystemExit(f"SSH failed (exit {ssh.returncode})")

    print(f"Waiting for tunnel 127.0.0.1:{backend_port} …", flush=True)
    _wait_port("127.0.0.1", backend_port, 45.0)

    listen = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    listen.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    listen.bind(("127.0.0.1", app_port))
    listen.listen(64)
    print(
        f"CAI Application proxy listening 127.0.0.1:{app_port} "
        f"-> Dashboards via 127.0.0.1:{backend_port}",
        flush=True,
    )
    print(
        "Open the application from CAI Applications page (subdomain URL), not laptop localhost.",
        flush=True,
    )

    try:
        while True:
            client, _addr = listen.accept()
            threading.Thread(
                target=_handle,
                args=(client, ("127.0.0.1", backend_port)),
                daemon=True,
            ).start()
    except KeyboardInterrupt:
        pass
    finally:
        listen.close()
        if ssh.poll() is None:
            ssh.terminate()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())