#!/usr/bin/env python3
"""OpenSearch Dashboards via SSH local port forward — one CAI/CDSW session.

Starts `ssh -N -L` in a subprocess, waits until localhost:port answers, probes HTTPS,
then exits and stops SSH (or use --keep-alive to hold the tunnel).

  chmod 600 ~/id_rsa.pem
  export SSH_IDENTITY=~/id_rsa.pem
  export SSH_USER=frothkoetter
  export SSH_JUMP_HOST=triton-css-gateway0.se-sandb.a465-9q4k.cloudera.site
  # Dashboard listens on the jump host (gateway) per CSS TP guide:
  export DASHBOARD_HOST=triton-css-gateway0.se-sandb.a465-9q4k.cloudera.site
  export LOCAL_PORT=5601

  python3 dashboard_tunnel_smoke.py
  python3 dashboard_tunnel_smoke.py --keep-alive   # leave tunnel up until Ctrl+C

Optional CA for HTTPS verify on the tunneled URL:
  export CA_CERTIFICATE_PATH=/home/cdsw/cm-auto-global_cacerts.pem
"""
from __future__ import annotations

import argparse
import atexit
import os
import signal
import socket
import ssl
import subprocess
import sys
import time
import urllib.error
import urllib.request


def _env(name: str, default: str = "") -> str:
    return os.environ.get(name, default).strip()


def _wait_for_port(host: str, port: int, timeout_s: float) -> bool:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        try:
            with socket.create_connection((host, port), timeout=2):
                return True
        except OSError:
            time.sleep(0.3)
    return False


def print_session_network_info() -> None:
    """CAI/CDSW: 127.0.0.1 is inside this pod; laptop localhost is a different machine."""
    import subprocess as sp

    print("=== CAI session network (this pod) ===")
    for cmd in (
        "hostname",
        "hostname -f 2>/dev/null || hostname",
        "cat /etc/hostname 2>/dev/null",
    ):
        try:
            out = sp.check_output(cmd, shell=True, text=True, stderr=subprocess.DEVNULL).strip()
            print(f"  {cmd.split()[0]}: {out}")
        except (sp.CalledProcessError, FileNotFoundError):
            pass
    hn = _env("HOSTNAME")
    if hn:
        print(f"  HOSTNAME env: {hn}")
    try:
        out = sp.check_output("hostname -I 2>/dev/null || true", shell=True, text=True).strip()
        if out:
            print(f"  pod IPv4: {out}")
    except sp.CalledProcessError:
        pass
    for key in sorted(os.environ):
        ku = key.upper()
        if any(
            x in ku
            for x in (
                "CDSW",
                "CML",
                "MLX",
                "WORKSPACE",
                "SESSION",
                "PROJECT",
                "DOMAIN",
                "NAMESPACE",
                "POD",
            )
        ):
            print(f"  {key}={os.environ[key][:120]}")
    print(
        "  Browser on your laptop cannot use this pod's 127.0.0.1.\n"
        "  Use laptop ssh -L, or CAI Project → Applications (expose a port), or Dev/Preview URLs."
    )
    print()


def _probe_https(url: str, ca: str, insecure: bool) -> tuple[int, str]:
    ctx = ssl.create_default_context()
    if insecure:
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
    elif ca:
        ctx.load_verify_locations(cafile=ca)
    req = urllib.request.Request(url, method="GET")
    try:
        with urllib.request.urlopen(req, context=ctx, timeout=30) as resp:
            body = resp.read(8000).decode("utf-8", errors="replace")
            return resp.status, body
    except urllib.error.HTTPError as e:
        body = e.read(8000).decode("utf-8", errors="replace")
        return e.code, body


def main() -> int:
    parser = argparse.ArgumentParser(description="SSH -L to Dashboards + smoke probe")
    parser.add_argument(
        "--keep-alive",
        action="store_true",
        help="Keep SSH tunnel until Ctrl+C (for manual browser via CAI port proxy)",
    )
    parser.add_argument("--local-port", type=int, default=int(_env("LOCAL_PORT", "5601")))
    parser.add_argument(
        "--bind-host",
        default=_env("LOCAL_BIND", "127.0.0.1"),
        help="SSH -L listen address in this pod (default 127.0.0.1; 0.0.0.0 only helps CAI Applications)",
    )
    parser.add_argument(
        "--info-only",
        action="store_true",
        help="Print pod/session network hints and exit",
    )
    args = parser.parse_args()

    if args.info_only:
        print_session_network_info()
        return 0

    print_session_network_info()

    identity = _env("SSH_IDENTITY") or _env("SSH_KEY")
    user = _env("SSH_USER", "frothkoetter")
    jump = _env("SSH_JUMP_HOST") or _env("SSH_HOST")
    dash_host = _env("DASHBOARD_HOST") or jump
    if not identity or not jump:
        print(
            "Set SSH_IDENTITY (chmod 600) and SSH_JUMP_HOST",
            file=sys.stderr,
        )
        return 2

    identity = os.path.expanduser(identity)
    if not os.path.isfile(identity):
        print(f"Missing SSH key: {identity}", file=sys.stderr)
        return 2

    local_port = args.local_port
    remote_spec = f"{dash_host}:{local_port}"
    bind_host = args.bind_host or "127.0.0.1"
    bind = f"{bind_host}:{local_port}:{remote_spec}"
    target = f"{user}@{jump}"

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
        target,
    ]
    print("Starting SSH tunnel:", " ".join(ssh_cmd))
    proc = subprocess.Popen(
        ssh_cmd,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )

    def _stop_ssh() -> None:
        if proc.poll() is None:
            proc.send_signal(signal.SIGTERM)
            try:
                proc.wait(timeout=8)
            except subprocess.TimeoutExpired:
                proc.kill()

    atexit.register(_stop_ssh)

    # Give ssh a moment to fail fast (bad key, auth)
    time.sleep(1.0)
    if proc.poll() is not None:
        err = (proc.stderr.read() or b"").decode("utf-8", errors="replace")
        print("SSH exited early:", err or proc.returncode, file=sys.stderr)
        return 1

    print(f"Waiting for {bind_host}:{local_port} …")
    if not _wait_for_port(bind_host if bind_host != "0.0.0.0" else "127.0.0.1", local_port, timeout_s=45):
        err = (proc.stderr.read() or b"").decode("utf-8", errors="replace")
        print("Port did not open. ssh stderr:", err[:2000], file=sys.stderr)
        return 1

    probe_host = "127.0.0.1" if bind_host == "0.0.0.0" else bind_host
    url = f"https://{probe_host}:{local_port}/"
    ca = _env("CA_CERTIFICATE_PATH") or _env("CA")
    insecure = _env("OPENSEARCH_INSECURE", "").lower() in {"1", "true", "yes"}
    print(f"Probing {url} (verify TLS: {not insecure and bool(ca)}) …")
    code, body = _probe_https(url, ca, insecure or not ca)
    print(f"HTTP {code}")
    snippet = body.replace("\n", " ")[:240]
    print("body snippet:", snippet)

    if code in (200, 302, 401, 403):
        print()
        print("Tunnel OK inside this CAI session:")
        print(f"  Probe URL (inside this pod): {url}")
        if bind_host == "0.0.0.0":
            print(
                "  Listening on all interfaces in pod — register CAI Application on this port "
                f"({local_port}) for a workspace HTTPS link."
            )
        print(
            "  Laptop browser: run the same ssh -L on the laptop, then https://localhost:5601/"
        )
    else:
        print("Unexpected status — check DASHBOARD_HOST (gateway vs master) and port 5601.", file=sys.stderr)

    if args.keep_alive:
        print("Keeping tunnel open; Ctrl+C to stop.")
        try:
            while proc.poll() is None:
                time.sleep(2)
        except KeyboardInterrupt:
            print("Stopping SSH …")
        return 0

    _stop_ssh()
    atexit.unregister(_stop_ssh)
    return 0 if code in (200, 302, 401, 403) else 1


if __name__ == "__main__":
    raise SystemExit(main())