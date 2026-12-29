from __future__ import annotations

import json
import logging
import re
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from typing import TYPE_CHECKING
from urllib.parse import urlparse

from triton_sim.supervisor import GlobalState, Supervisor

if TYPE_CHECKING:
    from triton_sim.config import AppConfig

logger = logging.getLogger(__name__)


class ControlHTTPServer(HTTPServer):
    supervisor: Supervisor
    control_token: str

    def __init__(self, server_address, RequestHandlerClass, supervisor: Supervisor, token: str):
        self.supervisor = supervisor
        self.control_token = token
        super().__init__(server_address, RequestHandlerClass)


class ControlHandler(BaseHTTPRequestHandler):
    server: ControlHTTPServer  # type: ignore[assignment]

    def log_message(self, fmt: str, *args) -> None:
        logger.debug("%s - %s", self.address_string(), fmt % args)

    def _auth_ok(self) -> bool:
        token = self.server.control_token
        if not token:
            return True
        auth = self.headers.get("Authorization") or ""
        if auth == f"Bearer {token}":
            return True
        return False

    def _json_response(self, code: int, payload: dict) -> None:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _read_json(self) -> dict:
        length = int(self.headers.get("Content-Length") or 0)
        if length <= 0:
            return {}
        raw = self.rfile.read(length)
        return json.loads(raw.decode("utf-8"))

    def do_GET(self) -> None:
        if not self._auth_ok():
            self._json_response(401, {"error": "unauthorized"})
            return
        path = urlparse(self.path).path
        if path == "/health":
            self._json_response(200, {"ok": True})
            return
        if path == "/v1/status":
            self._json_response(200, self.server.supervisor.status_dict())
            return
        self._json_response(404, {"error": "not found"})

    def do_POST(self) -> None:
        if not self._auth_ok():
            self._json_response(401, {"error": "unauthorized"})
            return
        path = urlparse(self.path).path
        sup = self.server.supervisor

        m = re.match(r"^/v1/simulators/([^/]+)/tick$", path)
        if m:
            name = m.group(1)
            try:
                sup.run_tick_once(name)
            except KeyError:
                self._json_response(404, {"error": f"unknown simulator {name!r}"})
                return
            self._json_response(200, {"ok": True, "simulator": name})
            return

        m = re.match(r"^/v1/simulators/([^/]+)$", path)
        if m:
            name = m.group(1)
            body = self._read_json()
            if "enabled" not in body:
                self._json_response(400, {"error": "expected enabled: bool"})
                return
            try:
                enabled = sup.set_sim_enabled(name, bool(body["enabled"]))
            except KeyError:
                self._json_response(404, {"error": f"unknown simulator {name!r}"})
                return
            self._json_response(200, {"ok": True, "simulator": name, "enabled": enabled})
            return

        if path == "/v1/control":
            body = self._read_json()
            cmd = str(body.get("command") or "").lower()
            mapping = {
                "pause": GlobalState.PAUSED,
                "resume": GlobalState.RUNNING,
                "start": GlobalState.RUNNING,
                "stop": GlobalState.STOPPED,
                "shutdown": GlobalState.SHUTDOWN,
            }
            if cmd not in mapping:
                self._json_response(400, {"error": f"unknown command {cmd!r}"})
                return
            new_st = sup.set_global_state(mapping[cmd])
            self._json_response(200, {"ok": True, "state": new_st.value})
            return

        self._json_response(404, {"error": "not found"})


def parse_bind(bind: str) -> tuple[str, int]:
    if bind.startswith("["):
        # [ipv6]:port
        host, _, port_s = bind.rpartition("]")
        host = host + "]"
        port = int(port_s.lstrip(":"))
        return host, port
    host, _, port_s = bind.rpartition(":")
    if not port_s.isdigit():
        raise ValueError(f"invalid bind {bind!r}")
    return host, int(port_s)


def start_control_server(cfg: AppConfig, supervisor: Supervisor) -> tuple[HTTPServer, threading.Thread]:
    host, port = parse_bind(cfg.control_bind)
    httpd = ControlHTTPServer(
        (host, port),
        ControlHandler,
        supervisor=supervisor,
        token=cfg.control_token,
    )
    thread = threading.Thread(target=httpd.serve_forever, name="control-api", daemon=True)
    thread.start()
    logger.info("control API listening on %s:%s", host, port)
    return httpd, thread