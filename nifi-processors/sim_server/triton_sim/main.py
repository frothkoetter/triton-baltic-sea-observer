from __future__ import annotations

import argparse
import logging
import signal
import sys
from pathlib import Path

# Ensure upload/ engines are importable when running as module from sim_server/
_UPLOAD = Path(__file__).resolve().parents[2] / "upload"
if _UPLOAD.is_dir() and _UPLOAD.as_posix() not in sys.path:
    sys.path.insert(0, _UPLOAD.as_posix())

from triton_sim.config import load_config
from triton_sim.control_api import start_control_server
from triton_sim.supervisor import GlobalState, Supervisor


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Triton simulation server (S3 + NiFi ingest)")
    parser.add_argument(
        "--config",
        default=None,
        help="YAML config (default: SIM_CONFIG or config.yaml)",
    )
    parser.add_argument(
        "--start-running",
        action="store_true",
        help="Begin ticking immediately (default: stopped until POST /v1/control start)",
    )
    parser.add_argument("-v", "--verbose", action="store_true")
    args = parser.parse_args(argv)

    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )

    cfg = load_config(args.config)
    cfg.state_dir.mkdir(parents=True, exist_ok=True)

    if not cfg.s3_bucket:
        logging.error("Set s3.bucket in config or SIM_S3_BUCKET")
        return 2
    if not cfg.nifi_ingest_url:
        logging.warning("NIFI_INGEST_URL empty — ticks will fail until set")

    supervisor = Supervisor(cfg)
    if args.start_running:
        supervisor.set_global_state(GlobalState.RUNNING)

    httpd, _ctl_thread = start_control_server(cfg, supervisor)

    def handle_signal(signum, _frame):
        logging.info("signal %s — shutdown", signum)
        supervisor.set_global_state(GlobalState.SHUTDOWN)
        httpd.shutdown()

    signal.signal(signal.SIGTERM, handle_signal)
    signal.signal(signal.SIGINT, handle_signal)

    try:
        supervisor.run_loop()
    finally:
        httpd.shutdown()

    return 0


if __name__ == "__main__":
    raise SystemExit(main())