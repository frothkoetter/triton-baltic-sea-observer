from __future__ import annotations

import io
import json
import os
import sys
from pathlib import Path

_UPLOAD = Path(__file__).resolve().parents[3] / "upload"
if _UPLOAD.as_posix() not in sys.path:
    sys.path.insert(0, _UPLOAD.as_posix())

import ShipSimulationRoutesGemini as sim  # noqa: E402

from triton_sim.config import AppConfig, SimulatorEntry
from triton_sim.nifi_emit import build_envelope, post_ingest


def tick_ais(cfg: AppConfig, sim_entry: SimulatorEntry) -> None:
    opts = sim_entry.options
    num_ships = int(opts.get("num_ships") or 50)
    state_dir = cfg.state_dir
    state_dir.mkdir(parents=True, exist_ok=True)
    state_file = state_dir / "ship_state.json"
    sim.STATE_FILE = str(state_file)

    ships = sim.load_ship_state(num_ships)
    ships = sim.update_ship_movements(ships)
    sim.save_ship_state(ships)

    buf = io.StringIO()
    for ship in ships:
        msg = sim.generate_ais_message(ship)
        buf.write(json.dumps(msg) + "\n")
    ndjson = buf.getvalue()

    route = str(opts.get("route") or "default")
    attributes = {
        "format": "ndjson",
        "ship.simulation": "true",
        "ship.simulation.route": route,
        "simulator.source": "triton_sim_server",
    }
    envelope = build_envelope(
        simulator="ais",
        attributes=attributes,
        body_text=ndjson,
        content_type="application/x-ndjson",
    )
    post_ingest(
        url=cfg.nifi_ingest_url,
        token=cfg.nifi_ingest_token,
        envelope=envelope,
        timeout_seconds=cfg.nifi_timeout_seconds,
    )