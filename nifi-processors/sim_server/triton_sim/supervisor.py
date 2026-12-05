from __future__ import annotations

import logging
import threading
import time
from dataclasses import dataclass, field
from enum import Enum
from typing import Callable

from triton_sim.adapters import tick_ais, tick_das, tick_lidar
from triton_sim.config import AppConfig, SimulatorEntry

logger = logging.getLogger(__name__)

TickFn = Callable[[AppConfig, SimulatorEntry], None]

TICK_BY_NAME: dict[str, TickFn] = {
    "lidar": tick_lidar,
    "das": tick_das,
    "ais": tick_ais,
}


class GlobalState(str, Enum):
    RUNNING = "running"
    PAUSED = "paused"
    STOPPED = "stopped"
    SHUTDOWN = "shutdown"


@dataclass
class SimRuntime:
    entry: SimulatorEntry
    last_tick_monotonic: float = 0.0
    last_error: str | None = None
    tick_count: int = 0
    lock: threading.Lock = field(default_factory=threading.Lock)


class Supervisor:
    def __init__(self, cfg: AppConfig) -> None:
        self.cfg = cfg
        self.state = GlobalState.STOPPED
        self._state_lock = threading.Lock()
        self.runtimes: dict[str, SimRuntime] = {
            name: SimRuntime(entry=entry) for name, entry in cfg.simulators.items()
        }

    def set_global_state(self, new_state: GlobalState) -> GlobalState:
        with self._state_lock:
            if new_state == GlobalState.SHUTDOWN:
                self.state = GlobalState.SHUTDOWN
            elif self.state == GlobalState.SHUTDOWN:
                pass
            else:
                self.state = new_state
            return self.state

    def get_global_state(self) -> GlobalState:
        with self._state_lock:
            return self.state

    def set_sim_enabled(self, name: str, enabled: bool) -> bool:
        rt = self.runtimes.get(name)
        if not rt:
            raise KeyError(name)
        with rt.lock:
            rt.entry.enabled = enabled
            return rt.entry.enabled

    def run_tick_once(self, name: str) -> None:
        self._tick_sim(name, force=True)

    def status_dict(self) -> dict:
        g = self.get_global_state()
        sims = {}
        for name, rt in self.runtimes.items():
            with rt.lock:
                sims[name] = {
                    "enabled": rt.entry.enabled,
                    "interval_seconds": rt.entry.interval_seconds,
                    "tick_count": rt.tick_count,
                    "last_error": rt.last_error,
                }
        return {"state": g.value, "simulators": sims}

    def _tick_sim(self, name: str, *, force: bool = False) -> None:
        rt = self.runtimes.get(name)
        if not rt or not rt.entry.enabled:
            return
        fn = TICK_BY_NAME.get(name)
        if not fn:
            with rt.lock:
                rt.last_error = f"no adapter for {name!r}"
            return
        now = time.monotonic()
        if not force:
            with rt.lock:
                if now - rt.last_tick_monotonic < rt.entry.interval_seconds:
                    return
        try:
            fn(self.cfg, rt.entry)
            with rt.lock:
                rt.last_tick_monotonic = now
                rt.last_error = None
                rt.tick_count += 1
        except Exception as exc:
            logger.exception("tick %s failed", name)
            with rt.lock:
                rt.last_error = str(exc)

    def run_loop(self) -> None:
        logger.info("supervisor loop starting")
        self.set_global_state(GlobalState.RUNNING)
        while self.get_global_state() != GlobalState.SHUTDOWN:
            st = self.get_global_state()
            if st == GlobalState.PAUSED or st == GlobalState.STOPPED:
                time.sleep(self.cfg.loop_sleep_seconds)
                continue
            for name in self.runtimes:
                if self.get_global_state() != GlobalState.RUNNING:
                    break
                self._tick_sim(name)
            time.sleep(self.cfg.loop_sleep_seconds)
        logger.info("supervisor loop exited")