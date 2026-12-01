"""E2E: Greifswald NBA phase 1 — COA A–D matrix + Blue vs Red simulation traces."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import unittest
from pathlib import Path

from src.alert_rules import demo_greifswald_alert
from src.coa_catalog import COA_CATALOG
from src.config import Settings
from src.env_provider import resolve_environment
from src.pipeline import run_phase1
from src.red_blue_gameplay import RED_ACTIONS, run_red_blue_episode
from src.scoring import EnvironmentContext, rank_coas
_ROOT = Path(__file__).resolve().parents[1]


class TestNbaE2eCoaRedBlue(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.settings = Settings()
        cls.settings.env_provider = "fixture"
        cls.settings.offline_snapshots = True
        cls.settings.demo_mode = True
        cls.settings.phase = 1
        cls.settings.sim_ticks = 6
        cls.settings.artifacts_dir = Path("/tmp/nba_e2e_coa_red_blue")
        cls.result = run_phase1(cls.settings)

    def test_all_four_coas_in_matrix(self) -> None:
        ids = {s.coa.coa_id for s in self.result.ranked_coas}
        self.assertEqual(ids, {"A", "B", "C", "D"})

    def test_simulation_trace_per_coa(self) -> None:
        self.assertIsNotNone(self.result.simulations)
        sims = self.result.simulations
        assert sims is not None
        self.assertEqual(len(sims), 4)
        by_id = {s.coa_id: s for s in sims}
        for tpl in COA_CATALOG:
            out = by_id[tpl.coa_id]
            self.assertEqual(out.ticks, 6)
            self.assertEqual(len(out.tick_traces), 6)
            self.assertGreater(out.final_discovery, 0.0)
            self.assertLessEqual(out.final_discovery, 1.0)
            phases = {t.red_phase for t in out.tick_traces}
            self.assertTrue(phases <= {"surface", "submerged"})
            self.assertGreater(len(out.asset_etas), 0)
        self.assertIsNotNone(by_id["A"].replay_summary)
        self.assertIn("start_nm_to_incident", by_id["A"].replay_summary)

    def test_fixture_env_gate_pass_fail_pattern(self) -> None:
        by_id = {s.coa.coa_id: s for s in self.result.ranked_coas}
        self.assertTrue(by_id["A"].gates_passed)
        self.assertFalse(by_id["B"].gates_passed)
        self.assertFalse(by_id["C"].gates_passed)
        # Fixture night/cloud + seastate 4 blocks passive-only COA D.
        self.assertFalse(by_id["D"].gates_passed)
        self.assertIn("seastate", " ".join(by_id["D"].gate_fail_reasons).lower())
        self.assertEqual(self.result.best_coa_id, "A")

    def test_blue_vs_red_all_coas_evasive(self) -> None:
        alert = demo_greifswald_alert(self.settings)
        when = alert.created_at
        merged, _ = resolve_environment(
            dict(alert.payload or {}),
            alert.latitude,
            alert.longitude,
            when,
            self.settings,
        )
        env = EnvironmentContext.from_alert_payload(merged)
        discoveries: dict[str, float] = {}
        blue_rewards: dict[str, float] = {}
        for coa_id in ("A", "B", "C", "D"):
            rb = run_red_blue_episode(
                alert,
                env,
                coa_id=coa_id,
                red_doctrine="evasive",
                ticks=6,
            )
            self.assertEqual(rb.red_doctrine, "evasive")
            self.assertEqual(len(rb.ticks), 6)
            for tick in rb.ticks:
                self.assertTrue(tick.blue_action)
                self.assertIn(tick.red_action, RED_ACTIONS["evasive"])
            discoveries[coa_id] = rb.ticks[-1].discovery_probability
            blue_rewards[coa_id] = rb.blue_reward
            self.assertGreater(rb.red_reward, 0.0)

        self.assertGreater(discoveries["A"], discoveries["D"])
        self.assertGreater(blue_rewards["A"], blue_rewards["D"])

    def test_red_doctrines_shift_outcomes(self) -> None:
        alert = demo_greifswald_alert(self.settings)
        env = EnvironmentContext.from_alert_payload(
            resolve_environment(
                dict(alert.payload or {}),
                alert.latitude,
                alert.longitude,
                alert.created_at,
                self.settings,
            )[0]
        )
        cooperative = run_red_blue_episode(
            alert, env, coa_id="A", red_doctrine="cooperative", ticks=6
        )
        aggressive = run_red_blue_episode(
            alert, env, coa_id="A", red_doctrine="aggressive", ticks=6
        )
        self.assertGreater(
            cooperative.ticks[-1].discovery_probability,
            aggressive.ticks[-1].discovery_probability,
        )

    def test_artifact_bundle_on_disk(self) -> None:
        d = self.result.artifact_dir
        for name in (
            "audit.json",
            "coa_matrix.json",
            "simulation_trace.json",
            "decision_record.json",
            "red_blue_replay.json",
            "what_if_red_doctrines.json",
            "scenario_matrix.json",
        ):
            self.assertTrue((d / name).is_file(), f"missing {name}")

        trace = json.loads((d / "simulation_trace.json").read_text(encoding="utf-8"))
        self.assertEqual({row["coa_id"] for row in trace}, {"A", "B", "C", "D"})

        rb = json.loads((d / "red_blue_replay.json").read_text(encoding="utf-8"))
        self.assertEqual(rb["coa_id"], self.result.best_coa_id)
        self.assertEqual(len(rb["ticks"]), 6)

        what_if = json.loads((d / "what_if_red_doctrines.json").read_text(encoding="utf-8"))
        self.assertEqual(len(what_if), 3)
        doctrines = {w["red_doctrine"] for w in what_if}
        self.assertEqual(doctrines, {"evasive", "aggressive", "cooperative"})


class TestNbaE2eCliGreifswald(unittest.TestCase):
    def test_run_nba_cli_phase1_offline(self) -> None:
        env = {
            **dict(os.environ),
            "NBA_DEMO_GREIFSWALD": "1",
            "NBA_OFFLINE": "1",
            "NBA_ENV_PROVIDER": "fixture",
            "NBA_PHASE": "1",
            "NBA_EXPORT_DECISION_TTL": "0",
        }
        proc = subprocess.run(
            [sys.executable, str(_ROOT / "run_nba.py"), "--demo-greifswald", "--offline", "--phase", "1"],
            cwd=str(_ROOT),
            env=env,
            capture_output=True,
            text=True,
            timeout=120,
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertIn("best_coa_id=A", proc.stdout)
        for coa in ("A", "B", "C", "D"):
            self.assertIn(f"sim COA {coa}:", proc.stdout)
        self.assertIn("COA A [PASS]", proc.stdout)
        self.assertIn("COA B [FAIL]", proc.stdout)


if __name__ == "__main__":
    unittest.main()