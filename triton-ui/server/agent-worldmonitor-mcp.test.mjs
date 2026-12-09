import assert from "node:assert/strict";
import test from "node:test";
import {
  worldMonitorPlanFromExample,
  worldMonitorConfigured,
  worldMonitorSynthesizerMarkdown,
} from "./agent-worldmonitor-mcp.js";

test("worldMonitorPlanFromExample reads golden tools", () => {
  const ex = {
    id: "gq_wm_test",
    worldmonitor: {
      tools: [{ name: "get_country_risk", arguments: { country_code: "PL" } }],
    },
  };
  const plan = worldMonitorPlanFromExample(ex);
  assert.equal(plan.length, 1);
  assert.equal(plan[0].name, "get_country_risk");
});

test("worldMonitorConfigured false without key", () => {
  const prev = process.env.WORLDMONITOR_API_KEY;
  delete process.env.WORLDMONITOR_API_KEY;
  assert.equal(worldMonitorConfigured(), false);
  if (prev) process.env.WORLDMONITOR_API_KEY = prev;
});

test("worldMonitorSynthesizerMarkdown skipped call", () => {
  const md = worldMonitorSynthesizerMarkdown({
    calls: [{ skipped: true, tool: "get_country_risk" }],
    disclaimer_de: "test",
  });
  assert.match(md, /WORLDMONITOR_API_KEY/);
});