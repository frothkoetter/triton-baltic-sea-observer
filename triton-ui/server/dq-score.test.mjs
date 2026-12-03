import assert from "node:assert/strict";
import test from "node:test";
import { scoreFromReport } from "./dq-score.js";

test("scoreFromReport counts checks", () => {
  const s = scoreFromReport({
    passed: false,
    checks: [
      { name: "a", passed: true, severity: "major" },
      { name: "b", passed: false, severity: "critical" },
    ],
    critical_failure: true,
  });
  assert.equal(s.checksPassed, 1);
  assert.equal(s.checksTotal, 2);
  assert.equal(s.score, 45);
});

test("scoreFromReport empty checks uses passed flag", () => {
  const s = scoreFromReport({ passed: true, checks: [] });
  assert.equal(s.score, 100);
});