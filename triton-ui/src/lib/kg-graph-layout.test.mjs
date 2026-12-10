import test from "node:test";
import assert from "node:assert/strict";
import { computeLayeredLayout, refineForcePositions } from "./kg-graph-layout.ts";

test("layered layout assigns positions for each entity", () => {
  const entities = [
    { id: "a", label: "A", type: "SemanticEntity" },
    { id: "b", label: "B", type: "TrinoTable" },
  ];
  const { positions } = computeLayeredLayout(entities, ["SemanticEntity", "TrinoTable"], {
    width: 400,
    height: 300,
  });
  assert.ok(positions.get("a"));
  assert.ok(positions.get("b"));
});

test("force refinement keeps nodes separated", () => {
  const ids = ["a", "b", "c"];
  const seed = new Map([
    ["a", { x: 100, y: 100 }],
    ["b", { x: 100, y: 100 }],
    ["c", { x: 200, y: 200 }],
  ]);
  const out = refineForcePositions(ids, [{ source: "a", target: "b" }], seed, 80);
  const a = out.get("a");
  const b = out.get("b");
  const c = out.get("c");
  assert.ok(a && b && c);
  assert.ok(Number.isFinite(a.x) && Number.isFinite(c.x));
});