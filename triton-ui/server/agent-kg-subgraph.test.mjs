import test from "node:test";
import assert from "node:assert/strict";
import {
  buildSemanticaKgGraph,
  buildSemanticaKgSubgraph,
  resolveSemanticaKgEdge,
  resolveSemanticaKgNode,
} from "./agent-kg.js";

test("full kg graph has nodes and edges", () => {
  const g = buildSemanticaKgGraph();
  assert.equal(g.ok, true);
  assert.ok(g.graph.nodes.length > 10);
  assert.ok(g.graph.edges.length > 10);
});

test("resolveSemanticaKgNode returns kg_sql for SemanticEntity", () => {
  const g = buildSemanticaKgGraph();
  const maritime = g.graph.nodes.find((n) => n.kind === "SemanticEntity" && n.label === "MaritimeUnit");
  assert.ok(maritime);
  const r = resolveSemanticaKgNode(maritime.id);
  assert.equal(r.ok, true);
  assert.ok(r.kg_sql_queries.some((q) => q.id === "kg_ships_registry_gap"));
});

test("subgraph ego from entity includes mapsTo neighbor", () => {
  const g = buildSemanticaKgGraph();
  const entity = g.graph.nodes.find((n) => n.kind === "SemanticEntity");
  assert.ok(entity);
  const sub = buildSemanticaKgSubgraph({ center: entity.id, depth: 1, limit: 80 });
  assert.equal(sub.ok, true);
  assert.ok(sub.graph.nodes.length >= 2);
  assert.ok(sub.graph.edges.length >= 1);
});

test("subgraph search maritime returns jc3 or semantic hits", () => {
  const sub = buildSemanticaKgSubgraph({ q: "maritime", depth: 1, limit: 120 });
  assert.equal(sub.ok, true);
  assert.ok(sub.graph.nodes.length > 0);
});

test("resolveSemanticaKgEdge finds mapsTo edge", () => {
  const g = buildSemanticaKgGraph();
  const edge = g.graph.edges.find((e) => e.relation === "mapsTo");
  assert.ok(edge);
  const idx = g.graph.edges.indexOf(edge);
  const id = `${edge.from}|${edge.relation}|${edge.to}|${idx}`;
  const r = resolveSemanticaKgEdge(id);
  assert.equal(r.ok, true);
  assert.equal(r.edge.relation, "mapsTo");
  assert.ok(r.edge.metadata?.mapping_source);
});