import test from "node:test";
import assert from "node:assert/strict";
import { runTtydAsk } from "./agent-ttyd-pipeline.js";

test("full pipeline fishing kiel mock", async () => {
  const mock = async () => ({
    ok: true,
    source: "mock",
    rows: [{ ship_name: "FV Test" }],
    columns: ["ship_name"],
  });
  const out = await runTtydAsk({
    text: "fishing vessels in vicinity of kiel port",
    queryWarehouse: mock,
  });
  assert.equal(out.ok, true);
  assert.equal(out.agents.ontology_mapper.example_id, "gq_fishing_kiel");
  assert.equal(out.agents.sql_executor.row_count, 1);
  assert.equal(out.graph_viz?.ok, true);
  assert.ok(out.graph_viz?.entities?.length > 0);
  assert.ok(out.graph_viz?.relationships?.length > 0);
  assert.equal(out.graph_search?.ok, true);
  assert.ok(out.graph_search?.matches?.length > 0);
});

test("pipeline golden chip marineeinheit mock", async () => {
  const mock = async () => ({
    ok: true,
    source: "mock",
    rows: [{ unit_name: "FGS Bayern" }],
    columns: ["unit_name"],
  });
  const out = await runTtydAsk({
    text:
      "Position einer deutschen Marineeinheit (german_navy_fleet + marine_vessel_status / AIS)",
    queryWarehouse: mock,
  });
  assert.equal(out.ok, true);
  assert.equal(out.agents.sql_executor.ok, true);
  assert.equal(out.agents.sql_executor.execution_mode, "dynamic_ontology_sql");
});

test("pipeline fregatte bayern position mock", async () => {
  const mock = async () => ({
    ok: true,
    source: "mock",
    rows: [{ unit_name: "FGS Bayern", latitude: 54.3, longitude: 10.1 }],
    columns: ["unit_name", "latitude", "longitude"],
  });
  const out = await runTtydAsk({
    text: "wo befindet sich die Fregatte Bayern",
    queryWarehouse: mock,
  });
  assert.equal(out.ok, true);
  assert.equal(out.agents.sql_executor.execution_mode, "dynamic_ontology_sql");
  assert.equal(out.agents.sql_executor.query_id, "dynamic_naval_unit_position");
});

test("dynamic ontology sql civilian kiel count", async () => {
  const mock = async () => ({
    ok: true,
    source: "mock",
    rows: [{ ship_count: 42 }],
    columns: ["ship_count"],
  });
  const out = await runTtydAsk({
    text: "Anzahl der zivilen Schiffe in der Nähe von 20 km vom Hafen Kiel",
    queryWarehouse: mock,
  });
  assert.equal(out.ok, true);
  assert.equal(out.agents.sql_executor.execution_mode, "dynamic_ontology_sql");
  assert.match(out.agents.sql_executor.sql ?? "", /COUNT\(DISTINCT/i);
  assert.equal(out.agents.ontology_mapper.mapping_plan?.schema, "triton-mapping-plan/2");
});