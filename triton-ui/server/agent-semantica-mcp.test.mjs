import test from "node:test";
import assert from "node:assert/strict";
import {
  buildFullTtydGraphViz,
  buildTtydGraphViz,
  getSemanticaGraphSummary,
  searchSemanticaGraph,
  snapshotKgFile,
  semanticaEnvPaths,
} from "./agent-semantica-mcp.js";

test("buildTtydGraphViz returns highlighted ontology/table subgraph", () => {
  const out = buildTtydGraphViz({
    classIds: ["SanctionedMaritimePlatform", "AISTrackReport"],
    ontologyBindings: [
      { ontology_class: "SanctionedMaritimePlatform", table: "sanctioned_vessels", columns: ["vessel_name"] },
      { ontology_class: "AISTrackReport", table: "ais_events_ice", columns: ["mmsi"] },
    ],
    kgCompare: { tables_in_both: ["sanctioned_vessels", "ais_events_ice"] },
  });

  assert.equal(out.ok, true);
  assert.equal(out.schema, "triton-ttyd-graph-viz/1");
  assert.ok(out.entities.some((entity) => entity.id.includes("#SanctionedMaritimePlatform")));
  assert.ok(out.entities.some((entity) => entity.metadata?.table_name === "sanctioned_vessels"));
  assert.ok(out.relationships.some((rel) => rel.label === "mapsToPhysicalTable"));
  assert.ok(out.highlight_path.length >= 2);
});

test("buildFullTtydGraphViz exports complete KG", () => {
  const out = buildFullTtydGraphViz();
  assert.equal(out.ok, true);
  assert.equal(out.scope, "full");
  assert.ok(out.entities.length >= 100);
  assert.ok(out.relationships.length >= 150);
  assert.ok(out.entities.some((e) => e.type === "OntologyClass"));
  assert.ok(out.entities.some((e) => e.type === "DatabaseTable"));
});

test("semantica paths point at defense bundle", () => {
  const p = semanticaEnvPaths();
  assert.match(p.SEMANTICA_KG_PATH, /triton_defense_graph\.json$/);
  assert.match(p.SEMANTICA_MAPPING_CONFIG, /defense_r2rml_db_mapping\.yaml$/);
});

test("kg snapshot has ontology classes", () => {
  const p = semanticaEnvPaths();
  const snap = snapshotKgFile(p.SEMANTICA_KG_PATH);
  assert.ok(snap.ontology_class_count >= 10);
  assert.ok(snap.database_table_count >= 5);
});

test("graph summary fallback ok", () => {
  const s = getSemanticaGraphSummary();
  assert.equal(s.ok, true);
  assert.ok(s.node_count > 40);
});

test("search graph finds sanctioned concept and table", () => {
  const out = searchSemanticaGraph("sanctioned vessels", { limit: 5 });
  assert.equal(out.ok, true);
  assert.ok(out.matches.length > 0);
  assert.ok(out.matches.some((match) => String(match.label).toLowerCase().includes("sanction")));
});