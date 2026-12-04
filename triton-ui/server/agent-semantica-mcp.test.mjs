import test from "node:test";
import assert from "node:assert/strict";
import {
  buildTtydGraphViz,
  getSemanticaGraphSummary,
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