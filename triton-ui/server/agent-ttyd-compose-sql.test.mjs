import test from "node:test";
import assert from "node:assert/strict";
import { parseQuerySlots, tryComposeDynamicSql, enrichMappingPlan } from "./agent-ttyd-compose-sql.js";
import { resolveOntologyIntent } from "./agent-ttyd.js";
import { loadOntologyBundle } from "./agent-ttyd-ontology-config.js";

test("parseQuerySlots civilian 20km Kiel", () => {
  const bundle = loadOntologyBundle();
  const slots = parseQuerySlots("Anzahl der zivilen Schiffe in der Nähe von 20 km vom Hafen Kiel", bundle.thresholds);
  assert.equal(slots.harbour_name, "Kiel");
  assert.equal(slots.radius_m, 20000);
  assert.equal(slots.output, "count");
  assert.equal(slots.vessel_segment, "civilian");
});

test("tryComposeDynamicSql harbour count", () => {
  const resolved = resolveOntologyIntent("Anzahl zivile Schiffe 20 km Kiel");
  assert.equal(resolved.ok, true);
  const plan = { tables: ["ships", "ais_events_ice", "baltic_sea_harbours"], kdm_classes: resolved.example.classes };
  const out = tryComposeDynamicSql({
    text: "Anzahl zivile Schiffe 20 km Kiel",
    mappingPlan: plan,
    classIds: resolved.example.classes,
  });
  assert.equal(out.ok, true);
  assert.match(out.sql, /COUNT\(DISTINCT l\.mmsi\)/i);
  assert.match(out.sql, /20000/);
  assert.match(out.sql, /Kiel/);
});

test("parseQuerySlots Fregatte Bayern position", () => {
  const bundle = loadOntologyBundle();
  const slots = parseQuerySlots("wo befindet sich die Fregatte Bayern", bundle.thresholds);
  assert.equal(slots.unit_search, "bayern");
  assert.equal(slots.naval_unit_query, true);
  assert.equal(slots.unit_position_query, true);
  assert.equal(slots.harbour_name, null);
});

test("golden chip description ohne Einheitsname", () => {
  const chip =
    "Position einer deutschen Marineeinheit (german_navy_fleet + marine_vessel_status / AIS)";
  const resolved = resolveOntologyIntent(chip);
  assert.equal(resolved.ok, true);
  assert.equal(resolved.example.id, "gq_naval_unit_position");
  const out = tryComposeDynamicSql({
    text: chip,
    mappingPlan: {
      example_id: "gq_naval_unit_position",
      tables: ["german_navy_fleet", "marine_vessel_status"],
      kdm_classes: resolved.example.classes,
    },
    classIds: resolved.example.classes,
  });
  assert.equal(out.ok, true);
  assert.equal(out.template_id, "dynamic_naval_fleet_positions");
});

test("tryComposeDynamicSql naval unit bayern", () => {
  const text = "wo befindet sich die Fregatte Bayern";
  const resolved = resolveOntologyIntent(text);
  assert.equal(resolved.ok, true);
  const out = tryComposeDynamicSql({
    text,
    mappingPlan: { tables: ["german_navy_fleet", "marine_vessel_status"], kdm_classes: resolved.example.classes },
    classIds: resolved.example.classes,
  });
  assert.equal(out.ok, true);
  assert.equal(out.template_id, "dynamic_naval_unit_position");
  assert.match(out.sql, /german_navy_fleet/i);
  assert.match(out.sql, /bayern/i);
  assert.match(out.sql, /cast\(a\.mmsi AS varchar\)/i);
  assert.doesNotMatch(out.sql, /\ba\.sog\b/i);
});

test("surveillance areas and violations 24h dynamic SQL", () => {
  const text = "überwachungsgebiete und Verletzungen der letzten 24 Stunden";
  const resolved = resolveOntologyIntent(text);
  assert.equal(resolved.ok, true);
  const out = tryComposeDynamicSql({
    text,
    mappingPlan: {
      tables: ["observation_areas"],
      views: ["area_violation"],
      joins: [{ id: "violatesArea" }],
      kdm_classes: resolved.example.classes,
    },
    classIds: resolved.example.classes,
  });
  assert.equal(out.ok, true);
  assert.equal(out.template_id, "dynamic_area_violation_surveillance");
  assert.match(out.sql, /area_violation av/i);
  assert.match(out.sql, /observation_areas oa/i);
  assert.match(out.sql, /interval '24' hour/i);
});

test("parseQuerySlots container ships 50km Kiel with full name", () => {
  const bundle = loadOntologyBundle();
  const slots = parseQuerySlots(
    "zeige die Containerschiffe mit vollem Namen die 50 km von Kiel entfernt sind",
    bundle.thresholds,
  );
  assert.equal(slots.harbour_name, "Kiel");
  assert.equal(slots.radius_m, 50000);
  assert.deepEqual(slots.vessel_type_like, ["%container%"]);
  assert.equal(slots.require_ship_name, true);
  assert.equal(slots.vessel_segment, "any");
});

test("tryComposeDynamicSql filters container near Kiel", () => {
  const text = "zeige die Containerschiffe mit vollem Namen die 50 km von Kiel entfernt sind";
  const resolved = resolveOntologyIntent(text);
  assert.equal(resolved.ok, true);
  assert.equal(resolved.example.id, "gq_container_near_harbour");
  const out = tryComposeDynamicSql({
    text,
    mappingPlan: {
      tables: ["ships", "ais_events_ice", "baltic_sea_harbours"],
      kdm_classes: resolved.example.classes,
    },
    classIds: resolved.example.classes,
  });
  assert.equal(out.ok, true);
  assert.match(out.sql, /%container%/i);
  assert.match(out.sql, /50000/);
  assert.match(out.sql, /ship_name IS NOT NULL/i);
  assert.match(out.sql, /Kiel/);
  assert.doesNotMatch(out.sql, /NOT LIKE '%fish%'/i);
});

test("enrichMappingPlan adds joins and spatial", () => {
  const bundle = loadOntologyBundle();
  const slots = parseQuerySlots("Schiffe nahe Rostock 15 km", bundle.thresholds);
  const plan = enrichMappingPlan(
    { tables: [], views: [], kdm_classes: ["MaritimePlatform", "PortFacility"] },
    ["MaritimePlatform", "PortFacility", "AISTrackReport"],
    slots,
    bundle,
  );
  assert.ok(plan.joins?.length >= 1);
  assert.equal(plan.spatial?.harbour_name, "Rostock");
  assert.equal(plan.schema, "triton-mapping-plan/2");
});