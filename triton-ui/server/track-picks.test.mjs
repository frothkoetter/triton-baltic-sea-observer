import test from "node:test";
import assert from "node:assert/strict";
import { normalizeTrackMmsi, parseTrackPicksFromQuery } from "./track-picks.js";
import { buildAisTrackSql, buildGermanFleetTrackSql } from "./queries.js";

test("normalizeTrackMmsi trims numeric JSON floats", () => {
  assert.equal(normalizeTrackMmsi("123456007.0"), "123456007");
  assert.equal(normalizeTrackMmsi("MAR123411"), "MAR123411");
});

test("parseTrackPicksFromQuery reads tracks param", () => {
  const picks = parseTrackPicksFromQuery({
    tracks: "ais:123456007, deu_fleet:MAR123411",
  });
  assert.deepEqual(picks, [
    { kind: "ais", mmsi: "123456007" },
    { kind: "deu_fleet", mmsi: "MAR123411" },
  ]);
});

test("buildAisTrackSql filters by mmsi without ship_name predicate", () => {
  const sql = buildAisTrackSql({ hours: 24, aisMmsi: "123456007" });
  assert.match(sql, /CAST\(a\.mmsi AS varchar\) = '123456007'/);
  assert.doesNotMatch(sql, /ship_name IN/);
  assert.match(sql, /LIMIT 8000/);
});

test("buildGermanFleetTrackSql by mmsi uses LEFT JOIN fleet registry", () => {
  const sql = buildGermanFleetTrackSql({ hours: 24, deuFleetMmsi: "MAR123404" });
  assert.match(sql, /LEFT JOIN/);
  assert.match(sql, /CAST\(m\.mmsi AS varchar\) = 'MAR123404'/);
  assert.doesNotMatch(sql, /g\.name IN/);
});