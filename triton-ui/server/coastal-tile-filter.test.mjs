import assert from "node:assert/strict";
import test from "node:test";
import {
  filterWeatherMap,
  isMaritimeCoastalQuadkey,
  isMaritimeCoastalWeatherCell,
} from "./coastal-tile-filter.js";
import { quadkeyBounds } from "./bing-quadkey.js";

function qkAt(lat, lon, level = 11) {
  // duplicate latLonToTileXY from bing-quadkey minimal
  const latRad = (lat * Math.PI) / 180;
  const n = 2 ** level;
  const x = Math.floor(((lon + 180) / 360) * n);
  const y = Math.floor(
    ((1 - Math.log(Math.tan(latRad) + 1 / Math.cos(latRad)) / Math.PI) / 2) * n
  );
  let key = "";
  for (let i = level; i > 0; i--) {
    let digit = 0;
    const mask = 1 << (i - 1);
    if ((x & mask) !== 0) digit += 1;
    if ((y & mask) !== 0) digit += 2;
    key += String(digit);
  }
  return key;
}

test("open Baltic water tile is kept", () => {
  const qk = qkAt(57.5, 20.0);
  assert.equal(isMaritimeCoastalQuadkey(qk), true);
});

test("Finland interior tile is dropped", () => {
  const qk = qkAt(62.4, 25.7);
  assert.equal(isMaritimeCoastalQuadkey(qk), false);
});

test("Sweden interior away from coast is dropped", () => {
  const qk = qkAt(59.3, 16.5);
  assert.equal(isMaritimeCoastalQuadkey(qk), false);
});

test("quadkeyBounds parses", () => {
  const b = quadkeyBounds(qkAt(54.3, 10.1));
  assert.ok(b.north > b.south);
});

test("open Baltic weather cell is kept", () => {
  assert.equal(isMaritimeCoastalWeatherCell(57.5, 20.0, 1 / 3), true);
});

test("Finland interior weather cell is dropped", () => {
  assert.equal(isMaritimeCoastalWeatherCell(62.4, 25.7, 1 / 3), false);
});

test("filterWeatherMap removes inland theater cells", () => {
  const map = {
    resolution_deg: 1 / 3,
    cells: [
      { lat: 57.5, lon: 20.0 },
      { lat: 62.4, lon: 25.7 },
    ],
  };
  const out = filterWeatherMap(map);
  assert.equal(out.cells.length, 1);
  assert.equal(out.cells[0].lon, 20.0);
  assert.equal(out.coastal_filter.applied, true);
});