import assert from "node:assert/strict";
import test from "node:test";
import { isMaritimeCoastalQuadkey } from "./coastal-tile-filter.js";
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