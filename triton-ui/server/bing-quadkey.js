/** Bing quadkey bounds (server-side; mirrors src/lib/bing-quadkey.ts). */

export function quadkeyToTileXY(quadkey) {
  let tileX = 0;
  let tileY = 0;
  const level = quadkey.length;
  for (let i = level; i > 0; i--) {
    const mask = 1 << (i - 1);
    const ch = quadkey.charAt(level - i);
    if (ch === "1" || ch === "3") tileX |= mask;
    if (ch === "2" || ch === "3") tileY |= mask;
  }
  return { x: tileX, y: tileY, level };
}

function tileXToLon(x, level) {
  const n = 2 ** level;
  return (x / n) * 360 - 180;
}

function tileYToLat(y, level) {
  const n = 2 ** level;
  const yMerc = Math.PI * (1 - (2 * y) / n);
  return (180 / Math.PI) * Math.atan(Math.sinh(yMerc));
}

export function quadkeyBounds(quadkey) {
  const { x, y, level } = quadkeyToTileXY(quadkey);
  return {
    west: tileXToLon(x, level),
    east: tileXToLon(x + 1, level),
    north: tileYToLat(y, level),
    south: tileYToLat(y + 1, level),
  };
}