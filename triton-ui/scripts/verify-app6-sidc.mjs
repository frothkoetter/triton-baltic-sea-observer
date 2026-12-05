#!/usr/bin/env node
/** Smoke: all fleet SIDC codes render via milsymbol. */
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import ms from "milsymbol";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const catalog = JSON.parse(
  fs.readFileSync(path.join(__dirname, "../src/data/app6-fleet-sidc.json"), "utf8"),
);

const codes = new Set();
for (const row of Object.values(catalog.by_unit_class)) {
  codes.add(row.friend);
  codes.add(row.hostile);
}
for (const v of Object.values(catalog.defaults)) codes.add(v);

let failed = 0;
for (const sidc of codes) {
  const sym = new ms.Symbol(sidc, { size: 40, direction: 45 });
  if (!sym.isValid()) {
    console.error("INVALID", sidc);
    failed += 1;
  }
}
if (failed) process.exit(1);
console.log(`OK ${codes.size} SIDC codes`);