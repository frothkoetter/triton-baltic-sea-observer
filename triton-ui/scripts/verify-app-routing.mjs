/**
 * Regression: every Analysen tab hash must keep top-level zone `analysen`.
 * Logic mirrored from src/lib/app-routing.ts — update both when adding tabs.
 */
const ANALYSEN_TAB_IDS = [
  "fleet",
  "rus",
  "ais",
  "outliers",
  "data-quality",
  "sanctions",
  "buoys",
  "restricted",
];

function zoneFromLocationHash(rawHash) {
  const h = rawHash.replace(/^#/, "");
  if (h === "proximity") return "lagebild";
  if (h === "sql" || h === "trino") return "trino";
  if (h === "analysen" || h.startsWith("analysen/")) return "analysen";
  if (h === "lidar") return "lidar";
  if (h === "das") return "das";
  if (h === "socmint") return "socmint";
  if (h === "sitrep") return "sitrep";
  if (h === "agents") return "agents";
  if (h === "nba") return "nba";
  return "lagebild";
}

function analysenTabFromLocationHash(rawHash) {
  const h = rawHash.replace(/^#/, "");
  if (!h.startsWith("analysen/")) return null;
  const sub = h.slice("analysen/".length).split("/")[0];
  return ANALYSEN_TAB_IDS.includes(sub) ? sub : null;
}

let failed = 0;

for (const tab of ANALYSEN_TAB_IDS) {
  const hash = `#analysen/${tab}`;
  const zone = zoneFromLocationHash(hash);
  const parsed = analysenTabFromLocationHash(hash);
  if (zone !== "analysen") {
    console.error(`FAIL ${hash}: zone=${zone} (expected analysen)`);
    failed++;
  }
  if (parsed !== tab) {
    console.error(`FAIL ${hash}: tab=${parsed} (expected ${tab})`);
    failed++;
  }
}

if (zoneFromLocationHash("#analysen") !== "analysen") {
  console.error("FAIL #analysen zone");
  failed++;
}

if (zoneFromLocationHash("#sql") !== "trino") {
  console.error("FAIL #sql should open trino zone");
  failed++;
}
if (zoneFromLocationHash("#trino") !== "trino") {
  console.error("FAIL #trino zone");
  failed++;
}
if (analysenTabFromLocationHash("#analysen") !== null) {
  console.error("FAIL #analysen should not parse a tab");
  failed++;
}

if (failed) {
  console.error(`verify-app-routing: ${failed} failure(s)`);
  process.exit(1);
}
console.log(`verify-app-routing: OK (${ANALYSEN_TAB_IDS.length} Analysen tabs + base hash)`);