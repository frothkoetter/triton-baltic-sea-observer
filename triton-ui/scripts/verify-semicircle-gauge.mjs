import assert from "node:assert/strict";

function socmintTrustPercent(corroborated, total) {
  if (total <= 0) return null;
  return (corroborated / total) * 100;
}

function socmintIwPercent(disinfo, total) {
  if (total <= 0) return null;
  return (disinfo / total) * 100;
}

assert.equal(socmintTrustPercent(3, 10), 30);
assert.equal(socmintIwPercent(1, 4), 25);
assert.equal(socmintTrustPercent(0, 0), null);

console.log("verify-semicircle-gauge: OK");