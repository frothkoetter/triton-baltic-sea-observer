/**
 * Values safe for JSON.stringify (Express res.json) — Trino/Impala may yield BigInt.
 */
export function sanitizeForJson(value) {
  if (value === null || value === undefined) return value;
  if (typeof value === "bigint") return Number(value);
  if (typeof value !== "object") return value;
  if (Array.isArray(value)) return value.map(sanitizeForJson);
  if (value instanceof Date) return value.toISOString();
  const out = {};
  for (const [k, v] of Object.entries(value)) {
    out[k] = sanitizeForJson(v);
  }
  return out;
}