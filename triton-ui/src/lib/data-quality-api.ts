import { fetchJson } from "../api";
import type { DataQualitySummary } from "./dq-score";

export function normalizeDataQualityResponse(
  raw: DataQualitySummary & { ok?: boolean }
): DataQualitySummary {
  const { ok: _ok, ...summary } = raw;
  return summary;
}

export async function fetchDataQualitySummary(): Promise<DataQualitySummary> {
  const raw = await fetchJson<DataQualitySummary & { ok?: boolean }>("/api/data-quality");
  return normalizeDataQualityResponse(raw);
}