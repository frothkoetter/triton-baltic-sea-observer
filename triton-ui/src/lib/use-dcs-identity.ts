import { useCallback, useEffect, useState } from "react";
import { fetchJson } from "../api";
import type { DcsIdentityResponse } from "./dcs-identity";

export function useDcsIdentity() {
  const [data, setData] = useState<DcsIdentityResponse | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);

  const load = useCallback(async (refresh = false) => {
    setLoading(true);
    setError(null);
    try {
      const q = refresh ? "?refresh=1" : "";
      const res = await fetchJson<DcsIdentityResponse>(`/api/dcs/identity${q}`);
      if (!res.ok && res.error) throw new Error(res.error);
      setData(res);
      if (typeof window !== "undefined") {
        window.dispatchEvent(
          new CustomEvent("triton-dcs-identity-updated", { detail: { refresh } })
        );
      }
    } catch (e) {
      setError(String((e as Error).message || e));
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => {
    void load(false);
  }, [load]);

  return { data, loading, error, load };
}