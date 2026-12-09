import { useEffect, useState } from "react";
import { fetchJson } from "../api";

type PhysicalTable = {
  table: string;
  qualified?: string;
  columns?: Array<{
    column: string;
    triton_semantic?: string;
    jc3iedm_datum?: string;
    note?: string;
  }>;
};

type PhysicalMatch = {
  jc3iedm_class: string;
  triton_class?: string | null;
  mapping_kind?: string;
  tables?: PhysicalTable[];
};

type Jc3Class = {
  id: string;
  label: string;
  parent_id?: string | null;
  comment?: string;
  iri?: string;
  physical?: {
    triton_class?: string | null;
    mapping_kind?: string;
    tables?: Array<{ table: string; column_count?: number; columns?: string[] }>;
  };
};

type Props = {
  onPickClass?: (cls: Jc3Class, physical?: PhysicalMatch | null) => void;
};

export function TtydJc3iedmBrowser({ onPickClass }: Props) {
  const [summary, setSummary] = useState<{
    class_count?: number;
    bridge_mappings?: number;
    physical_map_classes?: number;
  } | null>(null);
  const [query, setQuery] = useState("");
  const [matches, setMatches] = useState<Jc3Class[]>([]);
  const [busy, setBusy] = useState(false);
  const [selected, setSelected] = useState<Jc3Class | null>(null);
  const [physicalDetail, setPhysicalDetail] = useState<PhysicalMatch | null>(null);
  const [physicalBusy, setPhysicalBusy] = useState(false);
  const [searchError, setSearchError] = useState("");

  useEffect(() => {
    void fetchJson<{
      class_count?: number;
      bridge_mappings?: number;
      physical_map_classes?: number;
    }>("/api/agents/jc3iedm/summary").then(setSummary);
  }, []);

  useEffect(() => {
    let cancelled = false;
    setBusy(true);
    setSearchError("");
    const t = window.setTimeout(() => {
      void fetchJson<{ ok?: boolean; error?: string; matches?: Jc3Class[] }>(
        `/api/agents/jc3iedm/classes?q=${encodeURIComponent(query)}&limit=30`
      ).then((res) => {
        if (!cancelled) {
          if (res.ok === false) {
            setSearchError(res.error ?? "JC3IEDM-Index nicht geladen");
            setMatches([]);
          } else {
            setMatches(res.matches ?? []);
          }
          setBusy(false);
        }
      });
    }, 280);
    return () => {
      cancelled = true;
      window.clearTimeout(t);
    };
  }, [query]);

  async function pickClass(c: Jc3Class) {
    setSelected(c);
    setPhysicalDetail(null);
    setPhysicalBusy(true);
    try {
      const res = await fetchJson<{ ok?: boolean; match?: PhysicalMatch | null }>(
        `/api/agents/jc3iedm/physical-map?jc3_class=${encodeURIComponent(c.id)}`
      );
      const match = res.match ?? null;
      setPhysicalDetail(match);
      onPickClass?.(c, match);
    } finally {
      setPhysicalBusy(false);
    }
  }

  return (
    <section className="panel dsc-jc3-browser" style={{ marginTop: 8 }}>
      <h2 className="panel-title" style={{ marginBottom: 4 }}>
        JC3IEDM (DISO)
      </h2>
      <p className="text-muted" style={{ fontSize: 11, marginTop: 0 }}>
        NATO STANAG 5525 C2 exchange model · {summary?.class_count?.toLocaleString("de-DE") ?? "…"} Klassen ·{" "}
        {summary?.bridge_mappings ?? "…"} Brücken · {summary?.physical_map_classes ?? "…"} mit Trino-Mapping
      </p>
      <input
        type="search"
        className="dsc-jc3-search"
        placeholder="Klasse suchen (z. B. Maritime, UNIT, ACTION-EVENT)…"
        value={query}
        onChange={(e) => setQuery(e.target.value)}
        aria-label="JC3IEDM Klassensuche"
      />
      <ul className="agent-ontology-list" style={{ maxHeight: 220, overflowY: "auto" }}>
        {matches.map((c) => (
          <li key={c.id}>
            <button type="button" className="linkish" onClick={() => void pickClass(c)}>
              <span className="mono">{c.id}</span>
            </button>
            <div className="text-muted" style={{ fontSize: 10 }}>
              {c.label}
              {c.parent_id ? ` · ⊂ ${c.parent_id}` : ""}
              {c.physical?.tables?.length ? (
                <span>
                  {" "}
                  · {c.physical.tables.map((t) => t.table).join(", ")}
                </span>
              ) : null}
            </div>
          </li>
        ))}
      </ul>
      {busy ? <p className="text-muted" style={{ fontSize: 10 }}>…</p> : null}
      {searchError ? (
        <p className="error-box" style={{ fontSize: 10, marginTop: 6 }}>
          {searchError}
        </p>
      ) : null}
      {!busy && !searchError && query.trim() && matches.length === 0 ? (
        <p className="text-muted" style={{ fontSize: 10, marginTop: 6 }}>
          Keine Treffer für „{query.trim()}“.
        </p>
      ) : null}

      {selected ? (
        <div className="dsc-jc3-detail" style={{ marginTop: 8, fontSize: 11 }}>
          <div className="mono" style={{ fontWeight: 600 }}>
            {selected.id}
          </div>
          <div className="text-muted">{selected.label}</div>
          {physicalBusy ? <p className="text-muted">Lade Tabellen-Mapping…</p> : null}
          {!physicalBusy && physicalDetail?.tables?.length ? (
            <ul className="agent-ontology-list" style={{ maxHeight: 200, overflowY: "auto", marginTop: 6 }}>
              {physicalDetail.tables.map((tb) => (
                <li key={tb.table}>
                  <span className="mono">{tb.qualified ?? `defense.${tb.table}`}</span>
                  {physicalDetail.triton_class ? (
                    <div className="text-muted" style={{ fontSize: 10 }}>
                      Triton: {physicalDetail.triton_class}
                      {physicalDetail.mapping_kind ? ` · ${physicalDetail.mapping_kind}` : ""}
                    </div>
                  ) : null}
                  <div style={{ marginTop: 4, display: "flex", flexWrap: "wrap", gap: 4 }}>
                    {(tb.columns ?? []).map((col) => (
                      <span
                        key={col.column}
                        className="dsc-chip mono"
                        title={
                          [
                            col.triton_semantic ? `semantic: ${col.triton_semantic}` : "",
                            col.jc3iedm_datum ? `JC3 datum: ${col.jc3iedm_datum}` : "",
                            col.note ?? "",
                          ]
                            .filter(Boolean)
                            .join(" · ") || col.column
                        }
                      >
                        {col.column}
                      </span>
                    ))}
                  </div>
                </li>
              ))}
            </ul>
          ) : null}
          {!physicalBusy && selected && !physicalDetail?.tables?.length ? (
            <p className="text-muted" style={{ marginTop: 6 }}>
              Kein kuratiertes Trino-Mapping für diese Klasse (nur in OWL-Index).
            </p>
          ) : null}
        </div>
      ) : null}
    </section>
  );
}