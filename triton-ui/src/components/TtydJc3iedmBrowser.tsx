import { useEffect, useState } from "react";
import { fetchJson } from "../api";

type Jc3Class = {
  id: string;
  label: string;
  parent_id?: string | null;
  comment?: string;
  iri?: string;
};

type Props = {
  onPickClass?: (cls: Jc3Class) => void;
};

export function TtydJc3iedmBrowser({ onPickClass }: Props) {
  const [summary, setSummary] = useState<{ class_count?: number; bridge_mappings?: number } | null>(null);
  const [query, setQuery] = useState("");
  const [matches, setMatches] = useState<Jc3Class[]>([]);
  const [busy, setBusy] = useState(false);

  useEffect(() => {
    void fetchJson<{ class_count?: number; bridge_mappings?: number }>("/api/agents/jc3iedm/summary").then(
      setSummary
    );
  }, []);

  useEffect(() => {
    let cancelled = false;
    setBusy(true);
    const t = window.setTimeout(() => {
      void fetchJson<{ matches?: Jc3Class[] }>(
        `/api/agents/jc3iedm/classes?q=${encodeURIComponent(query)}&limit=30`
      ).then((res) => {
        if (!cancelled) {
          setMatches(res.matches ?? []);
          setBusy(false);
        }
      });
    }, 280);
    return () => {
      cancelled = true;
      window.clearTimeout(t);
    };
  }, [query]);

  return (
    <section className="panel dsc-jc3-browser" style={{ marginTop: 8 }}>
      <h2 className="panel-title" style={{ marginBottom: 4 }}>
        JC3IEDM (DISO)
      </h2>
      <p className="text-muted" style={{ fontSize: 11, marginTop: 0 }}>
        NATO STANAG 5525 C2 exchange model · {summary?.class_count?.toLocaleString("de-DE") ?? "…"} Klassen ·{" "}
        {summary?.bridge_mappings ?? "…"} Triton-Brücken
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
            <button
              type="button"
              className="linkish"
              onClick={() =>
                onPickClass?.(c) ??
                undefined
              }
            >
              <span className="mono">{c.id}</span>
            </button>
            <div className="text-muted" style={{ fontSize: 10 }}>
              {c.label}
              {c.parent_id ? ` · ⊂ ${c.parent_id}` : ""}
            </div>
          </li>
        ))}
      </ul>
      {busy ? <p className="text-muted" style={{ fontSize: 10 }}>…</p> : null}
    </section>
  );
}