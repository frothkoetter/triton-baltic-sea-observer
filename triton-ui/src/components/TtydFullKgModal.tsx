import { useEffect, useState } from "react";
import { fetchJson } from "../api";
import {
  normalizeSemanticaKgGraph,
  type KgVizEntity,
  type SemanticaKgApiGraph,
} from "../lib/semantica-kg-graph";
import { TtydKgGraphView } from "./TtydKgGraphView";

type Props = {
  open: boolean;
  onClose: () => void;
  onSelectNode?: (entity: KgVizEntity) => void;
};

export function TtydFullKgModal({ open, onClose, onSelectNode }: Props) {
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState("");
  const [meta, setMeta] = useState<{ version?: string; namespace?: string }>({});
  const [graph, setGraph] = useState<ReturnType<typeof normalizeSemanticaKgGraph> | null>(null);

  useEffect(() => {
    if (!open) return;
    let cancelled = false;
    setLoading(true);
    setError("");
    void (async () => {
      try {
        const res = await fetchJson<{ graph?: SemanticaKgApiGraph }>("/api/agents/kg-graph");
        if (cancelled) return;
        const g = res.graph ?? {};
        setMeta({ version: g.ontology_version, namespace: g.namespace });
        setGraph(normalizeSemanticaKgGraph(g));
      } catch (e) {
        if (!cancelled) setError(String(e));
      } finally {
        if (!cancelled) setLoading(false);
      }
    })();
    return () => {
      cancelled = true;
    };
  }, [open]);

  useEffect(() => {
    if (!open) return;
    const onKey = (e: KeyboardEvent) => {
      if (e.key === "Escape") onClose();
    };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, [open, onClose]);

  if (!open) return null;

  return (
    <div className="dsc-kg-modal-backdrop" role="presentation" onClick={onClose}>
      <div
        className="dsc-kg-modal panel"
        role="dialog"
        aria-modal="true"
        aria-labelledby="dsc-kg-modal-title"
        onClick={(e) => e.stopPropagation()}
      >
        <header className="dsc-kg-modal-head">
          <div>
            <h2 id="dsc-kg-modal-title" className="panel-title" style={{ marginBottom: 4 }}>
              Semantica Knowledge Graph
            </h2>
            <p className="text-muted" style={{ margin: 0, fontSize: 11 }}>
              Triton-Seed (<span className="mono">baltic_ontology.json</span>,{" "}
              <span className="mono">baltic_trino_mapping.json</span>) + DISO{" "}
              <span className="mono">JC3IEDM</span>‑Brücke (KDM ↔ STANAG 5525 ↔ Trino)
              {meta.version ? ` · v${meta.version}` : ""}
              {meta.namespace ? ` · ${meta.namespace}` : ""}
            </p>
          </div>
          <button type="button" className="chip chip-sm" onClick={onClose}>
            Schließen
          </button>
        </header>

        {loading ? <p className="text-muted">KG wird geladen…</p> : null}
        {error ? <div className="error-box">{error}</div> : null}

        {graph?.ok ? (
          <>
            <p className="text-muted" style={{ fontSize: 11, marginTop: 0 }}>
              {graph.entities.length} Knoten · {graph.relationships.length} Kanten — Semantica-Konzepte,{" "}
              <span className="mono">JC3IEDM</span>/<span className="mono">KDM</span>, Trino (
              <span className="mono">mapsTo</span>, <span className="mono">alignedWithJC3IEDM</span>,{" "}
              <span className="mono">groundedIn</span>)
            </p>
            <TtydKgGraphView
              graph={graph}
              layout="full"
              onSelectNode={(entity) => {
                onSelectNode?.(entity);
                onClose();
              }}
            />
          </>
        ) : null}

        {!loading && !error && graph && !graph.ok ? (
          <p className="text-muted">Keine KG-Knoten von der API geliefert.</p>
        ) : null}
      </div>
    </div>
  );
}