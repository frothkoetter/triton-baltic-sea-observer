import { useCallback, useEffect, useState } from "react";
import { fetchJson } from "../api";
import { KgExplorerView } from "./kg/KgExplorerView";
import {
  normalizeSemanticaKgGraph,
  type KgVizEntity,
  type SemanticaKgApiGraph,
} from "../lib/semantica-kg-graph";

type Props = {
  open: boolean;
  onClose: () => void;
  onSelectNode?: (entity: KgVizEntity) => void;
  onAskTtyd?: (text: string) => void;
};

export function TtydFullKgModal({ open, onClose, onSelectNode, onAskTtyd }: Props) {
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState("");
  const [remoteQ, setRemoteQ] = useState("");
  const [meta, setMeta] = useState<{ version?: string; namespace?: string }>({});
  const [truncated, setTruncated] = useState(false);
  const [graph, setGraph] = useState<ReturnType<typeof normalizeSemanticaKgGraph> | null>(null);

  const loadGraph = useCallback(async (q: string) => {
    setLoading(true);
    setError("");
    try {
      const path = q.trim()
        ? `/api/agents/kg-graph?q=${encodeURIComponent(q.trim())}&depth=2&limit=220`
        : "/api/agents/kg-graph";
      const res = await fetchJson<{
        graph?: SemanticaKgApiGraph;
        truncated?: boolean;
        mode?: string;
      }>(path);
      const g = res.graph ?? {};
      setMeta({ version: g.ontology_version, namespace: g.namespace });
      setTruncated(Boolean(res.truncated));
      setGraph(normalizeSemanticaKgGraph(g));
    } catch (e) {
      setError(String(e));
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => {
    if (!open) {
      setRemoteQ("");
      return;
    }
    void loadGraph("");
  }, [open, loadGraph]);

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
        className="dsc-kg-modal panel dsc-kg-modal--explorer"
        role="dialog"
        aria-modal="true"
        aria-labelledby="dsc-kg-modal-title"
        onClick={(e) => e.stopPropagation()}
      >
        <header className="dsc-kg-modal-head">
          <div>
            <h2 id="dsc-kg-modal-title" className="panel-title" style={{ marginBottom: 4 }}>
              KG Explorer
            </h2>
            <p className="text-muted" style={{ margin: 0, fontSize: 11 }}>
              Semantica-Seed + DISO JC3IEDM · Inspector für Knoten/Kanten · Evidence-SQL
              {meta.version ? ` · v${meta.version}` : ""}
            </p>
          </div>
          <button type="button" className="chip chip-sm" onClick={onClose}>
            Schließen
          </button>
        </header>

        <motionRemoteSearch
          value={remoteQ}
          onChange={setRemoteQ}
          onSubmit={() => void loadGraph(remoteQ)}
          loading={loading}
        />

        {loading ? <p className="text-muted">KG wird geladen…</p> : null}
        {error ? <div className="error-box">{error}</div> : null}
        {truncated ? (
          <p className="text-muted" style={{ fontSize: 11 }}>
            Ergebnis gekürzt (Limit 220 Knoten) — Suche verfeinern.
          </p>
        ) : null}

        {graph?.ok ? (
          <KgExplorerView
            graph={graph}
            layoutPreset="full"
            onAskTtyd={(text) => {
              onAskTtyd?.(text);
              onClose();
            }}
            onSelectNodeLegacy={(entity) => {
              onSelectNode?.(entity);
              onClose();
            }}
            showInspector
          />
        ) : null}

        {!loading && !error && graph && !graph.ok ? (
          <p className="text-muted">Keine KG-Knoten für diese Suche.</p>
        ) : null}
      </div>
    </div>
  );
}

function motionRemoteSearch({
  value,
  onChange,
  onSubmit,
  loading,
}: {
  value: string;
  onChange: (v: string) => void;
  onSubmit: () => void;
  loading: boolean;
}) {
  return (
    <form
      className="kg-modal-remote-search"
      onSubmit={(e) => {
        e.preventDefault();
        onSubmit();
      }}
    >
      <input
        type="search"
        className="dsc-jc3-search"
        placeholder="JC3IEDM / KDM / Trino durchsuchen (API-Subgraph)…"
        value={value}
        onChange={(e) => onChange(e.target.value)}
        disabled={loading}
      />
      <button type="submit" className="chip chip-sm" disabled={loading}>
        Laden
      </button>
      {value ? (
        <button type="button" className="linkish" onClick={() => onChange("")}>
          Zurück zum Seed
        </button>
      ) : null}
    </form>
  );
}