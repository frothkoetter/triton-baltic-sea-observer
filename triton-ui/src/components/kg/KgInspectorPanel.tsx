import { useEffect, useState } from "react";
import { fetchJson } from "../../api";
import type { KgVizEntity, KgVizRelationship } from "../../lib/semantica-kg-graph";
import { KG_TYPE_LABELS } from "../../lib/kg-viz-theme";

export type KgSelection =
  | { kind: "node"; entity: KgVizEntity }
  | { kind: "edge"; edge: KgVizRelationship; source?: KgVizEntity; target?: KgVizEntity }
  | { kind: "none" };

type KgSqlMeta = { id: string; label: string; description?: string };

type Props = {
  selection: KgSelection;
  onAskTtyd?: (text: string) => void;
  onClear?: () => void;
};

export function KgInspectorPanel({ selection, onAskTtyd, onClear }: Props) {
  const [queries, setQueries] = useState<KgSqlMeta[]>([]);
  const [edgeMeta, setEdgeMeta] = useState<Record<string, unknown> | null>(null);
  const [sqlBusy, setSqlBusy] = useState("");
  const [sqlPreview, setSqlPreview] = useState<{ columns?: string[]; rows?: unknown[][]; error?: string } | null>(
    null
  );

  useEffect(() => {
    setSqlPreview(null);
    if (selection.kind !== "node") {
      setQueries([]);
      return;
    }
    let cancelled = false;
    void (async () => {
      try {
        const res = await fetchJson<{ ok?: boolean; kg_sql_queries?: KgSqlMeta[] }>(
          `/api/agents/kg-graph/node/${encodeURIComponent(selection.entity.id)}`
        );
        if (!cancelled) setQueries(res.kg_sql_queries ?? []);
      } catch {
        if (!cancelled) setQueries([]);
      }
    })();
    return () => {
      cancelled = true;
    };
  }, [selection]);

  useEffect(() => {
    setEdgeMeta(null);
    if (selection.kind !== "edge" || !selection.edge.id) return;
    let cancelled = false;
    void (async () => {
      try {
        const res = await fetchJson<{ ok?: boolean; edge?: { metadata?: Record<string, unknown> } }>(
          `/api/agents/kg-graph/edge/${encodeURIComponent(selection.edge.id)}`
        );
        if (!cancelled) setEdgeMeta(res.edge?.metadata ?? null);
      } catch {
        /* ignore */
      }
    })();
    return () => {
      cancelled = true;
    };
  }, [selection]);

  async function runKgSql(queryId: string) {
    setSqlBusy(queryId);
    setSqlPreview(null);
    try {
      const res = await fetchJson<{
        ok?: boolean;
        columns?: string[];
        rows?: unknown[][];
        error?: string;
      }>(`/api/agents/kg-sql/${encodeURIComponent(queryId)}/run`, { method: "POST" });
      setSqlPreview({
        columns: res.columns,
        rows: res.rows?.slice(0, 8),
        error: res.error,
      });
    } catch (e) {
      setSqlPreview({ error: String(e) });
    } finally {
      setSqlBusy("");
    }
  }

  if (selection.kind === "none") {
    return (
      <aside className="kg-inspector panel" aria-live="polite">
        <h3 className="kg-inspector-title">Inspector</h3>
        <p className="text-muted" style={{ fontSize: 12, margin: 0 }}>
          Knoten oder Kante wählen. Tastatur: <span className="mono">Esc</span> abwählen, <span className="mono">/</span>{" "}
          Suche.
        </p>
      </aside>
    );
  }

  if (selection.kind === "edge") {
    const { edge, source, target } = selection;
    return (
      <aside className="kg-inspector panel" aria-live="polite">
        <div className="kg-inspector-head">
          <h3 className="kg-inspector-title">Kante</h3>
          {onClear ? (
            <button type="button" className="linkish" onClick={onClear}>
              Schließen
            </button>
          ) : null}
        </div>
        <p className="kg-inspector-relation mono">{edge.label}</p>
        <dl className="kg-inspector-dl">
          <dt>Von</dt>
          <dd>
            {source?.label ?? edge.source}
            {source ? (
              <span className="kg-type-badge">{KG_TYPE_LABELS[source.type] ?? source.type}</span>
            ) : null}
          </dd>
          <dt>Nach</dt>
          <dd>
            {target?.label ?? edge.target}
            {target ? <span className="kg-type-badge">{KG_TYPE_LABELS[target.type] ?? target.type}</span> : null}
          </dd>
          {edgeMeta?.mapping_source ? (
            <>
              <dt>Mapping</dt>
              <dd className="mono" style={{ fontSize: 10 }}>
                {String(edgeMeta.mapping_source)}
              </dd>
            </>
          ) : null}
        </dl>
        {onAskTtyd ? (
          <button
            type="button"
            className="chip chip-sm"
            onClick={() =>
              onAskTtyd(
                `Erkläre die KG-Kante ${edge.label} von ${source?.label ?? edge.source} nach ${target?.label ?? edge.target} (Trino/Ontologie-Mapping).`
              )
            }
          >
            Frage an TTYD
          </button>
        ) : null}
      </aside>
    );
  }

  const e = selection.entity;
  const md = e.metadata ?? {};
  const table =
    typeof md.table_name === "string" ? md.table_name : typeof md.table === "string" ? md.table : null;

  return (
    <aside className="kg-inspector panel" aria-live="polite">
      <div className="kg-inspector-head">
        <h3 className="kg-inspector-title">{e.label}</h3>
        {onClear ? (
          <button type="button" className="linkish" onClick={onClear}>
            Schließen
          </button>
        ) : null}
      </div>
      <span className="kg-type-badge kg-type-badge--lg">{KG_TYPE_LABELS[e.type] ?? e.type}</span>
      <dl className="kg-inspector-dl">
        <dt>ID</dt>
        <dd className="mono" style={{ fontSize: 10 }}>
          {e.id}
        </dd>
        {typeof md.iri === "string" ? (
          <>
            <dt>IRI</dt>
            <dd className="mono" style={{ fontSize: 10 }}>
              {md.iri}
            </dd>
          </>
        ) : null}
        {typeof md.jc3iedm_id === "string" ? (
          <>
            <dt>JC3IEDM</dt>
            <dd className="mono">{md.jc3iedm_id}</dd>
          </>
        ) : null}
        {typeof md.kdm_class === "string" ? (
          <>
            <dt>KDM</dt>
            <dd className="mono">{md.kdm_class}</dd>
          </>
        ) : null}
        {table ? (
          <>
            <dt>Trino</dt>
            <dd className="mono">defense.{table}</dd>
          </>
        ) : null}
        {typeof md.role === "string" ? (
          <>
            <dt>Rolle</dt>
            <dd>{md.role}</dd>
          </>
        ) : null}
      </dl>
      {queries.length ? (
        <div className="kg-inspector-sql">
          <h4 className="kg-inspector-sub">Evidence SQL</h4>
          <ul className="kg-inspector-query-list">
            {queries.map((q) => (
              <li key={q.id}>
                <button
                  type="button"
                  className="chip chip-sm"
                  disabled={sqlBusy === q.id}
                  onClick={() => void runKgSql(q.id)}
                >
                  {sqlBusy === q.id ? "…" : "Ausführen"}
                </button>
                <span>{q.label}</span>
              </li>
            ))}
          </ul>
          {sqlPreview ? (
            <pre className="kg-inspector-sql-pre text-muted">
              {sqlPreview.error
                ? sqlPreview.error
                : `${(sqlPreview.columns ?? []).join(" | ")}\n${(sqlPreview.rows ?? [])
                    .map((row) => (Array.isArray(row) ? row.join(" | ") : String(row)))
                    .join("\n")}`}
            </pre>
          ) : null}
        </div>
      ) : null}
      {onAskTtyd ? (
        <button
          type="button"
          className="chip chip-sm"
          style={{ marginTop: 8 }}
          onClick={() =>
            onAskTtyd(`Erkläre den KG-Knoten ${e.label} (${KG_TYPE_LABELS[e.type] ?? e.type}) im Triton-Semantica-KG.`)
          }
        >
          Frage an TTYD
        </button>
      ) : null}
    </aside>
  );
}