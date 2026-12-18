import { useCallback, useEffect, useRef, useState } from "react";
import { fetchJson } from "../api";
import { SpeechInputButton } from "../components/SpeechInputButton";
import { TtydFullKgModal } from "../components/TtydFullKgModal";
import { TtydJc3iedmBrowser } from "../components/TtydJc3iedmBrowser";
import { TtydContextRail, type TtydRailTab } from "../components/TtydContextRail";
import { TtydKnowledgeGraphPanel } from "../components/TtydKnowledgeGraphPanel";
import type { KgVizEntity } from "../lib/semantica-kg-graph";
import { TtydResultCharts } from "../components/TtydResultCharts";
import { AgentConsolePage } from "./AgentConsole";
type TtydExample = {
  id: string;
  description_de?: string;
  chip_label_de?: string;
  ttyd_prompt_de?: string;
};
type ChatTurn = { role: "user" | "assistant"; content: string; payload?: TtydAskResponse };
type TtydAskResponse = {
  ok?: boolean;
  summary_de?: string;
  ontology_bindings?: { ontology_class: string; table: string; columns: string[] }[];
  graph_search?: {
    ok?: boolean;
    matches?: GraphEntity[];
  };
  graph_viz?: {
    ok?: boolean;
    entities?: { id: string; label: string; type: string; metadata?: Record<string, unknown> }[];
    relationships?: { id?: string; source: string; target: string; label: string }[];
    highlighted_node_ids?: string[];
    highlighted_edge_ids?: string[];
    highlight_path?: string[];
  };
  semantica_mcp?: {
    graph_summary?: { graph_ready_for_sql?: boolean; backend?: string; ontology_class_count?: number };
    sql_agent_hints?: string | null;
  };
  sql_validation?: { ok?: boolean; warnings?: string[] };
  kg_compare?: { overlap_count?: number; tables_in_both?: string[] };
  rag_search?: {
    ok?: boolean;
    retrieval_mode?: string;
    fallback_used?: boolean;
    hits?: {
      chunk_id: string;
      source_id: string;
      text: string;
      page_start?: number | null;
      score?: number;
      public_url?: string | null;
    }[];
  };
  rag_citations?: NonNullable<TtydAskResponse["rag_search"]>["hits"];
  agents?: {
    ontology_mapper?: {
      kdm_classes?: string[];
      kg_query_id?: string;
      reasoning_de?: string;
      intent_source?: string;
      mapping_plan?: {
        joins?: { id: string; from?: string; to?: string }[];
        filters?: { key: string; value: unknown }[];
        spatial?: { harbour_name?: string; radius_m?: number };
        sql_mode?: string;
      };
    };
    sql_executor?: {
      ok?: boolean;
      sql?: string;
      source?: string;
      execution_mode?: string;
      row_count?: number;
      columns?: string[];
      rows?: Record<string, unknown>[];
      error?: string;
    };
  };
};

function AssistantCard({ payload }: { payload: TtydAskResponse }) {
  const mapper = payload.agents?.ontology_mapper;
  const sql = payload.agents?.sql_executor;
  const ragHits = payload.rag_citations ?? payload.rag_search?.hits ?? [];
  return (
    <div className="dsc-steps">
      <p className="dsc-summary">{payload.summary_de}</p>
      <details open className="dsc-step">
        <summary>1 · Ontologie-Mapper</summary>
        <p className="text-muted" style={{ fontSize: 12 }}>
          {mapper?.reasoning_de}
        </p>
        <ul className="dsc-bindings">
          {(payload.ontology_bindings ?? []).map((b) => (
            <li key={`${b.ontology_class}-${b.table}`}>
              <span className="mono">{b.ontology_class}</span> →{" "}
              <span className="mono">defense.{b.table}</span>
              <div className="text-muted" style={{ fontSize: 10 }}>
                {(b.columns ?? []).slice(0, 8).join(", ")}
              </div>
            </li>
          ))}
        </ul>
        <p className="text-muted" style={{ fontSize: 10 }}>
          KG overlap: {payload.kg_compare?.overlap_count ?? 0}
          {mapper?.intent_source ? ` · Intent: ${mapper.intent_source}` : ""}
          {mapper?.mapping_plan?.sql_mode ? ` · ${mapper.mapping_plan.sql_mode}` : ""}
        </p>
        {mapper?.mapping_plan?.spatial ? (
          <p className="text-muted" style={{ fontSize: 10 }}>
            Räumlich: Hafen {mapper.mapping_plan.spatial.harbour_name}, Radius{" "}
            {mapper.mapping_plan.spatial.radius_m} m
          </p>
        ) : null}
        {(mapper?.mapping_plan?.joins ?? []).length > 0 ? (
          <ul className="dsc-bindings" style={{ fontSize: 10 }}>
            {mapper!.mapping_plan!.joins!.map((j) => (
              <li key={j.id}>
                Join <span className="mono">{j.id}</span>
              </li>
            ))}
          </ul>
        ) : null}
        {payload.semantica_mcp ? (
          <p className="text-muted" style={{ fontSize: 10 }}>
            Semantica MCP:{" "}
            {payload.semantica_mcp.graph_summary?.graph_ready_for_sql ? "graph_ready_for_sql" : "snapshot"}{" "}
            ({payload.semantica_mcp.graph_summary?.backend ?? "—"})
          </p>
        ) : null}
      </details>
      <details open className="dsc-step">
        <summary>
          2 · SQL ({sql?.execution_mode === "dynamic_ontology_sql" ? "dynamisch" : "allowlisted"},{" "}
          validiert{" "}
          {payload.sql_validation?.ok ? "✓" : payload.sql_validation?.warnings?.length ? "!" : "—"})
        </summary>
        {!payload.sql_validation?.ok && payload.sql_validation?.warnings?.length ? (
          <ul className="dsc-warn">
            {payload.sql_validation.warnings.map((w) => (
              <li key={w}>{w}</li>
            ))}
          </ul>
        ) : null}
        <pre className="mono dsc-sql">{sql?.sql ?? "—"}</pre>
      </details>
      <details open className="dsc-step">
        <summary>
          3 · Live Trino ({sql?.source ?? "—"}, {sql?.row_count ?? 0} Zeilen)
        </summary>
        {sql?.error ? <div className="error-box">{sql.error}</div> : null}
        {sql?.rows?.length ? (
          <TtydResultCharts rows={sql.rows} columns={sql.columns} />
        ) : null}
        {sql?.rows?.length ? (
          <div className="dsc-table-wrap">
            <table className="dsc-table">
              <thead>
                <tr>
                  {(sql.columns ?? Object.keys(sql.rows[0])).map((c) => (
                    <th key={c}>{c}</th>
                  ))}
                </tr>
              </thead>
              <tbody>
                {sql.rows.slice(0, 12).map((row, i) => (
                  <tr key={i}>
                    {(sql.columns ?? Object.keys(row)).map((c) => (
                      <td key={c}>{String(row[c] ?? "")}</td>
                    ))}
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        ) : (
          <p className="text-muted">Keine Zeilen</p>
        )}
      </details>
      <details open className="dsc-step">
        <summary>
          4 · NATO / STANAG (RAG, {payload.rag_search?.retrieval_mode ?? "—"}, {ragHits.length}{" "}
          Treffer)
        </summary>
        <p className="text-muted" style={{ fontSize: 10 }}>
          Training — keine operative Policy. Index via NiFi → Cloudera Semantic Search (OpenSearch); ohne
          Index lexical Fallback.
          {payload.rag_search?.fallback_used ? " (pgvector-Fallback aktiv)" : null}
        </p>
        {ragHits.length ? (
          <ul className="dsc-bindings" style={{ fontSize: 11 }}>
            {ragHits.map((h) => (
              <li key={h.chunk_id}>
                <span className="mono">{h.source_id}</span>
                {h.page_start != null ? ` p.${h.page_start}` : ""} · score {(h.score ?? 0).toFixed(2)}
                <div className="text-muted">
                  {h.text.slice(0, 180)}
                  {h.text.length > 180 ? "…" : ""}
                </div>
                {h.public_url ? (
                  <a href={h.public_url} target="_blank" rel="noreferrer">
                    Quelle
                  </a>
                ) : null}
              </li>
            ))}
          </ul>
        ) : (
          <p className="text-muted">Kein passender NATO-Auszug im Index.</p>
        )}
      </details>
    </div>
  );
}

export function DataSemanticChatPage() {
  const [examples, setExamples] = useState<TtydExample[]>([]);
  const [turns, setTurns] = useState<ChatTurn[]>([]);
  const [draft, setDraft] = useState(
    "SanctionedMaritimePlatform mit letzter AISTrackReport-Position und sanction_reason?"
  );
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const [showCrew, setShowCrew] = useState(false);
  const [kgCount, setKgCount] = useState({ nodes: 0, edges: 0, jc3InGraph: 0 });
  const [jc3Count, setJc3Count] = useState<number | null>(null);
  const [mcpReady, setMcpReady] = useState<boolean | null>(null);
  const [fullKgOpen, setFullKgOpen] = useState(false);
  const [railTab, setRailTab] = useState<TtydRailTab>("examples");
  const tailRef = useRef<HTMLDivElement | null>(null);
  const activeGraph = [...turns]
    .reverse()
    .find((turn) => turn.role === "assistant" && turn.payload?.graph_viz?.entities?.length)?.payload?.graph_viz;
  const activeGraphSearch = [...turns]
    .reverse()
    .find((turn) => turn.role === "assistant" && turn.payload?.graph_search?.matches?.length)?.payload?.graph_search;

  useEffect(() => {
    void (async () => {
      const ttyd = await fetchJson<{ golden_examples?: TtydExample[] }>("/api/agents/ttyd");
      setExamples(ttyd.golden_examples ?? []);
      const kg = await fetchJson<{
        graph?: {
          nodes?: unknown[];
          edges?: unknown[];
          jc3iedm?: { class_count?: number; bridge_node_count?: number };
        };
      }>("/api/agents/kg-graph");
      const nodes = kg.graph?.nodes?.length ?? 0;
      const jc3Bridge = kg.graph?.jc3iedm?.bridge_node_count ?? 0;
      setKgCount({
        nodes,
        edges: kg.graph?.edges?.length ?? 0,
        jc3InGraph: jc3Bridge,
      });
      setJc3Count(kg.graph?.jc3iedm?.class_count ?? null);
      const sem = await fetchJson<{ graph_ready_for_sql?: boolean; node_count?: number }>(
        "/api/agents/semantica/graph-summary"
      );
      setMcpReady(Boolean(sem.graph_ready_for_sql ?? sem.node_count));
    })();
  }, []);

  useEffect(() => {
    tailRef.current?.scrollIntoView({ behavior: "smooth" });
  }, [turns]);

  useEffect(() => {
    if (activeGraphSearch?.matches?.length) setRailTab("hits");
  }, [activeGraphSearch?.matches?.length]);

  const ask = useCallback(async (text: string) => {
    const content = text.trim();
    if (!content || busy) return;
    setTurns((t) => [...t, { role: "user", content }]);
    setDraft("");
    setBusy(true);
    setError("");
    try {
      const payload = await fetchJson<TtydAskResponse>("/api/agents/ttyd/ask", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ text: content }),
      });
      setTurns((t) => [
        ...t,
        {
          role: "assistant",
          content: payload.summary_de ?? "—",
          payload,
        },
      ]);
      if (!payload.ok) setError("Keine vollständige Antwort — Intent anpassen oder Beispiel wählen.");
    } catch (e) {
      setError(String(e));
    } finally {
      setBusy(false);
    }
  }, [busy]);

  const prefillFromGraphNode = useCallback((entity: KgVizEntity) => {
    const table =
      typeof entity.metadata?.table_name === "string"
        ? entity.metadata.table_name
        : typeof entity.metadata?.table === "string"
          ? entity.metadata.table
          : null;
    const conceptId = entity.id.replace(/^concept:/, "");
    const jc3Id =
      typeof entity.metadata?.jc3iedm_id === "string"
        ? entity.metadata.jc3iedm_id
        : entity.id.replace(/^jc3:/, "");
    const kdmClass =
      typeof entity.metadata?.kdm_class === "string"
        ? entity.metadata.kdm_class
        : entity.id.replace(/^kdm:/, "");
    const nextDraft =
      entity.type === "JC3IEDMClass"
        ? `Erkläre die JC3IEDM-Klasse ${jc3Id} (${entity.label}) und die Brücke zu Triton KDM / defense-Trino-Tabellen.`
        : entity.type === "KdmDefenseClass"
          ? `Erkläre das KDM-Konzept ${kdmClass} (${entity.label}), die JC3IEDM-Alignment und die zugehörigen iceberg.defense-Tabellen.`
          : entity.type === "ExternalOntology" && entity.id.includes("jc3iedm")
            ? `Überblick DISO JC3IEDM 3.0 im Triton-KG: Brückenklassen und Trino-Physical-Mapping.`
            : entity.type === "OntologyClass" || entity.type === "IncidentConcept"
        ? `Erkläre Konzept ${entity.label || conceptId} und welche Evidence-Tabellen dafür in Trino genutzt werden.`
        : entity.type === "SemanticEntity"
          ? `Zeige die semantische Entität ${entity.label} und welche Trino-Tabellen / Joins dafür genutzt werden.`
          : entity.type === "TrinoTable" && table
            ? `Welche Fragen kann ich mit defense.${table} beantworten, und welche Ontologie-Konzepte hängen daran?`
            : entity.type === "RulebookRef"
              ? `Erkläre Regelwerk-Referenz ${entity.label} und zugehörige Evidence im KG.`
              : table
                ? `Welche Fragen kann ich mit defense.${table} beantworten, und welche Spalten sind für ${entity.label} besonders relevant?`
                : `Erkläre den KG-Knoten ${entity.label} im Kontext von Talk to your Data.`;
    setDraft(nextDraft);
    setError("");
  }, []);

  if (showCrew) {
    return (
      <div>
        <button type="button" className="linkish dsc-back" onClick={() => setShowCrew(false)}>
          ← Zurück zur Daten-Semantik (Talk to Data)
        </button>
        <AgentConsolePage />
      </div>
    );
  }

  return (
    <div className="data-semantic-chat">
      <header className="dsc-header panel">
        <div>
          <h1 className="panel-title" style={{ marginBottom: 4 }}>
            Agent TTYD — Talk to your Data
          </h1>
          <p className="text-muted" style={{ fontSize: 12, margin: 0 }}>
            Semantica-Workflow: Ontologie → KG → validiertes SQL → Trino live · Prototyp wie MCP{" "}
            <span className="mono">ontology_mapper → sql_executor → answer_synthesizer</span>
          </p>
        </div>
        <div className="dsc-meta text-muted" style={{ fontSize: 11 }}>
          <button
            type="button"
            className="dsc-kg-meta-trigger"
            title="Vollständigen Knowledge Graph öffnen"
            onClick={() => setFullKgOpen(true)}
          >
            KG: {kgCount.nodes} Knoten / {kgCount.edges} Kanten
            {kgCount.jc3InGraph > 0
              ? ` (inkl. ${kgCount.jc3InGraph} DISO/JC3IEDM)`
              : jc3Count != null
                ? ` · JC3IEDM: ${jc3Count.toLocaleString("de-DE")} Klassen`
                : ""}{" "}
            · Semantica:{" "}
            {mcpReady == null ? "…" : mcpReady ? "bereit" : "Snapshot"}
          </button>
          <button
            type="button"
            className="chip chip-sm"
            style={{ marginLeft: 8 }}
            onClick={() => setFullKgOpen(true)}
          >
            KG anzeigen
          </button>
          <button type="button" className="linkish" style={{ marginLeft: 12 }} onClick={() => setShowCrew(true)}>
            Crew-Apps (Legacy)
          </button>
        </div>
      </header>

      <div className="dsc-workspace">
        <div className="dsc-conversation">
          <main className="panel dsc-thread">
            {turns.length === 0 ? (
              <p className="text-muted" style={{ padding: 12 }}>
                Stellen Sie eine Frage in NATO/KDM-Begriffen (Text oder Spracheingabe 🎤). Das System mappt auf
                Tabellen und Spalten (`/api/agents/ontology-map`), führt nur freigegebenes SQL aus und zeigt die
                Trino-Antwort. Kontext (KG, Treffer, JC3IEDM, Beispiele) rechts in den Tabs.
              </p>
            ) : (
              turns.map((turn, i) => (
                <div key={i} className={`agent-bubble agent-bubble-${turn.role}`}>
                  <span className="agent-bubble-label">{turn.role === "user" ? "Sie" : "Semantica-Pipeline"}</span>
                  {turn.role === "user" ? (
                    <div className="agent-bubble-body">{turn.content}</div>
                  ) : turn.payload ? (
                    <AssistantCard payload={turn.payload} />
                  ) : (
                    <div className="agent-bubble-body">{turn.content}</div>
                  )}
                </div>
              ))
            )}
            <div ref={tailRef} />
          </main>

          {error ? <div className="error-box dsc-conversation-error">{error}</div> : null}

          <footer className="dsc-compose panel dsc-compose--pinned">
            <textarea
              value={draft}
              onChange={(e) => setDraft(e.target.value)}
              rows={2}
              placeholder="z. B. fishing vessels near Kiel, GPS jamming NIC, Gdańsk lagebild… · oder 🎤 diktieren"
              disabled={busy}
              onKeyDown={(e) => {
                if (e.key === "Enter" && (e.metaKey || e.ctrlKey)) void ask(draft);
              }}
            />
            <SpeechInputButton
              disabled={busy}
              getBaseText={() => draft}
              setText={setDraft}
              onError={setError}
            />
            <button type="button" className="btn-primary" disabled={busy} onClick={() => void ask(draft)}>
              {busy ? "…" : "SEND"}
            </button>
          </footer>
        </div>

        <TtydContextRail
          tab={railTab}
          onTabChange={setRailTab}
          hitsCount={activeGraphSearch?.matches?.length ?? 0}
          exampleCount={examples.length}
          kgActive={Boolean(activeGraph?.entities?.length)}
        >
          {railTab === "kg" ? (
            <TtydKnowledgeGraphPanel
              graph={activeGraph}
              onSelectNode={prefillFromGraphNode}
              onAskTtyd={(text) => {
                setDraft(text);
                setError("");
              }}
              onOpenFullGraph={() => setFullKgOpen(true)}
            />
          ) : null}

          {railTab === "hits" ? (
            activeGraphSearch?.matches?.length ? (
              <section className="dsc-graph-search dsc-graph-search--rail">
                <h2 className="panel-title" style={{ marginBottom: 6 }}>
                  KG-Suchtreffer
                </h2>
                <p className="text-muted" style={{ marginTop: 0, fontSize: 11 }}>
                  Semantica `search_graph` zur letzten Antwort
                </p>
                <ul className="agent-ontology-list">
                  {activeGraphSearch.matches.slice(0, 12).map((match) => (
                    <li key={match.id}>
                      <button type="button" className="linkish" onClick={() => prefillFromGraphNode(match)}>
                        <span className="mono">{match.label}</span>
                      </button>
                      <div className="text-muted" style={{ fontSize: 10 }}>
                        {match.type}
                      </div>
                    </li>
                  ))}
                </ul>
              </section>
            ) : (
              <p className="text-muted" style={{ fontSize: 12, padding: 8 }}>
                Keine Suchtreffer — stellen Sie eine Frage mit Ontologie-Begriffen.
              </p>
            )
          ) : null}

          {railTab === "jc3" ? (
            <TtydJc3iedmBrowser
              onPickClass={(c, physical) => {
                const tables = (physical?.tables ?? [])
                  .map(
                    (t) =>
                      `${t.qualified ?? t.table} [${(t.columns ?? []).map((col) => col.column).join(", ")}]`
                  )
                  .join("; ");
                const extra = tables ? ` Gemappte Spalten: ${tables}.` : "";
                const triton = physical?.triton_class ? ` Triton-KDM: ${physical.triton_class}.` : "";
                setDraft(
                  `Erkläre die JC3IEDM-Klasse ${c.id} (${c.label}) und die Brücke zu Triton KDM / defense-Trino.${triton}${extra}`
                );
                setError("");
              }}
            />
          ) : null}

          {railTab === "examples" ? (
            <section className="dsc-sidebar-examples dsc-sidebar-examples--rail">
              <h2 className="panel-title" style={{ marginBottom: 4 }}>
                Golden Examples
              </h2>
              <p className="text-muted" style={{ fontSize: 11, marginTop: 0 }}>
                Kuratierte TTYD-Fragen — Klick startet die Pipeline.
              </p>
              <div className="dsc-examples dsc-examples-sidebar">
                {examples.map((ex) => {
                  const chip = ex.chip_label_de ?? ex.description_de ?? ex.id;
                  const prompt = ex.ttyd_prompt_de ?? ex.description_de ?? ex.id;
                  const diso = ex.id.startsWith("gq_diso_");
                  return (
                    <button
                      key={ex.id}
                      type="button"
                      className={`dsc-chip${diso ? " dsc-chip-diso" : ""}`}
                      disabled={busy}
                      title={prompt}
                      onClick={() => void ask(prompt)}
                    >
                      {chip}
                    </button>
                  );
                })}
              </div>
            </section>
          ) : null}
        </TtydContextRail>
      </div>

      <TtydFullKgModal
        open={fullKgOpen}
        onClose={() => setFullKgOpen(false)}
        onSelectNode={prefillFromGraphNode}
        onAskTtyd={(text) => {
          setDraft(text);
          setError("");
        }}
      />
    </div>
  );
}