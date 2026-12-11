import { useEffect, useState } from "react";
import { fetchJson, type QueryResult } from "../api";
import { TRINO_FQ_LABEL } from "../lib/trino-console";

type TrinoSession = {
  ok?: boolean;
  loggedIn?: boolean;
  user?: string | null;
  catalog?: string;
  schema?: string;
};

type StarterMap = Record<string, string>;

type Props = {
  onAuthChange?: (loggedIn: boolean) => void;
};

export function TrinoConsolePage({ onAuthChange }: Props) {
  const [session, setSession] = useState<TrinoSession | null>(null);
  const [sql, setSql] = useState(`SHOW TABLES FROM ${TRINO_FQ_LABEL}`);
  const [starters, setStarters] = useState<StarterMap>({});
  const [busy, setBusy] = useState(false);
  const [result, setResult] = useState<QueryResult | null>(null);

  useEffect(() => {
    void fetchJson<TrinoSession>("/api/trino/session").then(setSession);
    void fetchJson<{ starters?: StarterMap }>("/api/datasets")
      .then((d) => setStarters(d.starters ?? {}))
      .catch(() => setStarters({}));
  }, []);

  async function onLogout() {
    await fetchJson("/api/trino/logout", { method: "POST" });
    setResult(null);
    onAuthChange?.(false);
  }

  async function runQuery() {
    setBusy(true);
    setResult(null);
    try {
      const res = await fetchJson<QueryResult>("/api/trino/query", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ sql }),
      });
      setResult(res);
    } catch (err) {
      setResult({ ok: false, error: err instanceof Error ? err.message : String(err) });
    } finally {
      setBusy(false);
    }
  }

  const catalog = session?.catalog ?? "iceberg";
  const schema = session?.schema ?? "defense";

  return (
    <div className="trino-console">
      <header className="panel trino-console-head">
        <div>
          <h1 className="panel-title">Trino SQL</h1>
          <p className="panel-sub">
            Read-only <code className="mono">SELECT</code> ·{" "}
            <code className="mono">
              {catalog}.{schema}
            </code>
          </p>
        </div>
        <div className="trino-console-session">
          {session?.user ? (
            <span className="status-ok subtle-badge mono">@{session.user}</span>
          ) : null}
          <button type="button" className="chip chip-sm" onClick={() => void onLogout()}>
            Abmelden
          </button>
        </div>
      </header>

      <section className="panel trino-sql-panel">
        <div className="trino-sql-toolbar">
          <span className="panel-sub" style={{ margin: 0 }}>
            Beispiele (nur SELECT):
          </span>
          <div className="trino-starter-chips">
            {Object.keys(starters).map((name) => (
              <button
                key={name}
                type="button"
                className="chip chip-sm"
                onClick={() => setSql(starters[name])}
              >
                {name}
              </button>
            ))}
          </div>
        </div>
        <textarea
          className="trino-sql-editor mono"
          spellCheck={false}
          rows={12}
          value={sql}
          onChange={(e) => setSql(e.target.value)}
          aria-label="SQL"
        />
        <div className="trino-sql-actions">
          <button type="button" className="btn-primary" disabled={busy} onClick={() => void runQuery()}>
            {busy ? "Läuft…" : "Ausführen"}
          </button>
        </div>
      </section>

      {result ? (
        <section className="panel trino-result-panel">
          {result.ok ? (
            <>
              <p className="panel-sub">
                Quelle: <strong>{result.source ?? "trino"}</strong> ·{" "}
                {(result.rows ?? []).length.toLocaleString("de-DE")} Zeilen
              </p>
              {(result.rows ?? []).length > 0 ? (
                <div className="trino-result-scroll">
                  <table className="data-table">
                    <thead>
                      <tr>
                        {(result.columns ?? Object.keys(result.rows![0])).map((c) => (
                          <th key={c}>{c}</th>
                        ))}
                      </tr>
                    </thead>
                    <tbody>
                      {(result.rows ?? []).slice(0, 200).map((row, i) => (
                        <tr key={i}>
                          {(result.columns ?? Object.keys(row)).map((c) => (
                            <td key={c} className="mono">
                              {formatCell(row[c])}
                            </td>
                          ))}
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              ) : (
                <p className="panel-sub">Keine Zeilen.</p>
              )}
              {(result.rows ?? []).length > 200 ? (
                <p className="panel-sub">Anzeige auf 200 Zeilen gekürzt.</p>
              ) : null}
            </>
          ) : (
            <div className="error-box">{result.error ?? "Abfrage fehlgeschlagen"}</div>
          )}
        </section>
      ) : null}
    </div>
  );
}

function formatCell(value: unknown): string {
  if (value == null) return "";
  if (typeof value === "object") return JSON.stringify(value);
  return String(value);
}