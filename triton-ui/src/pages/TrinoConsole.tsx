import { useCallback, useEffect, useState } from "react";
import { fetchJson, type QueryResult } from "../api";
import { TRINO_FQ_LABEL } from "../lib/trino-console";

type TrinoSession = {
  ok?: boolean;
  loggedIn?: boolean;
  user?: string | null;
  envConfigured?: boolean;
  catalog?: string;
  schema?: string;
};

type StarterMap = Record<string, string>;

export function TrinoConsolePage() {
  const [session, setSession] = useState<TrinoSession | null>(null);
  const [loginUser, setLoginUser] = useState("");
  const [loginPassword, setLoginPassword] = useState("");
  const [loginBusy, setLoginBusy] = useState(false);
  const [loginError, setLoginError] = useState<string | null>(null);

  const [sql, setSql] = useState(`SHOW TABLES FROM ${TRINO_FQ_LABEL}`);
  const [starters, setStarters] = useState<StarterMap>({});
  const [busy, setBusy] = useState(false);
  const [result, setResult] = useState<QueryResult | null>(null);

  const loadSession = useCallback(async () => {
    const s = await fetchJson<TrinoSession>("/api/trino/session");
    setSession(s);
    if (s.loggedIn && s.user) setLoginUser(s.user);
  }, []);

  useEffect(() => {
    void loadSession();
    void fetchJson<{ starters?: StarterMap }>("/api/datasets")
      .then((d) => setStarters(d.starters ?? {}))
      .catch(() => setStarters({}));
  }, [loadSession]);

  async function onLogin(e: React.FormEvent) {
    e.preventDefault();
    setLoginBusy(true);
    setLoginError(null);
    try {
      const out = await fetchJson<{ ok: boolean; user?: string; error?: string }>("/api/trino/login", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ user: loginUser.trim(), password: loginPassword }),
      });
      if (!out.ok) {
        setLoginError(out.error ?? "Anmeldung fehlgeschlagen");
        return;
      }
      setLoginPassword("");
      await loadSession();
    } catch (err) {
      setLoginError(err instanceof Error ? err.message : String(err));
    } finally {
      setLoginBusy(false);
    }
  }

  async function onLogout() {
    await fetchJson("/api/trino/logout", { method: "POST" });
    setResult(null);
    await loadSession();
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

  if (!session) {
    return (
      <div className="panel">
        <p className="panel-sub">Trino-Session wird geladen…</p>
      </div>
    );
  }

  return (
    <div className="trino-console">
      <header className="panel trino-console-head">
        <div>
          <h1 className="panel-title">Trino SQL</h1>
          <p className="panel-sub">
            Read-only <code className="mono">SELECT</code> gegen{" "}
            <code className="mono">
              {catalog}.{schema}
            </code>{" "}
            · Anmeldung mit eurem Data-Hub-User (Basic Auth). Session-Cookie serverseitig,
            Passwort nicht im Browser gespeichert.
          </p>
        </div>
        {session.loggedIn ? (
          <div className="trino-console-session">
            <span className="status-ok subtle-badge mono">@{session.user}</span>
            <button type="button" className="chip chip-sm" onClick={() => void onLogout()}>
              Abmelden
            </button>
          </div>
        ) : null}
      </header>

      {!session.loggedIn ? (
        <form className="panel trino-login-form" onSubmit={(e) => void onLogin(e)}>
          <h2 className="panel-title" style={{ fontSize: 15 }}>
            Anmelden
          </h2>
          {!session.envConfigured ? (
            <p className="panel-sub" role="note">
              Hinweis: Auf der Application sind keine Default-<code className="mono">TRINO_*</code>
              -Credentials gesetzt — die Console nutzt ausschließlich eure Eingabe hier.
            </p>
          ) : null}
          <label className="trino-field">
            <span>User</span>
            <input
              className="trino-input mono"
              name="user"
              autoComplete="username"
              value={loginUser}
              onChange={(e) => setLoginUser(e.target.value)}
              placeholder="z. B. CDP-Workload-User"
              required
            />
          </label>
          <label className="trino-field">
            <span>Password</span>
            <input
              className="trino-input mono"
              name="password"
              type="password"
              autoComplete="current-password"
              value={loginPassword}
              onChange={(e) => setLoginPassword(e.target.value)}
              required
            />
          </label>
          {loginError ? <div className="error-box">{loginError}</div> : null}
          <button type="submit" className="btn-primary" disabled={loginBusy}>
            {loginBusy ? "Prüfe Trino…" : "Anmelden"}
          </button>
        </form>
      ) : (
        <>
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
        </>
      )}
    </div>
  );
}

function formatCell(value: unknown): string {
  if (value == null) return "";
  if (typeof value === "object") return JSON.stringify(value);
  return String(value);
}