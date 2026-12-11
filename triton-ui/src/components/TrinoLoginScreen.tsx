import { useState } from "react";
import { fetchJson } from "../api";

type SessionMeta = {
  envConfigured?: boolean;
  catalog?: string;
  schema?: string;
};

type Props = {
  onLoggedIn: (user: string) => void;
  sessionMeta?: SessionMeta | null;
};

export function TrinoLoginScreen({ onLoggedIn, sessionMeta }: Props) {
  const [loginUser, setLoginUser] = useState("");
  const [loginPassword, setLoginPassword] = useState("");
  const [loginBusy, setLoginBusy] = useState(false);
  const [loginError, setLoginError] = useState<string | null>(null);

  const catalog = sessionMeta?.catalog ?? "iceberg";
  const schema = sessionMeta?.schema ?? "defense";

  async function onSubmit(e: React.FormEvent) {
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
      onLoggedIn(out.user ?? loginUser.trim());
    } catch (err) {
      setLoginError(err instanceof Error ? err.message : String(err));
    } finally {
      setLoginBusy(false);
    }
  }

  return (
    <div className="trino-gate">
      <div className="classification-banner">
        NATO UNCLASSIFIED // TRAINING — TRITON BALTIC SEA OBSERVER
      </div>
      <div className="trino-gate-center">
        <div className="trino-gate-brand">
          <img
            src="/images/cloudera_logo_WHITE.png"
            alt="Cloudera"
            className="trino-gate-cloudera"
            width={180}
            height={36}
          />
          <img
            src="/images/tritonLogo.jpg"
            alt="TRITON Baltic Sea Observer"
            className="trino-gate-triton-logo"
            width={140}
            height={48}
          />
        </div>
        <h1 className="trino-gate-title">Trino SQL</h1>
        <p className="trino-gate-sub">
          Data Hub Anmeldung · read-only gegen{" "}
          <code className="mono">
            {catalog}.{schema}
          </code>
        </p>

        <form className="trino-gate-card panel" onSubmit={(e) => void onSubmit(e)}>
          {!sessionMeta?.envConfigured ? (
            <p className="panel-sub" role="note">
              Kein Application-<code className="mono">TRINO_*</code> hinterlegt — nur eure Eingabe.
            </p>
          ) : null}
          <label className="trino-field">
            <span>User</span>
            <input
              className="trino-input mono"
              name="user"
              autoComplete="username"
              autoFocus
              value={loginUser}
              onChange={(e) => setLoginUser(e.target.value)}
              placeholder="CDP-Workload-User"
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
          <button type="submit" className="btn-primary trino-gate-submit" disabled={loginBusy}>
            {loginBusy ? "Prüfe Trino…" : "Anmelden & SQL öffnen"}
          </button>
        </form>

        <p className="trino-gate-foot text-muted">
          Passwort nur serverseitig (Session-Cookie) · Nach Login öffnet sich die SQL-Oberfläche
        </p>
      </div>
    </div>
  );
}