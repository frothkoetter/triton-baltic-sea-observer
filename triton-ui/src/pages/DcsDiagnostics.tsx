import { DcsLayerTable } from "../components/dcs/DcsLayerTable";
import { DCS_IDENTITY_STACK_REVISION } from "../lib/dcs-identity";
import { useDcsIdentity } from "../lib/use-dcs-identity";

function SourceTag({ source }: { source?: string }) {
  const label = source ?? "—";
  return <span className="dcs-source-tag">{label}</span>;
}

export function DcsDiagnosticsPage() {
  const { data, loading, error, load } = useDcsIdentity();

  const rangerLayer = data?.sources?.rangerApi;
  const bindingsLayer = data?.sources?.bindings;
  const identityMismatch =
    rangerLayer &&
    bindingsLayer &&
    rangerLayer.fetchError == null &&
    (rangerLayer.natoNationality || rangerLayer.natoClearanceLevel) &&
    (bindingsLayer.natoNationality !== rangerLayer.natoNationality ||
      bindingsLayer.natoClearanceLevel !== rangerLayer.natoClearanceLevel);
  const ranger = data?.apis?.ranger as Record<string, unknown> | undefined;
  const eff = data?.effective;

  return (
    <div className="dcs-identity-page">
      <header className="dcs-identity-header">
        <h1>DCS — Diagnose</h1>
        <p>
          Schichten-Vergleich (Ranger-API, Repo-Bindings, Env), Ranger-REST-Status und Runbook-Hinweise
          für Betrieb und Lab-Abweichungen.
        </p>
        <div className="dcs-identity-actions">
          <a className="nav-btn" href="#dcs">
            ← Meine DCS-Rollen
          </a>
          <button type="button" className="nav-btn" disabled={loading} onClick={() => void load(false)}>
            Aktualisieren
          </button>
          <button
            type="button"
            className="nav-btn"
            disabled={loading}
            onClick={() => void load(true)}
            title="Cache umgehen (60s TTL)"
          >
            Neu von APIs laden
          </button>
        </div>
      </header>

      {loading && !data ? <p>Lade …</p> : null}
      {error ? <p className="status-warn">{error}</p> : null}
      {data && data.identityStackRevision !== DCS_IDENTITY_STACK_REVISION ? (
        <p className="status-warn">
          Server-Stand für DCS-Identity veraltet (
          <span className="mono">{data.identityStackRevision ?? "fehlt"}</span>) — CML Application
          aus aktuellem <span className="mono">main</span> neu bauen/starten.
        </p>
      ) : null}

      {eff ? (
        <section className="dcs-card">
          <h2>
            Wirksame Quelle <SourceTag source={eff.source} />
          </h2>
          <p className="muted">
            Header und Trino-Policies folgen dieser Schicht (Priorität: Env → Ranger-API → Bindings).
          </p>
          <dl className="dcs-dl">
            <dt>Nation / Clearance</dt>
            <dd>
              {eff.natoNationality ?? "—"} / {eff.natoClearanceLevel ?? "—"}
              {eff.clearanceLabel ? ` — ${eff.clearanceLabel}` : ""}
            </dd>
            <dt>Trino-User</dt>
            <dd className="mono">{eff.trinoUser ?? data?.trinoUser ?? "—"}</dd>
          </dl>
          {(eff as { bindingsNote?: string }).bindingsNote ? (
            <p className="muted">{(eff as { bindingsNote?: string }).bindingsNote}</p>
          ) : null}
          {identityMismatch ? (
            <p className="status-warn">
              Repo-Bindings ({bindingsLayer?.natoNationality ?? "—"} / Clr{" "}
              {bindingsLayer?.natoClearanceLevel ?? "—"}) weichen von Ranger-API (
              {rangerLayer?.natoNationality ?? "—"} / Clr {rangerLayer?.natoClearanceLevel ?? "—"})
              ab. Header und „Wirksame Anzeige“ folgen Ranger (Trino-Policies).
            </p>
          ) : null}
        </section>
      ) : null}

      {data?.architecture ? (
        <p className="muted mono" style={{ marginBottom: 12 }}>
          {String(data.architecture)}
        </p>
      ) : null}

      <div className="dcs-identity-grid">
        <DcsLayerTable title="Ranger (Policy-Check, API)" layer={data?.sources?.rangerApi ?? undefined} />
        <DcsLayerTable title="UI-Bindings (Repo-Lab)" layer={data?.sources?.bindings ?? undefined} />
        <DcsLayerTable title="Env-Override (DCS_*)" layer={data?.sources?.env ?? undefined} />
      </div>

      <section className="dcs-card">
        <h2>Ranger — API-Status (Policy-Enforcement)</h2>
        {ranger?.ok ? (
          <p className="status-ok mono">OK — {String(ranger.gateway ?? "")}</p>
        ) : (
          <>
            <p className={ranger?.configured ? "status-warn" : "muted"}>
              {String(ranger?.error ?? ranger?.hint ?? "Ranger REST nicht konfiguriert")}
              {ranger?.status ? ` (HTTP ${String(ranger.status)})` : ""}
            </p>
            {ranger?.requestUrl ? (
              <p className="mono muted">{String(ranger.requestUrl)}</p>
            ) : null}
            {ranger?.timeoutMs ? (
              <p className="muted">
                Timeout: {String(ranger.timeoutMs)}ms
                {ranger?.attempts ? ` · Versuche: ${String(ranger.attempts)}` : ""}
              </p>
            ) : null}
            {ranger?.tcpProbe ? (
              <p className="muted">
                TCP-Probe:{" "}
                {(ranger.tcpProbe as { ok?: boolean }).ok
                  ? `OK (${(ranger.tcpProbe as { latencyMs?: number }).latencyMs ?? "?"}ms)`
                  : `fehlgeschlagen — ${String((ranger.tcpProbe as { error?: string }).error ?? "?")}`}
              </p>
            ) : null}
            {ranger?.troubleshooting ? (
              <p className="muted">{String(ranger.troubleshooting)}</p>
            ) : null}
          </>
        )}
      </section>

      {data?.documentation ? (
        <section className="dcs-card dcs-card--compact">
          <h3>Referenz</h3>
          <ul className="dcs-api-list">
            <li>
              <span className="mono">Ranger</span>: {data.documentation.rangerEnforcement}
            </li>
            <li>Runbook: {data.documentation.runbook}</li>
          </ul>
        </section>
      ) : null}
    </div>
  );
}