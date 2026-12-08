import { useCallback, useEffect, useState } from "react";
import { fetchJson } from "../api";
import {
  DCS_IDENTITY_STACK_REVISION,
  type DcsIdentityLayer,
  type DcsIdentityResponse,
} from "../lib/dcs-identity";

function SourceTag({ source }: { source?: string }) {
  const label = source ?? "—";
  return <span className="dcs-source-tag">{label}</span>;
}

function LayerTable({ title, layer }: { title: string; layer?: DcsIdentityLayer | null }) {
  if (!layer) {
    return (
      <section className="dcs-card">
        <h3>{title}</h3>
        <p className="muted">Nicht aktiv / keine Daten</p>
      </section>
    );
  }
  const roles = layer.rangerRoles?.length ? layer.rangerRoles.join(", ") : "—";
  const fetchError = (layer as { fetchError?: string }).fetchError;
  const troubleshooting = (layer as { troubleshooting?: string }).troubleshooting;
  const requestUrl = (layer as { requestUrl?: string }).requestUrl;
  const timeoutMs = (layer as { timeoutMs?: number }).timeoutMs;
  const attempts = (layer as { attempts?: number }).attempts;
  const tcpProbe = (layer as { tcpProbe?: { ok?: boolean; latencyMs?: number; error?: string } })
    .tcpProbe;
  const fallbackWarning = (layer as { fallbackWarning?: string }).fallbackWarning;
  return (
    <section className="dcs-card">
      <h3>{title}</h3>
      {fetchError ? (
        <p className="status-warn">
          API-Fehler: {fetchError}
          {requestUrl ? (
            <>
              <br />
              <span className="mono">{requestUrl}</span>
            </>
          ) : null}
          {timeoutMs ? (
            <>
              <br />
              <span className="muted">
                Timeout: {timeoutMs}ms
                {attempts ? ` · Versuche: ${attempts}` : ""}
              </span>
            </>
          ) : null}
          {tcpProbe ? (
            <>
              <br />
              <span className="muted">
                TCP-Probe:{" "}
                {tcpProbe.ok
                  ? `OK (${tcpProbe.latencyMs ?? "?"}ms)`
                  : `fehlgeschlagen — ${tcpProbe.error ?? "?"}`}
              </span>
            </>
          ) : null}
          {troubleshooting ? (
            <>
              <br />
              {troubleshooting}
            </>
          ) : null}
        </p>
      ) : null}
      {fallbackWarning ? <p className="muted">{fallbackWarning}</p> : null}
      <dl className="dcs-dl">
        <dt>Persona</dt>
        <dd>{layer.persona ?? "—"}</dd>
        <dt>Trino / Workload-User</dt>
        <dd className="mono">{layer.trinoUser ?? "—"}</dd>
        <dt>Nation (natoNationality)</dt>
        <dd>{layer.natoNationality ?? "—"}</dd>
        <dt>Clearance (natoClearanceLevel)</dt>
        <dd>{layer.natoClearanceLevel ?? "—"}</dd>
        <dt>Ranger-Rollen</dt>
        <dd className="mono">{roles}</dd>
      </dl>
    </section>
  );
}

export function DcsIdentityPage() {
  const [data, setData] = useState<DcsIdentityResponse | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);

  const load = useCallback(async (refresh = false) => {
    setLoading(true);
    setError(null);
    try {
      const q = refresh ? "?refresh=1" : "";
      const res = await fetchJson<DcsIdentityResponse>(`/api/dcs/identity${q}`);
      if (!res.ok && res.error) throw new Error(res.error);
      setData(res);
      if (typeof window !== "undefined") {
        window.dispatchEvent(
          new CustomEvent("triton-dcs-identity-updated", { detail: { refresh } })
        );
      }
    } catch (e) {
      setError(String((e as Error).message || e));
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => {
    void load(false);
  }, [load]);

  const eff = data?.effective;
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

  return (
    <div className="dcs-identity-page">
      <header className="dcs-identity-header">
        <h1>Meine DCS-Rollen &amp; Security Context</h1>
        <p>
          <strong>Apache Ranger</strong> auf dem Data Hub liefert die wirksamen MLS-Rollen für euren{" "}
          <strong>TRINO_USER</strong> und <strong>prüft Row-Filter-Policies</strong> bei jeder
          Trino-Abfrage. Die UI ruft nur die <strong>Ranger-REST-API</strong> ab (plus optionale
          Env-Overrides und Repo-Bindings zum Vergleich im Lab).
        </p>
        <div className="dcs-identity-actions">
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
        <section className="dcs-card dcs-card--highlight">
          <h2>
            Wirksame Anzeige (Trino-Session) <SourceTag source={eff.source} />
          </h2>
          <dl className="dcs-dl dcs-dl--hero">
            <dt>Nation</dt>
            <dd>{eff.natoNationality ?? "—"}</dd>
            <dt>Clearance</dt>
            <dd>
              {eff.natoClearanceLevel ?? "—"}
              {eff.clearanceLabel ? ` — ${eff.clearanceLabel}` : ""}
            </dd>
            <dt>Trino-User (TRINO_USER)</dt>
            <dd className="mono">{eff.trinoUser ?? data?.trinoUser ?? data?.rangerLookupUser ?? "—"}</dd>
            {data?.note ? <p className="muted">{String(data.note)}</p> : null}
            <dt>Ranger-Rollen</dt>
            <dd className="mono">{eff.rangerRoles?.join(", ") || "—"}</dd>
          </dl>
          {(eff as { bindingsNote?: string }).bindingsNote ? (
            <p className="muted">{(eff as { bindingsNote?: string }).bindingsNote}</p>
          ) : null}
          {eff.hint && eff.source !== "bindings" ? <p className="muted">{eff.hint}</p> : null}
          {eff.warning ? <p className="status-warn">{eff.warning}</p> : null}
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
        <LayerTable title="Ranger (Policy-Check, API)" layer={data?.sources?.rangerApi ?? undefined} />
        <LayerTable title="UI-Bindings (Repo-Lab)" layer={data?.sources?.bindings ?? undefined} />
        <LayerTable title="Env-Override (DCS_*)" layer={data?.sources?.env ?? undefined} />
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
