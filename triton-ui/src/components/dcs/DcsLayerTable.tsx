import type { DcsIdentityLayer } from "../../lib/dcs-identity";

export function DcsLayerTable({
  title,
  layer,
}: {
  title: string;
  layer?: DcsIdentityLayer | null;
}) {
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