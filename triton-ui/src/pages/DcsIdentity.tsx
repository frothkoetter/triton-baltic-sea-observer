import { DCS_IDENTITY_STACK_REVISION } from "../lib/dcs-identity";
import { useDcsIdentity } from "../lib/use-dcs-identity";

function SourceTag({ source }: { source?: string }) {
  const label = source ?? "—";
  return <span className="dcs-source-tag">{label}</span>;
}

export function DcsIdentityPage() {
  const { data, loading, error, load } = useDcsIdentity();
  const eff = data?.effective;

  return (
    <div className="dcs-identity-page">
      <header className="dcs-identity-header">
        <h1>Meine DCS-Rollen &amp; Security Context</h1>
        <p>
          Nation und Freigabestufe für eure Trino-Session — aus <strong>Apache Ranger</strong> am Data
          Hub (Row-Filter-Policies bei jeder Abfrage).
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
          <a className="nav-btn" href="#dcs/diagnostik" title="Schichten-Vergleich und Ranger-REST">
            Diagnose
          </a>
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
            <dt>Ranger-Rollen</dt>
            <dd className="mono">{eff.rangerRoles?.join(", ") || "—"}</dd>
          </dl>
          {eff.hint && eff.source !== "bindings" ? <p className="muted">{eff.hint}</p> : null}
          {eff.warning ? <p className="status-warn">{eff.warning}</p> : null}
        </section>
      ) : null}
    </div>
  );
}