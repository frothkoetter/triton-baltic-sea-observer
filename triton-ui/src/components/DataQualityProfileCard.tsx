import type { DqProfileScore } from "../lib/dq-score";
import { dqScoreClass } from "../lib/dq-score";

type Props = {
  title: string;
  subtitle: string;
  profile: DqProfileScore | undefined;
};

function fmtScore(score: number | null | undefined) {
  if (score == null || !Number.isFinite(score)) return "—";
  return `${Math.round(score)}%`;
}

export function DataQualityProfileCard({ title, subtitle, profile }: Props) {
  const checks = profile?.checks ?? [];

  return (
    <section className="panel dq-profile-card">
      <h2 className="panel-title">{title}</h2>
      <p className="panel-subtitle">{subtitle}</p>
      {profile?.contract_id ? (
        <p className="mono" style={{ fontSize: 11, marginTop: 0, color: "var(--text-muted)" }}>
          {profile.contract_id}
          {profile.version ? ` · v${profile.version}` : ""}
          {profile.engine ? ` · ${profile.engine}` : ""}
          {profile.finished_at ? ` · ${profile.finished_at}` : ""}
        </p>
      ) : null}
      <div className={`dq-score-value ${dqScoreClass(profile?.score ?? null)}`} style={{ fontSize: 28 }}>
        {fmtScore(profile?.score ?? null)}
      </div>
      <div className="dq-score-sub mono">
        Checks {profile?.checksPassed ?? 0}/{profile?.checksTotal ?? 0}
        {profile?.passed === false ? " · gate failed" : ""}
        {profile?.criticalFailure ? " · critical failure" : ""}
      </div>
      {checks.length > 0 ? (
        <table className="dq-checks-table" style={{ marginTop: 10 }}>
          <thead>
            <tr>
              <th>Check</th>
              <th>Severity</th>
              <th>Status</th>
            </tr>
          </thead>
          <tbody>
            {checks.map((c, i) => (
              <tr key={c.name ? `${c.name}-${i}` : `check-${i}`}>
                <td className="mono">{c.name ?? "—"}</td>
                <td className="mono">{c.severity ?? "—"}</td>
                <td className={c.passed ? "status-ok" : "status-alert"}>{c.passed ? "OK" : "FAIL"}</td>
              </tr>
            ))}
          </tbody>
        </table>
      ) : (
        <p className="text-muted" style={{ fontSize: 12, marginTop: 10 }}>
          Keine Einzelchecks in der Antwort — CML-Artefakte{" "}
          <span className="mono">latest_uc1.json</span> / <span className="mono">latest_uc2.json</span> enthalten{" "}
          <span className="mono">checks[]</span>.
        </p>
      )}
    </section>
  );
}