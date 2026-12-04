import type { DataQualitySummary } from "../lib/dq-score";
import { dqScoreClass } from "../lib/dq-score";

type Props = {
  summary: DataQualitySummary | null;
  compact?: boolean;
};

function fmtScore(score: number | null | undefined) {
  if (score == null || !Number.isFinite(score)) return "—";
  return `${Math.round(score)}%`;
}

export function DataQualityScore({ summary, compact }: Props) {
  if (!summary) return null;

  const overall = summary.overallScore;
  const uc1 = summary.profiles?.uc1?.score;
  const uc2 = summary.profiles?.uc2?.score;
  const title = [
    summary.demoMode ? "Demo-DQ-Score (kein CML-Lauf)" : "Data-Contract Quality (CML)",
    summary.sampleReason,
    summary.profiles?.uc1?.contract_id
      ? `UC1 ${summary.profiles.uc1.contract_id}`
      : null,
    summary.profiles?.uc2?.contract_id
      ? `UC2 ${summary.profiles.uc2.contract_id}`
      : null,
    summary.profiles?.uc1?.finished_at
      ? `UC1 @ ${summary.profiles.uc1.finished_at}`
      : null,
    summary.profiles?.uc2?.finished_at
      ? `UC2 @ ${summary.profiles.uc2.finished_at}`
      : null,
  ]
    .filter(Boolean)
    .join("\n");

  if (compact) {
    return (
      <span className="dq-score-compact" title={title}>
        <span className={dqScoreClass(overall)}>DQ {fmtScore(overall)}</span>
        <span className="dq-score-split">
          · UC1 {fmtScore(uc1)} · UC2 {fmtScore(uc2)}
        </span>
        {summary.demoMode ? <span className="dq-score-demo"> demo</span> : null}
      </span>
    );
  }

  return (
    <div className="dq-score-panel panel" title={title}>
      <div className="dq-score-head">
        <span className="panel-title">Data Quality</span>
        {summary.demoMode ? <span className="subtle-badge">Demo</span> : null}
      </div>
      <div className={`dq-score-value ${dqScoreClass(overall)}`}>{fmtScore(overall)}</div>
      <div className="dq-score-sub mono">
        UC1 {fmtScore(uc1)} ({summary.profiles?.uc1?.checksPassed ?? 0}/
        {summary.profiles?.uc1?.checksTotal ?? 0}) · UC2 {fmtScore(uc2)} (
        {summary.profiles?.uc2?.checksPassed ?? 0}/{summary.profiles?.uc2?.checksTotal ?? 0})
      </div>
      {!summary.passed && summary.demoMode === false ? (
        <div className="status-alert" style={{ marginTop: 6, fontSize: 12 }}>
          Contract gate — UC1/UC2 pipelines may be blocked (DQ_CONTRACT_GATE)
        </div>
      ) : null}
    </div>
  );
}