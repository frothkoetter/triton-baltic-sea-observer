import {
  SemicircleGauge,
  socmintIwPercent,
  socmintTrustPercent,
} from "./SemicircleGauge";

type Props = {
  postCount: number;
  corroborated: number;
  disinfo: number;
  /** Optional index total when OpenSearch mode shows a capped hit window. */
  indexTotal?: number | null;
  /** Trino 72h window (hidden in pure OpenSearch live view when absent). */
  totalRetweets?: number | null;
  avgEngagement?: number | null;
};

export function SocmintGaugeRow({
  postCount,
  corroborated,
  disinfo,
  indexTotal,
  totalRetweets,
  avgEngagement,
}: Props) {
  const trust = socmintTrustPercent(corroborated, postCount);
  const iw = socmintIwPercent(disinfo, postCount);
  const scope =
    indexTotal != null && indexTotal > postCount
      ? `${postCount} Treffer (Index ≈${indexTotal})`
      : `${postCount} Posts`;

  return (
    <section className="panel socmint-gauge-row" aria-label="SOCMINT Vertrauens-Kennzahlen">
      <SemicircleGauge
        value={trust ?? NaN}
        label="Sensor-bestätigt"
        hint={`Anteil SENSOR_CORROBORATED in ${scope}`}
      />
      <SemicircleGauge
        value={iw ?? NaN}
        label="IW-Anteil"
        danger
        hint={`Desinformation / IW-flag in ${scope}`}
      />
      <div className="kpi-row socmint-gauge-kpis" aria-label="SOCMINT Kennzahlen">
        <div className="kpi">
          <div className="kpi-value">{postCount}</div>
          <div className="kpi-label">Posts</div>
        </div>
        <div className="kpi">
          <div className="kpi-value" style={{ color: "#E53935" }}>
            {disinfo}
          </div>
          <div className="kpi-label">Desinformation</div>
        </div>
        <div className="kpi">
          <div className="kpi-value" style={{ color: "#3DDC84" }}>
            {corroborated}
          </div>
          <div className="kpi-label">Sensor bestätigt</div>
        </div>
        {totalRetweets != null ? (
          <div className="kpi">
            <div className="kpi-value">{totalRetweets}</div>
            <div className="kpi-label">Retweets Σ</div>
          </div>
        ) : null}
        {avgEngagement != null ? (
          <div className="kpi">
            <div className="kpi-value">{avgEngagement.toFixed(0)}</div>
            <div className="kpi-label">Ø Engagement</div>
          </div>
        ) : null}
      </div>
      <div className="socmint-gauge-caption mono">
        Kennzahlen beziehen sich auf die aktuelle Karten-/Tabellenmenge
        {indexTotal != null ? ` (OpenSearch gesamt ≈${indexTotal})` : ""}.
      </div>
    </section>
  );
}