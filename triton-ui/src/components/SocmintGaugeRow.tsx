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
};

export function SocmintGaugeRow({ postCount, corroborated, disinfo, indexTotal }: Props) {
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
      <div className="socmint-gauge-caption mono">
        Kennzahlen beziehen sich auf die aktuelle Karten-/Tabellenmenge
        {indexTotal != null ? ` (OpenSearch gesamt ≈${indexTotal})` : ""}.
      </div>
    </section>
  );
}