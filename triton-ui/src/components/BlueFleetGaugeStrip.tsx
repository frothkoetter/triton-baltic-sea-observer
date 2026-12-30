import { SemicircleGauge } from "./SemicircleGauge";

export type GaugeDatum = { name: string; value: number };

function topShare(data: GaugeDatum[]): {
  name: string;
  value: number;
  total: number;
  pct: number;
  rest: GaugeDatum[];
} | null {
  if (!data.length) return null;
  const total = data.reduce((s, d) => s + d.value, 0);
  if (total <= 0) return null;
  const sorted = [...data].sort((a, b) => b.value - a.value);
  const top = sorted[0];
  return {
    name: top.name,
    value: top.value,
    total,
    pct: (top.value / total) * 100,
    rest: sorted.slice(1, 4),
  };
}

function MiniGauge({
  title,
  subtitle,
  data,
}: {
  title: string;
  subtitle: string;
  data: GaugeDatum[];
}) {
  const top = topShare(data);
  return (
    <div className="fleet-mini-gauge">
      <div className="fleet-mini-gauge-head">
        <span className="fleet-mini-gauge-title">{title}</span>
        <span className="fleet-mini-gauge-sub">{subtitle}</span>
      </div>
      <SemicircleGauge
        value={top?.pct ?? NaN}
        label={top ? top.name : "—"}
        hint={
          top
            ? `${top.name}: ${top.value} von ${top.total} Einheiten (${Math.round(top.pct)}%)`
            : "Keine Statusdaten"
        }
        emptyLabel="—"
      />
      <ul className="fleet-mini-gauge-list mono">
        {(top ? [top, ...top.rest] : []).map((row) => (
          <li key={row.name}>
            <span className="fleet-mini-gauge-name">{row.name}</span>
            <span className="fleet-mini-gauge-val">{row.value}</span>
          </li>
        ))}
        {!top ? <li className="text-muted">Keine Daten</li> : null}
      </ul>
    </div>
  );
}

type Props = {
  operationalStatus?: GaugeDatum[];
  systemStatus?: GaugeDatum[];
  destinations?: GaugeDatum[];
  navStatus?: GaugeDatum[];
};

/** Small gauges for Blue Fleet — share of dominant ops / AIS status category. */
export function BlueFleetGaugeStrip({
  operationalStatus = [],
  systemStatus = [],
  destinations = [],
  navStatus = [],
}: Props) {
  return (
    <section className="panel fleet-gauge-row" aria-label="Blue Fleet Status Kennzahlen">
      <h2 className="panel-title">Status-Kennzahlen</h2>
      <p className="panel-subtitle">Letzter marine_vessel_status pro MMSI — Anteil der häufigsten Kategorie</p>
      <div className="fleet-gauge-strip">
        <MiniGauge
          title="Operational status"
          subtitle="Einsatz / Verfügbarkeit"
          data={operationalStatus}
        />
        <MiniGauge
          title="System status"
          subtitle="AIS / Überwachungs-Subsystem"
          data={systemStatus}
        />
        <MiniGauge
          title="Destination"
          subtitle="AIS-Zielhafen (reported)"
          data={destinations}
        />
        <MiniGauge
          title="Nav status"
          subtitle="AIS Navigationsstatus"
          data={navStatus}
        />
      </div>
    </section>
  );
}