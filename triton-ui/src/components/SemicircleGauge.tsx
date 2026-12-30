/**
 * Compact semi-circular gauge (0–100 %) for tactical dashboards.
 */

type Props = {
  value: number;
  label: string;
  hint?: string;
  /** When true, a high value uses alert colors (e.g. disinformation share). */
  danger?: boolean;
  emptyLabel?: string;
};

function gaugeColor(pct: number, danger: boolean) {
  const v = Math.min(100, Math.max(0, pct));
  if (danger) {
    if (v >= 35) return "#E53935";
    if (v >= 15) return "#FF9800";
    return "#3DDC84";
  }
  if (v >= 65) return "#3DDC84";
  if (v >= 35) return "#FFD54F";
  return "#E53935";
}

export function SemicircleGauge({
  value,
  label,
  hint,
  danger = false,
  emptyLabel = "—",
}: Props) {
  const hasData = Number.isFinite(value);
  const pct = hasData ? Math.min(100, Math.max(0, value)) : 0;
  const r = 44;
  const cx = 60;
  const cy = 58;
  const pathD = `M ${cx - r} ${cy} A ${r} ${r} 0 0 1 ${cx + r} ${cy}`;
  const arcLen = Math.PI * r;
  const dash = hasData && pct > 0 ? (pct / 100) * arcLen : 0;
  const stroke = gaugeColor(pct, danger);

  return (
    <div className="semicircle-gauge" title={hint}>
      <svg viewBox="0 0 120 72" className="semicircle-gauge-svg" aria-hidden>
        <path
          d={pathD}
          fill="none"
          stroke="var(--border-subtle, #2a3540)"
          strokeWidth={10}
          strokeLinecap="round"
        />
        {dash > 0 ? (
          <path
            d={pathD}
            fill="none"
            stroke={stroke}
            strokeWidth={10}
            strokeLinecap="round"
            pathLength={arcLen}
            strokeDasharray={`${dash} ${arcLen}`}
          />
        ) : null}
      </svg>
      <div className="semicircle-gauge-center mono">
        {hasData ? `${Math.round(pct)}%` : emptyLabel}
      </div>
      <div className="semicircle-gauge-label">{label}</div>
    </div>
  );
}

export function socmintTrustPercent(corroborated: number, total: number) {
  if (total <= 0) return null;
  return (corroborated / total) * 100;
}

export function socmintIwPercent(disinfo: number, total: number) {
  if (total <= 0) return null;
  return (disinfo / total) * 100;
}