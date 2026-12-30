import { useMemo } from "react";
import {
  CartesianGrid,
  Cell,
  Legend,
  Pie,
  PieChart,
  PolarAngleAxis,
  PolarGrid,
  PolarRadiusAxis,
  Radar,
  RadarChart,
  ResponsiveContainer,
  Scatter,
  ScatterChart,
  Tooltip,
  XAxis,
  YAxis,
  ZAxis,
} from "recharts";
import {
  buildRedFleetShowcase,
  type RedFleetShowcaseView,
  type RusRegistryRow,
  type RusUnitRow,
  RUS_BASE_COLORS,
  RUS_CATEGORY_COLORS,
} from "../lib/red-fleet-showcase";

const TOOLTIP = {
  contentStyle: { background: "#1C2630", border: "1px solid #2A3540", color: "#E6EDF3" },
};

const CHART_CONTAINER_PROPS = { debounce: 80, minWidth: 0, minHeight: 0 } as const;

function finiteNum(v: unknown, fallback = 0): number {
  const n = typeof v === "number" ? v : Number(v);
  return Number.isFinite(n) ? n : fallback;
}

type Props = {
  registry: RusRegistryRow[];
  disposition: RusUnitRow[];
  restrictedCount?: number;
  sourceLabel?: string;
};

export function RedFleetShowcaseVisuals({ registry, disposition, restrictedCount = 0, sourceLabel }: Props) {
  const view = useMemo(
    () => buildRedFleetShowcase(registry, disposition, restrictedCount),
    [registry, disposition, restrictedCount]
  );

  if (!view.totalUnits) {
    return (
      <section className="panel red-fleet-showcase-empty">
        <p className="panel-subtitle">Keine Red-Fleet-Einheiten für die Showcase-Visualisierung.</p>
      </section>
    );
  }

  return (
    <div className="red-fleet-showcase" aria-label="Red Fleet operational showcase">
      <header className="red-fleet-showcase-hero">
        <div>
          <h2 className="red-fleet-showcase-title">Red Fleet operational status &amp; readiness</h2>
          <p className="red-fleet-showcase-sub mono">
            {view.totalUnits} units · registry + 24h kinematics
            {sourceLabel ? ` · ${sourceLabel}` : ""} · Cloudera Triton
          </p>
        </div>
        <MotionKpis view={view} />
      </header>

      <MotionOverviewGrid view={view} />

      <section className="panel red-fleet-showcase-panel red-fleet-showcase-wide">
        <h3 className="red-fleet-panel-title">Red Fleet deployment flow</h3>
        <p className="red-fleet-panel-sub">Home base → vessel category → default mission state</p>
        <RedFleetDeploymentFlow view={view} />
      </section>

      <section className="panel red-fleet-showcase-panel red-fleet-showcase-wide">
        <h3 className="red-fleet-panel-title">Speed &amp; activity matrix — 24h kinematics</h3>
        <p className="red-fleet-panel-sub">Distance from home base vs max SOG</p>
        <div className="red-fleet-speed-layout">
          <div className="red-fleet-scatter-wrap">
            <ResponsiveContainer width="100%" height={280} {...CHART_CONTAINER_PROPS}>
              <ScatterChart margin={{ top: 12, right: 16, bottom: 8, left: 8 }}>
                <CartesianGrid stroke="#2A3540" strokeDasharray="3 3" />
                <XAxis
                  type="number"
                  dataKey="plotDistKm"
                  name="Dist km"
                  unit=" km"
                  domain={[0, view.speedScatter.axisMaxKm]}
                  stroke="#8B9CAB"
                  fontSize={10}
                  label={{ value: "Distance to home base (km)", position: "bottom", fill: "#8B9CAB", fontSize: 10 }}
                />
                <YAxis
                  type="number"
                  dataKey="maxSog"
                  name="Max SOG"
                  unit=" kn"
                  stroke="#8B9CAB"
                  fontSize={10}
                  label={{
                    value: "24h max SOG (kn)",
                    angle: -90,
                    position: "insideLeft",
                    fill: "#8B9CAB",
                    fontSize: 10,
                  }}
                />
                <ZAxis type="category" dataKey="category" />
                <Tooltip
                  {...TOOLTIP}
                  formatter={(v: number, name: string, item) => {
                    const row = item?.payload as {
                      maxSog?: number;
                      distKm?: number;
                      isDistOutlier?: boolean;
                    };
                    if (name === "Max SOG" || name === "maxSog") {
                      return [`${finiteNum(row?.maxSog ?? v).toFixed(1)} kn`, "24h max SOG"];
                    }
                    if (row?.isDistOutlier && row.distKm != null) {
                      return [
                        `${finiteNum(row.distKm).toFixed(0)} km (long-range, off-scale)`,
                        "Distance",
                      ];
                    }
                    return [`${finiteNum(v).toFixed(0)} km`, "Distance"];
                  }}
                  labelFormatter={(_, payload) =>
                    payload?.[0]?.payload ? `${payload[0].payload.name} (${payload[0].payload.category})` : ""
                  }
                />
                <Scatter data={view.speedScatter.points} fill="#4FC3F7">
                  {view.speedScatter.points.map((p) => (
                    <Cell
                      key={`${p.mmsi ?? p.name}-${p.plotDistKm}`}
                      fill={p.color}
                      fillOpacity={p.isDistOutlier ? 1 : 0.85}
                      stroke={p.isDistOutlier ? "#E6EDF3" : undefined}
                      strokeWidth={p.isDistOutlier ? 1.2 : 0}
                    />
                  ))}
                </Scatter>
              </ScatterChart>
            </ResponsiveContainer>
            {view.speedScatter.outlierCount > 0 ? (
              <p className="red-fleet-scatter-footnote mono">
                {view.speedScatter.outlierCount} unit
                {view.speedScatter.outlierCount === 1 ? "" : "s"} beyond {view.speedScatter.axisMaxKm} km (shown at
                axis edge; hover for true distance)
              </p>
            ) : null}
          </div>
          <aside className="red-fleet-speed-aside">
            <p className="red-fleet-aside-title">Fleet kinematic summary</p>
            <ul className="red-fleet-summary-list mono">
              <li>
                <span>Units underway</span>
                <span>
                  {view.totalUnits} ({view.transitPct}%)
                </span>
              </li>
              <li>
                <span>Avg max SOG</span>
                <span>
                  {(view.speedPoints.reduce((s, p) => s + p.maxSog, 0) / view.totalUnits).toFixed(1)} kn
                </span>
              </li>
              <li>
                <span>Peak SOG</span>
                <span>{view.topTransit[0]?.maxSog.toFixed(1) ?? "—"} kn</span>
              </li>
              <li>
                <span>Long range (&gt;500 km)</span>
                <span>{view.speedPoints.filter((p) => p.distKm > 500).length}</span>
              </li>
            </ul>
            <p className="red-fleet-aside-title">Distribution of 24h max SOG</p>
            <SogBucketList buckets={view.sogBuckets} />
          </aside>
        </div>
      </section>

      <section className="panel red-fleet-showcase-panel red-fleet-showcase-wide">
        <h3 className="red-fleet-panel-title">Fleet composition — categories, projects &amp; crew</h3>
        <div className="red-fleet-composition-grid">
          <CrewCategoryBars groups={view.crewByCategory} totalCrew={view.totalCrew} />
          <CommissioningTimeline points={view.commissioning} />
        </div>
      </section>
    </div>
  );
}

function MotionKpis({ view }: { view: RedFleetShowcaseView }) {
  const cards = [
    { label: "Units live", value: String(view.totalUnits), tone: "cyan" },
    { label: "Crew", value: view.totalCrew.toLocaleString("en-GB"), tone: "neutral" },
    { label: "Transit", value: `${view.transitPct}%`, tone: "ok" },
    { label: "In restricted areas", value: String(view.restrictedCount), tone: view.restrictedCount ? "alert" : "neutral" },
  ];
  return (
    <div className="red-fleet-kpi-row">
      {cards.map((c) => (
        <div key={c.label} className={`red-fleet-kpi red-fleet-kpi--${c.tone}`}>
          <span className="red-fleet-kpi-val mono">{c.value}</span>
          <span className="red-fleet-kpi-label">{c.label}</span>
        </div>
      ))}
    </div>
  );
}

function radarChartRows(view: RedFleetShowcaseView) {
  const axes = view.radarSeries[0]?.metrics.map((m) => m.axis) ?? [];
  return axes.map((axis) => {
    const row: Record<string, string | number> = { axis };
    for (const s of view.radarSeries) {
      row[s.category] = s.metrics.find((m) => m.axis === axis)?.value ?? 0;
    }
    return row;
  });
}

function MotionOverviewGrid({ view }: { view: RedFleetShowcaseView }) {
  const radarData = useMemo(() => radarChartRows(view), [view]);
  return (
    <div className="red-fleet-overview-grid">
      <section className="panel red-fleet-showcase-panel">
        <h3 className="red-fleet-panel-title">Fleet composition by project class</h3>
        <p className="red-fleet-panel-sub mono">n={view.totalUnits} units</p>
        <ProjectClassBars bars={view.projectBars} />
      </section>

      <section className="panel red-fleet-showcase-panel">
        <h3 className="red-fleet-panel-title">Readiness &amp; mission eligibility</h3>
        <p className="red-fleet-panel-sub mono">
          {view.missionEligible} eligible · {view.missionStandby} home standby
        </p>
        <div className="red-fleet-radar-wrap">
          <ResponsiveContainer width="100%" height={220} {...CHART_CONTAINER_PROPS}>
            <RadarChart data={radarData} outerRadius="70%">
              <PolarGrid stroke="#2A3540" />
              <PolarAngleAxis dataKey="axis" tick={{ fill: "#8B9CAB", fontSize: 8 }} />
              <PolarRadiusAxis angle={30} domain={[0, 100]} tick={false} axisLine={false} />
              {view.radarSeries.map((s) => (
                <Radar
                  key={s.category}
                  name={s.category}
                  dataKey={s.category}
                  stroke={s.color}
                  fill={s.color}
                  fillOpacity={0.18}
                  strokeWidth={1.2}
                />
              ))}
              <Legend wrapperStyle={{ fontSize: 9 }} />
              <Tooltip {...TOOLTIP} />
            </RadarChart>
          </ResponsiveContainer>
        </div>
      </section>

      <section className="panel red-fleet-showcase-panel">
        <h3 className="red-fleet-panel-title">Base complement &amp; dispersal</h3>
        <p className="red-fleet-panel-sub mono">n={view.totalUnits}</p>
        <ResponsiveContainer width="100%" height={200} {...CHART_CONTAINER_PROPS}>
          <PieChart>
            <Pie
              data={view.baseMix}
              dataKey="count"
              nameKey="label"
              cx="50%"
              cy="50%"
              innerRadius={48}
              outerRadius={72}
              paddingAngle={2}
            >
              {view.baseMix.map((b) => (
                <Cell key={b.id} fill={b.color ?? RUS_BASE_COLORS[b.id] ?? "#5C6BC0"} />
              ))}
            </Pie>
            <Tooltip {...TOOLTIP} />
            <Legend wrapperStyle={{ fontSize: 9 }} />
          </PieChart>
        </ResponsiveContainer>
        <ul className="red-fleet-base-legend mono">
          {view.baseMix.map((b) => (
            <li key={b.id}>
              <span className="red-fleet-swatch" style={{ background: b.color }} />
              {b.label} — {b.count} ({((b.count / view.totalUnits) * 100).toFixed(1)}%)
            </li>
          ))}
        </ul>
      </section>

      <section className="panel red-fleet-showcase-panel">
        <h3 className="red-fleet-panel-title">Unit transit tracking (24h max SOG)</h3>
        <TransitBars items={view.topTransit} max={view.topTransit[0]?.maxSog ?? 1} />
      </section>
    </div>
  );
}

function ProjectClassBars({ bars }: { bars: RedFleetShowcaseView["projectBars"] }) {
  return (
    <div className="red-fleet-project-list">
      {bars.slice(0, 10).map((bar) => (
        <div key={bar.projectLabel} className="red-fleet-project-row">
          <div className="red-fleet-project-meta">
            <span className="red-fleet-project-name">{bar.projectLabel}</span>
            <span className="mono red-fleet-project-count">{bar.units.length}</span>
          </div>
          <div className="red-fleet-project-track">
            {bar.units.map((u) => (
              <span
                key={u.name}
                className="red-fleet-project-seg"
                style={{ background: bar.color, flex: 1 }}
                title={`${u.name} · crew ${u.crew}`}
              />
            ))}
          </div>
          <p className="red-fleet-project-names mono">
            {bar.units
              .map((u) => u.name)
              .slice(0, 4)
              .join(", ")}
            {bar.units.length > 4 ? "…" : ""}
          </p>
        </div>
      ))}
      {bars.length > 10 ? <p className="red-fleet-panel-sub mono">+{bars.length - 10} more project classes</p> : null}
    </div>
  );
}

function TransitBars({ items, max }: { items: { name: string; maxSog: number }[]; max: number }) {
  return (
    <ul className="red-fleet-transit-bars">
      {items.map((item) => (
        <li key={item.name}>
          <span className="red-fleet-transit-name">{item.name}</span>
          <span className="red-fleet-transit-bar">
            <span style={{ width: `${(item.maxSog / max) * 100}%` }} />
          </span>
          <span className="mono red-fleet-transit-val">{item.maxSog.toFixed(1)} kn</span>
        </li>
      ))}
    </ul>
  );
}

function SogBucketList({ buckets }: { buckets: RedFleetShowcaseView["sogBuckets"] }) {
  return (
    <ul className="red-fleet-sog-buckets">
      {buckets.map((b) => (
        <li key={b.label}>
          <span className="mono">{b.label}</span>
          <span className="red-fleet-sog-squares">
            {Array.from({ length: Math.min(b.count, 12) }).map((_, i) => (
              <span key={i} className="red-fleet-sog-sq" />
            ))}
          </span>
          <span className="mono">{b.count}</span>
        </li>
      ))}
    </ul>
  );
}

function RedFleetDeploymentFlow({ view }: { view: RedFleetShowcaseView }) {
  const { deploymentSankey: sk } = view;
  const cols = [
    { title: "Home base", entries: sk.bases, colorFn: (id: string) => RUS_BASE_COLORS[id] ?? "#5C6BC0" },
    {
      title: "Vessel category",
      entries: sk.categories,
      colorFn: (id: string) => RUS_CATEGORY_COLORS[id] ?? RUS_CATEGORY_COLORS.other,
    },
    { title: "Mission state", entries: sk.missions, colorFn: (id: string) => (id === "Eligible Mission" ? "#26C6DA" : "#FF9800") },
  ];
  return (
    <div className="red-fleet-flow-layout">
      <div className="red-fleet-flow-cols">
        {cols.map((col) => (
          <div key={col.title} className="red-fleet-flow-col">
            <span className="red-fleet-flow-col-title">{col.title}</span>
            <ul>
              {col.entries.map((e) => (
                <li key={e.id}>
                  <span className="red-fleet-swatch" style={{ background: col.colorFn(e.id) }} />
                  <span className="red-fleet-flow-label">{e.label}</span>
                  <span className="mono">{e.count}</span>
                </li>
              ))}
            </ul>
          </div>
        ))}
      </div>
      <aside className="red-fleet-flow-aside mono">
        <p>
          <strong>{view.totalUnits}</strong> total units
        </p>
        <p>
          {view.missionEligible} mission eligible · {view.missionStandby} home standby
        </p>
        <p>{view.transitPct}% transit (24h)</p>
        <p className="red-fleet-flow-links-title">Sample flows</p>
        <ul>
          {[...sk.links01, ...sk.links12]
            .sort((a, b) => b.value - a.value)
            .slice(0, 8)
            .map((l) => (
              <li key={`${l.source}-${l.target}`}>
                {l.source} → {l.target}: {l.value}
              </li>
            ))}
        </ul>
      </aside>
    </div>
  );
}

function CrewCategoryBars({
  groups,
  totalCrew,
}: {
  groups: RedFleetShowcaseView["crewByCategory"];
  totalCrew: number;
}) {
  return (
    <div className="red-fleet-crew-bars">
      {groups.map((g) => {
        const crewSum = g.units.reduce((s, u) => s + u.crew, 0);
        return (
          <div key={g.category} className="red-fleet-crew-row">
            <div className="red-fleet-crew-head">
              <span style={{ color: g.color }}>{g.category}</span>
              <span className="mono">
                {g.units.length} units · {crewSum} crew
              </span>
            </div>
            <div className="red-fleet-crew-track">
              {g.units.map((u) => (
                <span
                  key={u.name}
                  className="red-fleet-crew-seg"
                  style={{ flex: u.crew, background: `${g.color}88`, borderColor: g.color }}
                  title={`${u.name}: ${u.crew}`}
                >
                  <span className="mono">{u.crew}</span>
                </span>
              ))}
            </div>
          </div>
        );
      })}
      <p className="red-fleet-panel-sub mono">Total embarked crew: {totalCrew.toLocaleString("en-GB")}</p>
    </div>
  );
}

function CommissioningTimeline({ points }: { points: RedFleetShowcaseView["commissioning"] }) {
  if (!points.length) return <p className="panel-subtitle">No commissioning years in registry.</p>;
  const minY = Math.min(...points.map((p) => p.year));
  const maxY = Math.max(...points.map((p) => p.year));
  const span = Math.max(maxY - minY, 1);
  return (
    <div className="red-fleet-timeline">
      <p className="red-fleet-panel-title">Fleet commissioning timeline</p>
      <div className="red-fleet-timeline-axis mono">
        <span>{minY}</span>
        <span>{maxY}</span>
      </div>
      <div className="red-fleet-timeline-plot">
        {points.map((p) => (
          <span
            key={`${p.year}-${p.name}`}
            className="red-fleet-timeline-dot"
            style={{
              left: `${((p.year - minY) / span) * 92 + 4}%`,
              background: p.color,
            }}
            title={`${p.year} ${p.name}`}
          />
        ))}
      </div>
      <ul className="red-fleet-timeline-legend mono">
        {points
          .filter((_, i) => i % 3 === 0)
          .slice(0, 12)
          .map((p) => (
            <li key={p.name}>
              {p.year} {p.name}
            </li>
          ))}
      </ul>
    </div>
  );
}