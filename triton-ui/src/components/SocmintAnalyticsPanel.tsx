import {
  Area,
  AreaChart,
  Bar,
  BarChart,
  CartesianGrid,
  Cell,
  Pie,
  PieChart,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from "recharts";
import { pulseSeriesFromRows } from "../lib/socmintPulseSeries";
import { trustTagColor } from "../lib/socmint";
import { SocmintCorpusVisuals } from "./SocmintCorpusVisuals";

export type SocmintAnalyticsPayload = {
  ok?: boolean;
  source?: string;
  fallbackReason?: string;
  windowHours?: number;
  openSearchIndexTotal?: number | null;
  panels?: {
    kpi?: { rows?: Record<string, unknown>[] };
    latestHits?: { rows?: Record<string, unknown>[] };
    topPosts?: { rows?: Record<string, unknown>[] };
    topReposts?: { rows?: Record<string, unknown>[] };
    disinformation?: { rows?: Record<string, unknown>[] };
    trustMix?: { rows?: Record<string, unknown>[] };
    platformMix?: { rows?: Record<string, unknown>[] };
    intelMix?: { rows?: Record<string, unknown>[] };
    hourlyVolume?: { rows?: Record<string, unknown>[] };
    narrativeClusters?: { rows?: Record<string, unknown>[] };
  };
};

const TOOLTIP = {
  contentStyle: { background: "#1C2630", border: "1px solid #2A3540", color: "#E6EDF3" },
  labelStyle: { color: "#E6EDF3" },
  itemStyle: { color: "#8B9CAB" },
};

function chartRows(rows: Record<string, unknown>[] | undefined) {
  if (!rows?.length) return [];
  return rows.map((r) => ({
    name: String(r.name ?? "—"),
    value: Number(r.value ?? 0),
  }));
}

function pulseChartData(
  rows: Record<string, unknown>[] | undefined,
  windowHours?: number
) {
  return pulseSeriesFromRows(rows, windowHours).map((p) => ({
    name: p.label,
    value: p.value,
    t: p.t,
  }));
}

type Props = {
  data: SocmintAnalyticsPayload | null;
  /** Knox Volltext hit set — different source line than Trino 72h window. */
  openSearchLive?: boolean;
  searchQuery?: string;
  searchMode?: "fulltext" | "semantic";
  hitCount?: number;
  indexTotal?: number | null;
};

/** Trino 72h or OpenSearch-derived charts (below Live-Lage on #socmint). */
export function SocmintAnalyticsPanel({
  data,
  openSearchLive,
  searchQuery,
  searchMode = "fulltext",
  hitCount,
  indexTotal,
}: Props) {
  const p = data?.panels;
  const trust = chartRows(p?.trustMix?.rows);

  return (
    <div className="socmint-analytics analyses-ais" aria-label="SOCMINT Analysen">
      <p className="kpi-source-line mono" style={{ marginTop: 0 }}>
        {openSearchLive ? (
          <>
            CSS <code>triton_ops_text</code>
            {searchQuery
              ? searchMode === "semantic"
                ? ` · Semantik „${searchQuery}"`
                : ` · Volltext „${searchQuery}"`
              : " · aktuelle Treffer"}
            {hitCount != null ? ` · ${hitCount} Posts in Ansicht` : ""}
            {indexTotal != null ? ` · Index socmint≈${indexTotal}` : ""}
          </>
        ) : (
          <>
            Baltic <code>social_media_messages</code> · window {data?.windowHours ?? 72}h · Quelle:{" "}
            {data?.source ?? "…"}
            {data?.openSearchIndexTotal != null
              ? ` · CSS index socmint≈${data.openSearchIndexTotal}`
              : ""}
            {data?.fallbackReason ? ` — fallback (${data.fallbackReason})` : ""}
          </>
        )}
      </p>

      <SocmintCorpusVisuals data={data} indexTotal={indexTotal ?? data?.openSearchIndexTotal} />

      <div className="analyses-grid analyses-ais-grid">
        <section className="panel socmint-panel-hourly">
          <h2 className="panel-title">Pulse</h2>
          <p className="panel-subtitle">Post-Volumen im Zeitfenster (feine Zeitreihe)</p>
          <div style={{ height: 260 }}>
            <ResponsiveContainer width="100%" height="100%">
              <AreaChart data={pulseChartData(p?.hourlyVolume?.rows, data?.windowHours)}>
                <defs>
                  <linearGradient id="socmintPulseFill" x1="0" y1="0" x2="0" y2="1">
                    <stop offset="0%" stopColor="#4DA3FF" stopOpacity={0.45} />
                    <stop offset="100%" stopColor="#4DA3FF" stopOpacity={0.05} />
                  </linearGradient>
                </defs>
                <CartesianGrid strokeDasharray="3 3" stroke="#2A3540" vertical={false} />
                <XAxis
                  dataKey="name"
                  tick={{ fill: "#8B9CAB", fontSize: 10 }}
                  interval="preserveStartEnd"
                  minTickGap={28}
                />
                <YAxis allowDecimals={false} tick={{ fill: "#8B9CAB", fontSize: 11 }} width={36} />
                <Tooltip {...TOOLTIP} />
                <Area
                  type="monotone"
                  dataKey="value"
                  stroke="#4DA3FF"
                  strokeWidth={2}
                  fill="url(#socmintPulseFill)"
                  dot={false}
                  activeDot={{ r: 4, fill: "#4DA3FF" }}
                />
              </AreaChart>
            </ResponsiveContainer>
          </div>
        </section>

        <section className="panel">
          <h2 className="panel-title">Trust-Mix</h2>
          <p className="panel-subtitle">NiFi / Sketch-Tags</p>
          <div style={{ height: 260 }}>
            <ResponsiveContainer width="100%" height="100%">
              <PieChart>
                <Pie data={trust} dataKey="value" nameKey="name" innerRadius={48} outerRadius={72} paddingAngle={2}>
                  {trust.map((entry) => (
                    <Cell
                      key={entry.name}
                      fill={trustTagColor(entry.name, entry.name.includes("DISINFO"))}
                    />
                  ))}
                </Pie>
                <Tooltip {...TOOLTIP} />
              </PieChart>
            </ResponsiveContainer>
          </div>
        </section>

        <section className="panel">
          <h2 className="panel-title">Intel-Kategorie</h2>
          <ChartBarsSimple rows={p?.intelMix?.rows} />
        </section>

        <section className="panel">
          <h2 className="panel-title">Narrative-Cluster</h2>
          <p className="panel-subtitle">scenario_id — wiederkehrende IW-Kampagnen</p>
          <ChartBarsSimple rows={p?.narrativeClusters?.rows} color="#E53935" />
        </section>
      </div>

    </div>
  );
}

function ChartBarsSimple({
  rows,
  color = "#4DA3FF",
}: {
  rows?: Record<string, unknown>[];
  color?: string;
}) {
  const data = chartRows(rows);
  return (
    <div style={{ height: 220 }}>
      <ResponsiveContainer width="100%" height="100%">
        <BarChart data={data}>
          <CartesianGrid strokeDasharray="3 3" stroke="#2A3540" />
          <XAxis dataKey="name" tick={{ fill: "#8B9CAB", fontSize: 10 }} />
          <YAxis tick={{ fill: "#8B9CAB", fontSize: 11 }} />
          <Tooltip {...TOOLTIP} />
          <Bar dataKey="value" fill={color} radius={[4, 4, 0, 0]} />
        </BarChart>
      </ResponsiveContainer>
    </div>
  );
}