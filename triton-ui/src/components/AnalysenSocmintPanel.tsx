import { Bar, BarChart, CartesianGrid, Cell, Pie, PieChart, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";
import { DataTable } from "./DataTable";
import { setAppHash } from "../lib/app-nav-hash";
import { SocmintGaugeRow } from "./SocmintGaugeRow";
import { trustTagColor } from "../lib/socmint";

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

function hourlyBars(rows: Record<string, unknown>[] | undefined) {
  if (!rows?.length) return [];
  return rows.map((r) => {
    const raw = r.hour_bucket ?? r.Hour_Bucket;
    const label =
      raw == null
        ? "—"
        : typeof raw === "string"
          ? raw.replace("T", " ").slice(0, 16)
          : String(raw);
    return { name: label, value: Number(r.value ?? 0) };
  });
}

function shortTweet(t: unknown, max = 72) {
  const s = String(t ?? "");
  return s.length > max ? `${s.slice(0, max)}…` : s;
}

type Props = { data: SocmintAnalyticsPayload | null };

export function AnalysenSocmintPanel({ data }: Props) {
  const p = data?.panels;
  const kpi = p?.kpi?.rows?.[0];
  const trust = chartRows(p?.trustMix?.rows);
  const topEng =
    p?.topPosts?.rows?.map((r) => ({
      name: `@${r.user_username}`,
      value: Number(r.engagement ?? 0),
      full: String(r.tweet ?? ""),
    })) ?? [];
  const topRt =
    p?.topReposts?.rows?.map((r) => ({
      name: `@${r.user_username}`,
      value: Number(r.retweets ?? 0),
      full: String(r.tweet ?? ""),
    })) ?? [];

  return (
    <div className="analyses-ais socmint-analytics">
      <p className="kpi-source-line mono" style={{ marginTop: 0 }}>
        Baltic <code>social_media_messages</code> · window {data?.windowHours ?? 72}h · Quelle:{" "}
        {data?.source ?? "…"}
        {data?.openSearchIndexTotal != null ? ` · CSS index socmint≈${data.openSearchIndexTotal}` : ""}
        {data?.fallbackReason ? ` — fallback (${data.fallbackReason})` : ""}
        {" · "}
        <button type="button" className="linkish-btn mono" onClick={() => setAppHash("socmint")}>
          Live-Karte #socmint
        </button>
      </p>

      <SocmintGaugeRow
        postCount={Number(kpi?.posts ?? 0)}
        corroborated={Number(kpi?.corroborated ?? 0)}
        disinfo={Number(kpi?.disinfo_posts ?? 0)}
        indexTotal={data?.openSearchIndexTotal ?? null}
      />

      <div className="kpi-row">
        <div className="kpi">
          <div className="kpi-value">{Number(kpi?.posts ?? 0)}</div>
          <div className="kpi-label">Posts</div>
        </div>
        <div className="kpi">
          <div className="kpi-value" style={{ color: "#E53935" }}>
            {Number(kpi?.disinfo_posts ?? 0)}
          </div>
          <div className="kpi-label">Desinformation</div>
        </div>
        <div className="kpi">
          <div className="kpi-value" style={{ color: "#3DDC84" }}>
            {Number(kpi?.corroborated ?? 0)}
          </div>
          <div className="kpi-label">Sensor bestätigt</div>
        </div>
        <div className="kpi">
          <div className="kpi-value">{Number(kpi?.total_retweets ?? 0)}</div>
          <div className="kpi-label">Retweets Σ</div>
        </div>
        <div className="kpi">
          <div className="kpi-value">{Number(kpi?.avg_engagement ?? 0).toFixed(0)}</div>
          <div className="kpi-label">Ø Engagement</div>
        </div>
      </div>

      <div className="analyses-grid analyses-ais-grid">
        <section className="panel socmint-panel-hourly">
          <h2 className="panel-title">Pulse (Stunden)</h2>
          <p className="panel-subtitle">Post-Volumen im Zeitfenster</p>
          <div style={{ height: 260 }}>
            <ResponsiveContainer width="100%" height="100%">
              <BarChart data={hourlyBars(p?.hourlyVolume?.rows)}>
                <CartesianGrid strokeDasharray="3 3" stroke="#2A3540" />
                <XAxis dataKey="name" tick={{ fill: "#8B9CAB", fontSize: 10 }} interval="preserveStartEnd" />
                <YAxis tick={{ fill: "#8B9CAB", fontSize: 11 }} />
                <Tooltip {...TOOLTIP} />
                <Bar dataKey="value" fill="#4DA3FF" radius={[4, 4, 0, 0]} />
              </BarChart>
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
          <h2 className="panel-title">Top Engagement</h2>
          <p className="panel-subtitle">3× RT + Likes + Replies</p>
          <div style={{ height: 260 }}>
            <ResponsiveContainer width="100%" height="100%">
              <BarChart layout="vertical" data={topEng} margin={{ left: 8, right: 16 }}>
                <CartesianGrid strokeDasharray="3 3" stroke="#2A3540" />
                <XAxis type="number" tick={{ fill: "#8B9CAB", fontSize: 11 }} />
                <YAxis type="category" dataKey="name" width={72} tick={{ fill: "#8B9CAB", fontSize: 10 }} />
                <Tooltip {...TOOLTIP} formatter={(v, _n, p) => [v, shortTweet((p as { payload?: { full?: string } }).payload?.full, 120)]} />
                <Bar dataKey="value" fill="#FFB020" radius={[0, 4, 4, 0]} />
              </BarChart>
            </ResponsiveContainer>
          </div>
        </section>

        <section className="panel">
          <h2 className="panel-title">Top Reposts</h2>
          <p className="panel-subtitle">metrics_retweets</p>
          <div style={{ height: 260 }}>
            <ResponsiveContainer width="100%" height="100%" minHeight={220}>
              <BarChart layout="vertical" data={topRt} margin={{ left: 8, right: 16 }}>
                <CartesianGrid strokeDasharray="3 3" stroke="#2A3540" />
                <XAxis type="number" tick={{ fill: "#8B9CAB", fontSize: 11 }} />
                <YAxis type="category" dataKey="name" width={72} tick={{ fill: "#8B9CAB", fontSize: 10 }} />
                <Tooltip {...TOOLTIP} />
                <Bar dataKey="value" fill="#B388FF" radius={[0, 4, 4, 0]} />
              </BarChart>
            </ResponsiveContainer>
          </div>
        </section>

        <section className="panel">
          <h2 className="panel-title">Plattformen</h2>
          <ChartBarsSimple rows={p?.platformMix?.rows} />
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

      <section className="panel socmint-disinfo-spotlight" style={{ marginTop: 8 }}>
        <h2 className="panel-title">Desinformation — Spotlight</h2>
        <p className="panel-subtitle">Bestätigte IW-Hinweise mit Verifikationsnotiz</p>
        <div className="socmint-disinfo-cards">
          {(p?.disinformation?.rows ?? []).map((r, i) => (
            <article key={`${r.ts}-${i}`} className="socmint-disinfo-card">
              <header className="mono">
                <span className="socmint-disinfo-user">@{String(r.user_username ?? "?")}</span>
                <span>{String(r.platform ?? "x")}</span>
                <span>{String(r.ts ?? "").replace("T", " ").slice(0, 19)}</span>
              </header>
              <p className="socmint-disinfo-tweet">{String(r.tweet ?? "")}</p>
              {r.verification_notes ? (
                <p className="socmint-disinfo-note mono">{String(r.verification_notes)}</p>
              ) : null}
            </article>
          ))}
          {!p?.disinformation?.rows?.length ? (
            <p className="panel-subtitle">Keine IW-Posts im Fenster.</p>
          ) : null}
        </div>
      </section>

      <section className="panel" style={{ marginTop: 8 }}>
        <h2 className="panel-title">Latest hits</h2>
        <p className="panel-subtitle">Neueste Baltic-Posts</p>
        <DataTable
          columns={["ts", "user_username", "platform", "trust_tag", "intel_category", "engagement", "tweet"]}
          rows={(p?.latestHits?.rows ?? []).map((r) => ({
            ...r,
            tweet: shortTweet(r.tweet, 100),
          }))}
        />
      </section>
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