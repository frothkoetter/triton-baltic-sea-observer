import { useMemo } from "react";
import {
  Area,
  AreaChart,
  CartesianGrid,
  Cell,
  Legend,
  Pie,
  PieChart,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from "recharts";
import type { SocmintAnalyticsPayload } from "./SocmintAnalyticsPanel";
import {
  DEMO_CORPUS,
  mergeCorpusWithAnalytics,
  type SocmintCorpusView,
} from "../lib/socmint-corpus-showcase";

const TOOLTIP = {
  contentStyle: { background: "#1C2630", border: "1px solid #2A3540", color: "#E6EDF3" },
  labelStyle: { color: "#E6EDF3" },
  itemStyle: { color: "#8B9CAB" },
};

type Props = {
  data: SocmintAnalyticsPayload | null;
  indexTotal?: number | null;
};

export function SocmintCorpusVisuals({ data, indexTotal }: Props) {
  const view = useMemo(() => {
    const kpi = data?.panels?.kpi?.rows?.[0];
    const posts = Number(kpi?.posts ?? 0);
    const disinfo = Number(kpi?.disinfo_posts ?? 0);
    return mergeCorpusWithAnalytics(DEMO_CORPUS, {
      indexTotal: indexTotal ?? data?.openSearchIndexTotal,
      posts,
      disinfoPosts: disinfo,
      source: data?.source,
      windowHours: data?.windowHours,
    });
  }, [data, indexTotal]);

  return (
    <div className="socmint-corpus-visuals" aria-label="SOCMINT corpus analytics">
      <header className="socmint-corpus-hero">
        <h2 className="socmint-corpus-title">Disinformation &amp; narrative influence</h2>
        <p className="socmint-corpus-sub mono">
          OpenSearch NLP · sentiment, amplification, narrative clusters · {view.corpusLabel}
        </p>
      </header>

      <div className="socmint-corpus-kpi-row">
        {view.kpis.map((k) => (
          <KpiCard key={k.label} {...k} />
        ))}
      </div>

      <div className="socmint-corpus-grid">
        <section className="panel socmint-corpus-panel">
          <h3 className="panel-title">Sentiment &amp; narrative intensity</h3>
          <SentimentDonut segments={view.sentimentSegments} />
        </section>

        <section className="panel socmint-corpus-panel">
          <h3 className="panel-title">Platform dynamics</h3>
          <PlatformCompare bars={view.platformBars} languages={view.languages} />
        </section>

        <section className="panel socmint-corpus-panel">
          <h3 className="panel-title">Key disinformation narratives</h3>
          <NarrativeList items={view.narratives} />
        </section>
      </div>

      <section className="panel socmint-corpus-panel socmint-corpus-wide">
        <h3 className="panel-title">Temporal influence surge &amp; bot activity index</h3>
        <p className="panel-subtitle">Natural community shares vs. bot amplification (corpus model)</p>
        <div style={{ height: 280 }}>
          <ResponsiveContainer width="100%" height="100%">
            <AreaChart data={view.influenceSeries}>
              <defs>
                <linearGradient id="naturalFill" x1="0" y1="0" x2="0" y2="1">
                  <stop offset="0%" stopColor="#4DA3FF" stopOpacity={0.5} />
                  <stop offset="100%" stopColor="#4DA3FF" stopOpacity={0.05} />
                </linearGradient>
                <linearGradient id="botFill" x1="0" y1="0" x2="0" y2="1">
                  <stop offset="0%" stopColor="#E53935" stopOpacity={0.45} />
                  <stop offset="100%" stopColor="#E53935" stopOpacity={0.05} />
                </linearGradient>
              </defs>
              <CartesianGrid stroke="#2A3540" strokeDasharray="3 3" vertical={false} />
              <XAxis dataKey="day" tick={{ fill: "#8B9CAB", fontSize: 9 }} interval={4} />
              <YAxis tick={{ fill: "#8B9CAB", fontSize: 10 }} width={44} />
              <Tooltip {...TOOLTIP} />
              <Legend wrapperStyle={{ fontSize: 11, color: "#8B9CAB" }} />
              <Area
                type="monotone"
                dataKey="natural"
                name="Natural community shares"
                stroke="#4DA3FF"
                fill="url(#naturalFill)"
                stackId="a"
              />
              <Area
                type="monotone"
                dataKey="bot"
                name="Bot amplification index"
                stroke="#E53935"
                fill="url(#botFill)"
                stackId="a"
              />
            </AreaChart>
          </ResponsiveContainer>
        </div>
      </section>

      <section className="panel socmint-corpus-panel socmint-corpus-wide socmint-topic-surge">
        <header className="socmint-topic-head">
          <div>
            <h3 className="panel-title">Temporal topic surges</h3>
            <p className="panel-subtitle mono">Date histogram &amp; LDA topic model · December 2026</p>
          </div>
          <aside className="socmint-surge-stats mono">
            <div>
              <span>Max 24h surge</span>
              <strong>{view.surgeStats.max24h.toLocaleString()} msgs</strong>
              <span>{view.surgeStats.maxDay}</span>
            </div>
            <div>
              <span>Daily baseline</span>
              <strong>{view.surgeStats.baseline.toLocaleString()}</strong>
            </div>
            <div>
              <span>Volatility</span>
              <strong>{view.surgeStats.volatility}</strong>
            </div>
            <div>
              <span>Topic divergence (JS)</span>
              <strong>{view.surgeStats.divergence}</strong>
            </div>
          </aside>
        </header>

        <div className="socmint-topic-layout">
          <ul className="socmint-topic-legend">
            {view.topics.map((t) => (
              <li key={t.id} style={{ borderColor: t.color }}>
                <span className="socmint-topic-pct">{t.sharePct}%</span>
                <span className="socmint-topic-name">{t.label}</span>
                <span className="socmint-topic-kw">{t.keywords.join(" · ")}</span>
              </li>
            ))}
          </ul>
          <div className="socmint-topic-chart">
            <TopicStackedChart view={view} />
          </div>
        </div>
      </section>

      <section className="panel socmint-corpus-panel socmint-corpus-wide">
        <h3 className="panel-title">Semantic co-occurrence network</h3>
        <p className="panel-subtitle">Significant text clusters · PMI-weighted edges (showcase)</p>
        <div className="socmint-network-layout">
          <SemanticNetwork view={view} />
          <aside className="socmint-bigrams">
            <p className="socmint-bigrams-title">Top co-occurring bigrams</p>
            <ul>
              {view.bigrams.map((b) => (
                <li key={b.pair}>
                  <span>{b.pair}</span>
                  <span className="mono">{b.count.toLocaleString()}</span>
                </li>
              ))}
            </ul>
          </aside>
        </div>
      </section>
    </div>
  );
}

function KpiCard({
  label,
  value,
  sub,
  tone = "default",
}: {
  label: string;
  value: string;
  sub?: string;
  tone?: "default" | "warn" | "alert" | "gold";
}) {
  return (
    <div className={`socmint-corpus-kpi socmint-corpus-kpi--${tone}`}>
      <span className="socmint-corpus-kpi-label">{label}</span>
      <span className="socmint-corpus-kpi-value">{value}</span>
      {sub ? <span className="socmint-corpus-kpi-sub mono">{sub}</span> : null}
    </div>
  );
}

function SentimentDonut({ segments }: { segments: SocmintCorpusView["sentimentSegments"] }) {
  return (
    <div className="socmint-sentiment-donut">
      <div style={{ height: 220 }}>
        <ResponsiveContainer width="100%" height="100%">
          <PieChart>
            <Pie data={segments} dataKey="value" nameKey="name" innerRadius={52} outerRadius={78} paddingAngle={1}>
              {segments.map((s) => (
                <Cell key={s.name} fill={s.color} />
              ))}
            </Pie>
            <Tooltip {...TOOLTIP} />
          </PieChart>
        </ResponsiveContainer>
      </div>
      <ul className="socmint-segment-legend">
        {segments.map((s) => (
          <li key={s.name}>
            <span className="dot" style={{ background: s.color }} />
            <span>{s.name}</span>
            <span className="mono">
              {s.value.toLocaleString()} ({s.pct}%)
            </span>
          </li>
        ))}
      </ul>
    </div>
  );
}

function PlatformCompare({
  bars,
  languages,
}: {
  bars: SocmintCorpusView["platformBars"];
  languages: SocmintCorpusView["languages"];
}) {
  return (
    <section className="socmint-platform-compare">
      {bars.map((row) => {
        const max = Math.max(row.x, row.telegram, 1);
        return (
          <div key={row.label} className="socmint-platform-row">
            <span className="socmint-platform-label">{row.label}</span>
            <div className="socmint-dual-bar">
              <span style={{ width: `${(row.x / max) * 100}%` }} className="x" title={`X ${row.x}`} />
              <span
                style={{ width: `${(row.telegram / max) * 100}%` }}
                className="tg"
                title={`Telegram ${row.telegram}`}
              />
            </div>
            <span className="mono socmint-platform-vals">
              X {row.x}
              {row.unit ? row.unit : ""} · TG {row.telegram}
              {row.unit ? row.unit : ""}
            </span>
          </div>
        );
      })}
      <div className="socmint-lang-row mono">
        {languages.map((l) => (
          <span key={l.code}>
            {l.code} {l.pct}%
          </span>
        ))}
      </div>
    </section>
  );
}

function NarrativeList({ items }: { items: SocmintCorpusView["narratives"] }) {
  return (
    <ol className="socmint-narrative-list">
      {items.map((n, i) => (
        <li key={n.title}>
          <span className="socmint-narrative-rank">{i + 1}</span>
          <div>
            <strong>{n.title}</strong>
            <span className="mono">
              {n.msgs.toLocaleString()} msgs · Amplification {n.amplification}×
            </span>
          </div>
        </li>
      ))}
    </ol>
  );
}

function TopicStackedChart({ view }: { view: SocmintCorpusView }) {
  const chartData = view.dailyTopics.map((d) => ({
    name: String(d.dayNum),
    ...d.topics,
    total: d.total,
  }));
  return (
    <div style={{ height: 300, position: "relative" }}>
      <ResponsiveContainer width="100%" height="100%">
        <AreaChart data={chartData}>
          {view.topics.map((t) => (
            <Area
              key={t.id}
              type="monotone"
              dataKey={t.id}
              stackId="topics"
              stroke={t.color}
              fill={t.color}
              fillOpacity={0.75}
            />
          ))}
          <CartesianGrid stroke="#2A3540" strokeDasharray="3 3" vertical={false} />
          <XAxis dataKey="name" tick={{ fill: "#8B9CAB", fontSize: 9 }} interval={2} />
          <YAxis tick={{ fill: "#8B9CAB", fontSize: 10 }} width={40} />
          <Tooltip {...TOOLTIP} />
        </AreaChart>
      </ResponsiveContainer>
      <div className="socmint-surge-flags">
        {view.surgeFlags.map((f) => (
          <span
            key={f.dayNum}
            className="socmint-surge-flag"
            style={{ left: `${((f.dayNum - 1) / 30) * 100}%`, borderColor: f.color }}
            title={f.label}
          >
            {f.dayNum}
          </span>
        ))}
      </div>
    </div>
  );
}

function SemanticNetwork({ view }: { view: SocmintCorpusView }) {
  const byId = new Map(view.networkNodes.map((n) => [n.id, n]));
  return (
    <svg className="socmint-semantic-graph" viewBox="0 0 100 100" role="img" aria-label="Semantic network">
      {view.networkEdges.map((e) => {
        const a = byId.get(e.from);
        const b = byId.get(e.to);
        if (!a || !b) return null;
        return (
          <line
            key={`${e.from}-${e.to}`}
            x1={a.x}
            y1={a.y}
            x2={b.x}
            y2={b.y}
            stroke="#4DA3FF"
            strokeOpacity={0.25}
            strokeWidth={0.4}
          />
        );
      })}
      {view.networkNodes.map((n) => (
        <g key={n.id}>
          <circle
            cx={n.x}
            cy={n.y}
            r={n.r}
            fill={view.clusterColors[n.cluster] ?? "#8B9CAB"}
            fillOpacity={0.85}
            stroke="#E6EDF3"
            strokeWidth={0.2}
          />
          <text x={n.x} y={n.y + n.r + 3} textAnchor="middle" className="socmint-net-label">
            {n.label.length > 14 ? n.label.slice(0, 12) + "…" : n.label}
          </text>
        </g>
      ))}
    </svg>
  );
}