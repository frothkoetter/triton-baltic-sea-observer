/** Showcase corpus metrics (200k SOCMINT) aligned with design mockups; scaled when live KPIs exist. */

export type CorpusKpi = { label: string; value: string; sub?: string; tone?: "default" | "warn" | "alert" | "gold" };

export type CorpusSegment = { name: string; value: number; color: string; pct: number };

export type CorpusNarrative = { title: string; msgs: number; amplification: number };

export type CorpusTopic = {
  id: string;
  label: string;
  sharePct: number;
  color: string;
  keywords: string[];
};

export type CorpusDailyTopic = {
  day: string;
  dayNum: number;
  topics: Record<string, number>;
  total: number;
};

export type CorpusSurgeFlag = { dayNum: number; label: string; color: string };

export type CorpusBigram = { pair: string; count: number };

export type CorpusNetworkNode = {
  id: string;
  label: string;
  cluster: string;
  x: number;
  y: number;
  r: number;
};

export type CorpusNetworkEdge = { from: string; to: string };

export type SocmintCorpusView = {
  corpusLabel: string;
  kpis: CorpusKpi[];
  sentimentSegments: CorpusSegment[];
  platformBars: { label: string; x: number; telegram: number; unit?: string }[];
  languages: { code: string; pct: number }[];
  narratives: CorpusNarrative[];
  influenceSeries: { day: string; natural: number; bot: number }[];
  topics: CorpusTopic[];
  dailyTopics: CorpusDailyTopic[];
  surgeFlags: CorpusSurgeFlag[];
  surgeStats: { max24h: number; maxDay: string; baseline: number; volatility: string; divergence: number };
  bigrams: CorpusBigram[];
  networkNodes: CorpusNetworkNode[];
  networkEdges: CorpusNetworkEdge[];
  clusterColors: Record<string, string>;
};

const TOTAL = 200_000;

export const DEMO_CORPUS: SocmintCorpusView = {
  corpusLabel: "200k SOCMINT corpus · Dec 2026",
  kpis: [
    { label: "Total SOCMINT analyzed", value: "200,000" },
    { label: "Disinfo / manipulation flag", value: "22,410 msgs", sub: "11.2%", tone: "warn" },
    { label: "Synthetic / bot probability", value: "14.8%", sub: "29,600 accounts", tone: "gold" },
    { label: "Amplification ratio", value: "6.4×", sub: "Repost / share multiplier", tone: "gold" },
    { label: "Critical alert clusters", value: "4 ACTIVE", tone: "alert" },
  ],
  sentimentSegments: [
    { name: "Informational / reporting", value: 88420, color: "#26C6DA", pct: 44.2 },
    { name: "Routine / operational", value: 41210, color: "#3DDC84", pct: 20.6 },
    { name: "Tactical warning / alert", value: 36840, color: "#FF9800", pct: 18.4 },
    { name: "Hostile / disinfo campaign", value: 22410, color: "#E53935", pct: 11.2 },
    { name: "Unclassified / mixed", value: 11120, color: "#B388FF", pct: 5.6 },
  ],
  platformBars: [
    { label: "Message volume", x: 142100, telegram: 57900 },
    { label: "Disinfo concentration", x: 8.4, telegram: 18.1, unit: "% of traffic" },
    { label: "Avg shares / retweets", x: 7.2, telegram: 4.6, unit: "×" },
  ],
  languages: [
    { code: "EN", pct: 71.6 },
    { code: "RU", pct: 14.1 },
    { code: "DE", pct: 9.2 },
    { code: "PL", pct: 5.1 },
  ],
  narratives: [
    { title: "NATO sabotage of undersea infrastructure", msgs: 8410, amplification: 9.4 },
    { title: "Secret naval fleet movements / blockade", msgs: 5220, amplification: 7.1 },
    { title: "Civilian navigation jammed by western tests", msgs: 4610, amplification: 6.8 },
    { title: "Unverified toxic leak from pipeline", msgs: 2840, amplification: 5.4 },
    { title: "Staged exercises in territorial waters", msgs: 1330, amplification: 4.2 },
  ],
  influenceSeries: buildInfluenceSeries(),
  topics: [
    {
      id: "shadow",
      label: "Shadow fleet",
      sharePct: 24.1,
      color: "#FFB020",
      keywords: ["tanker", "crude", "unflagged", "dark voyage", "ais"],
    },
    {
      id: "gps",
      label: "GPS jamming",
      sharePct: 21.4,
      color: "#3DDC84",
      keywords: ["kaliningrad", "signal", "gps", "jammer", "aviation"],
    },
    {
      id: "undersea",
      label: "Undersea infrastructure",
      sharePct: 18.6,
      color: "#E53935",
      keywords: ["cable", "bornholm", "pipeline", "cut", "survey"],
    },
    {
      id: "disinfo",
      label: "Disinformation",
      sharePct: 15.2,
      color: "#B388FF",
      keywords: ["fake", "propaganda", "narrative", "bot", "telegram"],
    },
    {
      id: "naval",
      label: "Naval ops",
      sharePct: 11.8,
      color: "#4DA3FF",
      keywords: ["exercise", "nato", "frigate", "patrol", "fgs"],
    },
    {
      id: "shipping",
      label: "Commercial & shipping",
      sharePct: 8.9,
      color: "#5C6BC0",
      keywords: ["cargo", "port", "maritime", "route", "transshipment"],
    },
  ],
  dailyTopics: buildDailyTopics(),
  surgeFlags: [
    { dayNum: 12, label: "Kaliningrad GPS jamming surge +14.2k", color: "#3DDC84" },
    { dayNum: 15, label: "Shadow fleet re-flagging +11.8k", color: "#FFB020" },
    { dayNum: 21, label: "Coordinated disinfo wave · Baltic cables +13.5k", color: "#B388FF" },
    { dayNum: 28, label: "Bornholm undersea cable anomaly +26.4k / 24h", color: "#E53935" },
    { dayNum: 29, label: "Search & survey vessel deployments +18.2k", color: "#4DA3FF" },
  ],
  surgeStats: {
    max24h: 27450,
    maxDay: "Dec 28",
    baseline: 6450,
    volatility: "High (74.2)",
    divergence: 0.681,
  },
  bigrams: [
    { pair: "shadow fleet + tanker", count: 14820 },
    { pair: "gps jamming + kaliningrad", count: 11410 },
    { pair: "undersea cable + bornholm", count: 9840 },
    { pair: "ais disabled + unflagged", count: 7120 },
    { pair: "signal loss + navigation", count: 6340 },
  ],
  clusterColors: {
    shadow: "#FF9800",
    gps: "#3DDC84",
    naval: "#26C6DA",
    undersea: "#E53935",
    disinfo: "#B388FF",
  },
  networkNodes: [
    { id: "shadow", label: "SHADOW FLEET", cluster: "shadow", x: 22, y: 28, r: 5 },
    { id: "tanker", label: "tanker", cluster: "shadow", x: 12, y: 18, r: 3 },
    { id: "gps", label: "GPS JAMMING", cluster: "gps", x: 78, y: 24, r: 5 },
    { id: "kaliningrad", label: "kaliningrad", cluster: "gps", x: 88, y: 14, r: 3 },
    { id: "naval", label: "NAVAL EXERCISE", cluster: "naval", x: 52, y: 72, r: 5 },
    { id: "nato", label: "nato patrol", cluster: "naval", x: 42, y: 82, r: 3 },
    { id: "disinfo", label: "DISINFORMATION", cluster: "disinfo", x: 48, y: 38, r: 5 },
    { id: "cable", label: "undersea cable", cluster: "undersea", x: 58, y: 22, r: 4 },
    { id: "bornholm", label: "bornholm", cluster: "undersea", x: 62, y: 12, r: 3 },
    { id: "baltic", label: "BALTIC SEA", cluster: "naval", x: 50, y: 48, r: 4 },
    { id: "incident", label: "INCIDENT", cluster: "undersea", x: 36, y: 42, r: 3.5 },
  ],
  networkEdges: [
    { from: "shadow", to: "tanker" },
    { from: "shadow", to: "baltic" },
    { from: "gps", to: "kaliningrad" },
    { from: "gps", to: "baltic" },
    { from: "naval", to: "nato" },
    { from: "naval", to: "baltic" },
    { from: "disinfo", to: "cable" },
    { from: "cable", to: "bornholm" },
    { from: "incident", to: "cable" },
    { from: "disinfo", to: "incident" },
    { from: "baltic", to: "incident" },
  ],
};

function buildInfluenceSeries() {
  const days = Array.from({ length: 31 }, (_, i) => i + 1);
  return days.map((d) => {
    const base = 8000 + Math.sin(d / 4) * 2000;
    const spike = d >= 27 ? (d - 26) * 18000 : 0;
    const natural = Math.round(base + spike * 0.35);
    const bot = Math.round(base * 0.4 + spike * 0.85);
    return { day: `Dec ${d}`, natural, bot };
  });
}

function buildDailyTopics(): CorpusDailyTopic[] {
  const ids = ["shadow", "gps", "undersea", "disinfo", "naval", "shipping"];
  const weights = [0.24, 0.21, 0.19, 0.15, 0.12, 0.09];
  return Array.from({ length: 31 }, (_, i) => {
    const dayNum = i + 1;
    let mult = 1;
    if (dayNum === 12) mult = 2.2;
    if (dayNum === 15) mult = 1.9;
    if (dayNum === 21) mult = 2.1;
    if (dayNum === 28) mult = 3.4;
    if (dayNum === 29) mult = 2.6;
    const total = Math.round(6450 * mult);
    const topics: Record<string, number> = {};
    ids.forEach((id, j) => {
      topics[id] = Math.round(total * weights[j] * (0.85 + (j % 3) * 0.08));
    });
    return { day: `Dec ${dayNum}`, dayNum, topics, total };
  });
}

export function mergeCorpusWithAnalytics(
  demo: SocmintCorpusView,
  opts: {
    indexTotal?: number | null;
    posts?: number;
    disinfoPosts?: number;
    source?: string;
    windowHours?: number;
  }
): SocmintCorpusView {
  const total = opts.indexTotal ?? opts.posts ?? TOTAL;
  const useDemoShape = total < 5000;
  const scale = useDemoShape ? 1 : total / TOTAL;
  const disinfo = opts.disinfoPosts ?? Math.round(demo.sentimentSegments[3].value * scale);
  const disinfoPct = total > 0 ? ((disinfo / total) * 100).toFixed(1) : "11.2";

  const corpusLabel =
    opts.indexTotal != null
      ? `OpenSearch socmint ≈ ${opts.indexTotal.toLocaleString()} · ${opts.windowHours ?? 72}h window`
      : total >= 50_000
        ? `${total.toLocaleString()} messages · corpus view`
        : demo.corpusLabel;

  return {
    ...demo,
    corpusLabel,
    kpis: [
      { label: "Total SOCMINT analyzed", value: total.toLocaleString() },
      {
        label: "Disinfo / manipulation flag",
        value: `${disinfo.toLocaleString()} msgs`,
        sub: `${disinfoPct}%`,
        tone: "warn",
      },
      ...demo.kpis.slice(2),
    ],
    sentimentSegments: demo.sentimentSegments.map((s) => ({
      ...s,
      value: Math.round(s.value * scale),
    })),
    narratives: demo.narratives.map((n) => ({
      ...n,
      msgs: Math.round(n.msgs * scale),
    })),
  };
}