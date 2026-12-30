/**
 * SOCMINT analytics panels for #socmint (Trino defense.social_media_messages).
 */
import * as sampleEmbedded from "./sample-data.js";
import { getResolvedSampleData } from "./sample-snapshot-loader.js";
import { shouldUseSampleData } from "./data-mode.js";
import { queryWarehouse } from "./impala.js";
import { opensearchKnoxConfigured, countSocmintOpenSearch } from "./ops-text-opensearch.js";

const PANEL_KEYS = [
  "kpi",
  "latestHits",
  "topPosts",
  "topReposts",
  "disinformation",
  "trustMix",
  "platformMix",
  "intelMix",
  "hourlyVolume",
  "narrativeClusters",
];

const TS = `coalesce(
    try(from_iso8601_timestamp(ts)),
    try(from_iso8601_timestamp(replace(ts, 'Z', '+00:00'))),
    try_cast(replace(ts, 'Z', '') AS timestamp)
  )`;

function analyticsHours() {
  const h = Number(process.env.SOCMINT_ANALYTICS_HOURS || "72");
  return Number.isFinite(h) && h > 0 ? Math.min(h, 168 * 4) : 72;
}

function balticWindow(hours) {
  return `
    FROM defense.social_media_messages
    WHERE latitude BETWEEN 53.0 AND 66.0
      AND longitude BETWEEN 9.0 AND 31.0
      AND ${TS} >= current_timestamp - interval '${hours}' hour`;
}

function engagementExpr() {
  return `(coalesce(metrics_retweets, 0) * 3 + coalesce(metrics_likes, 0) + coalesce(metrics_replies, 0))`;
}

export function buildSocmintAnalyticsQueries() {
  const hours = analyticsHours();
  const base = balticWindow(hours);
  const eng = engagementExpr();
  return {
    kpi: `
      SELECT
        count(*) AS posts,
        sum(CASE WHEN disinformation_flag OR trust_tag = 'DISINFORMATION_CONFIRMED' THEN 1 ELSE 0 END) AS disinfo_posts,
        sum(CASE WHEN trust_tag = 'SENSOR_CORROBORATED' THEN 1 ELSE 0 END) AS corroborated,
        sum(coalesce(metrics_retweets, 0)) AS total_retweets,
        avg(${eng}) AS avg_engagement
      ${base}`,
    latestHits: `
      SELECT user_username, platform, trust_tag, intel_category, ts, tweet,
        ${eng} AS engagement
      ${base}
      ORDER BY ${TS} DESC
      LIMIT 15`,
    topPosts: `
      SELECT user_username, platform, trust_tag, tweet,
        coalesce(metrics_retweets, 0) AS retweets,
        coalesce(metrics_likes, 0) AS likes,
        ${eng} AS engagement
      ${base}
      ORDER BY ${eng} DESC
      LIMIT 10`,
    topReposts: `
      SELECT user_username, platform, trust_tag, tweet,
        coalesce(metrics_retweets, 0) AS retweets,
        coalesce(metrics_likes, 0) AS likes
      ${base}
      ORDER BY coalesce(metrics_retweets, 0) DESC, coalesce(metrics_likes, 0) DESC
      LIMIT 10`,
    disinformation: `
      SELECT DISTINCT user_username, platform, ts, tweet, verification_notes, intel_category
      ${base}
        AND (disinformation_flag = true OR trust_tag = 'DISINFORMATION_CONFIRMED')
      ORDER BY ts DESC
      LIMIT 12`,
    trustMix: `
      SELECT coalesce(trust_tag, 'UNVERIFIED_SOCMINT') AS name, count(*) AS value
      ${base}
      GROUP BY 1 ORDER BY value DESC`,
    platformMix: `
      SELECT coalesce(platform, 'x') AS name, count(*) AS value
      ${base}
      GROUP BY 1 ORDER BY value DESC`,
    intelMix: `
      SELECT coalesce(intel_category, 'other') AS name, count(*) AS value
      ${base}
      GROUP BY 1 ORDER BY value DESC LIMIT 12`,
    hourlyVolume: `
      SELECT
        date_add('minute', -(minute(${TS}) % 15), date_trunc('minute', ${TS})) AS time_bucket,
        count(*) AS value
      ${base}
      GROUP BY 1 ORDER BY 1`,
    narrativeClusters: `
      SELECT coalesce(scenario_id, 'unknown') AS name, count(*) AS value
      ${base}
      GROUP BY 1 ORDER BY value DESC
      LIMIT 12`,
  };
}

function getSample() {
  return getResolvedSampleData(sampleEmbedded);
}

function enrichSampleRows(rows) {
  const metrics = [
    { retweets: 420, likes: 1800, replies: 44 },
    { retweets: 89, likes: 210, replies: 12 },
    { retweets: 1200, likes: 3400, replies: 88 },
    { retweets: 560, likes: 900, replies: 31 },
    { retweets: 2100, likes: 120, replies: 5 },
    { retweets: 12, likes: 45, replies: 2 },
  ];
  return rows.map((r, i) => {
    const m = metrics[i % metrics.length];
    const eng = m.retweets * 3 + m.likes + m.replies;
    return {
      ...r,
      metrics_retweets: m.retweets,
      metrics_likes: m.likes,
      metrics_replies: m.replies,
      engagement: eng,
    };
  });
}

function aggregateName(rows, field) {
  const map = new Map();
  for (const r of rows) {
    const name = String(r[field] ?? "other");
    map.set(name, (map.get(name) ?? 0) + 1);
  }
  return [...map.entries()]
    .map(([name, value]) => ({ name, value }))
    .sort((a, b) => b.value - a.value);
}

function sampleSocmintAnalytics() {
  const rows = enrichSampleRows(getSample().socmintMessages ?? []);
  const disinfo = rows.filter(
    (r) => r.disinformation_flag || r.trust_tag === "DISINFORMATION_CONFIRMED"
  );
  const sortedEng = [...rows].sort((a, b) => (b.engagement ?? 0) - (a.engagement ?? 0));
  const sortedRt = [...rows].sort(
    (a, b) => (b.metrics_retweets ?? 0) - (a.metrics_retweets ?? 0)
  );
  const latest = [...rows].sort((a, b) => String(b.ts).localeCompare(String(a.ts)));
  const bucketMap = new Map();
  for (const r of rows) {
    const ms = Date.parse(String(r.ts ?? "").replace(" ", "T"));
    if (!Number.isFinite(ms)) continue;
    const d = new Date(ms);
    const m = d.getUTCMinutes();
    d.setUTCMinutes(m - (m % 15), 0, 0);
    const key = d.toISOString();
    bucketMap.set(key, (bucketMap.get(key) ?? 0) + 1);
  }
  const hourlyVolume = [...bucketMap.entries()]
    .sort(([a], [b]) => a.localeCompare(b))
    .map(([time_bucket, value]) => ({ time_bucket, hour_bucket: time_bucket, value }));
  return {
    panels: {
      kpi: {
        columns: ["posts", "disinfo_posts", "corroborated", "total_retweets", "avg_engagement"],
        rows: [
          {
            posts: rows.length,
            disinfo_posts: disinfo.length,
            corroborated: rows.filter((r) => r.trust_tag === "SENSOR_CORROBORATED").length,
            total_retweets: rows.reduce((s, r) => s + (r.metrics_retweets ?? 0), 0),
            avg_engagement:
              rows.reduce((s, r) => s + (r.engagement ?? 0), 0) / Math.max(rows.length, 1),
          },
        ],
      },
      latestHits: {
        columns: ["user_username", "platform", "trust_tag", "intel_category", "ts", "tweet", "engagement"],
        rows: latest.slice(0, 15),
      },
      topPosts: {
        columns: ["user_username", "platform", "trust_tag", "tweet", "retweets", "likes", "engagement"],
        rows: sortedEng.slice(0, 10).map((r) => ({
          user_username: r.user_username,
          platform: r.platform,
          trust_tag: r.trust_tag,
          tweet: r.tweet,
          retweets: r.metrics_retweets,
          likes: r.metrics_likes,
          engagement: r.engagement,
        })),
      },
      topReposts: {
        columns: ["user_username", "platform", "trust_tag", "tweet", "retweets", "likes"],
        rows: sortedRt.slice(0, 10).map((r) => ({
          user_username: r.user_username,
          platform: r.platform,
          trust_tag: r.trust_tag,
          tweet: r.tweet,
          retweets: r.metrics_retweets,
          likes: r.metrics_likes,
        })),
      },
      disinformation: {
        columns: ["user_username", "platform", "ts", "tweet", "verification_notes", "intel_category"],
        rows: disinfo,
      },
      trustMix: { columns: ["name", "value"], rows: aggregateName(rows, "trust_tag") },
      platformMix: { columns: ["name", "value"], rows: aggregateName(rows, "platform") },
      intelMix: { columns: ["name", "value"], rows: aggregateName(rows, "intel_category") },
      hourlyVolume: { columns: ["time_bucket", "hour_bucket", "value"], rows: hourlyVolume },
      narrativeClusters: {
        columns: ["name", "value"],
        rows: aggregateName(rows, "scenario_id"),
      },
    },
  };
}

export async function getSocmintAnalytics() {
  const hours = analyticsHours();
  let openSearchIndexTotal = null;
  if (opensearchKnoxConfigured()) {
    try {
      const c = await countSocmintOpenSearch();
      if (c.ok) openSearchIndexTotal = c.count;
    } catch {
      openSearchIndexTotal = null;
    }
  }

  if (shouldUseSampleData()) {
    return {
      ok: true,
      source: "sample",
      windowHours: hours,
      openSearchIndexTotal,
      ...sampleSocmintAnalytics(),
    };
  }

  const queries = buildSocmintAnalyticsQueries();
  const results = await Promise.all(PANEL_KEYS.map((key) => queryWarehouse(queries[key])));
  const panels = {};
  for (let i = 0; i < PANEL_KEYS.length; i++) {
    const key = PANEL_KEYS[i];
    const res = results[i];
    panels[key] = { columns: res.columns ?? [], rows: res.rows ?? [], ok: res.ok };
  }
  const allOk = results.every((r) => r.ok);
  const source = results.find((r) => r.ok && r.source)?.source ?? "trino";
  if (!allOk) {
    return {
      ok: true,
      source: "sample",
      windowHours: hours,
      openSearchIndexTotal,
      ...sampleSocmintAnalytics(),
      fallbackReason: results.find((r) => !r.ok)?.error,
    };
  }
  return { ok: true, source, windowHours: hours, openSearchIndexTotal, panels };
}