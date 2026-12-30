import type { SocmintAnalyticsPayload } from "../components/SocmintAnalyticsPanel";
import type { SocmintMessage } from "./socmint";

function countByField(messages: SocmintMessage[], field: keyof SocmintMessage) {
  const map = new Map<string, number>();
  for (const m of messages) {
    const name = String(m[field] ?? "other");
    map.set(name, (map.get(name) ?? 0) + 1);
  }
  return [...map.entries()]
    .map(([name, value]) => ({ name, value }))
    .sort((a, b) => b.value - a.value);
}

function hourlyVolume(messages: SocmintMessage[]) {
  const map = new Map<string, number>();
  for (const m of messages) {
    const h = String(m.ts ?? "").slice(0, 13) + ":00:00";
    if (h.length < 10) continue;
    map.set(h, (map.get(h) ?? 0) + 1);
  }
  return [...map.entries()]
    .sort(([a], [b]) => a.localeCompare(b))
    .map(([hour_bucket, value]) => ({ hour_bucket, value }));
}

/** Derive Trino-style analytics panels from Knox/OpenSearch hit list (updates with Volltext). */
export function socmintAnalyticsFromMessages(
  messages: SocmintMessage[],
  opts: {
    openSearchIndexTotal?: number | null;
    searchQuery?: string;
    searchMode?: "fulltext" | "semantic";
    indexTotal?: number | null;
  }
): SocmintAnalyticsPayload {
  const disinfoRows = messages
    .filter(
      (m) => m.disinformation_flag || m.trust_tag === "DISINFORMATION_CONFIRMED"
    )
    .sort((a, b) => String(b.ts).localeCompare(String(a.ts)))
    .slice(0, 12)
    .map((m) => ({
      user_username: m.user_username,
      platform: m.platform,
      ts: m.ts,
      tweet: m.tweet,
      verification_notes: m.verification_notes,
      intel_category: m.intel_category,
    }));

  return {
    ok: true,
    source: "opensearch-knox",
    openSearchIndexTotal: opts.openSearchIndexTotal ?? opts.indexTotal ?? null,
    panels: {
      kpi: {
        rows: [
          {
            posts: messages.length,
            disinfo_posts: messages.filter(
              (m) => m.disinformation_flag || m.trust_tag === "DISINFORMATION_CONFIRMED"
            ).length,
            corroborated: messages.filter((m) => m.trust_tag === "SENSOR_CORROBORATED")
              .length,
            total_retweets: 0,
            avg_engagement: 0,
          },
        ],
      },
      trustMix: { rows: countByField(messages, "trust_tag") },
      intelMix: { rows: countByField(messages, "intel_category").slice(0, 12) },
      narrativeClusters: {
        rows: countByField(messages, "scenario_id").slice(0, 12),
      },
      hourlyVolume: { rows: hourlyVolume(messages) },
      disinformation: { rows: disinfoRows },
    },
  };
}