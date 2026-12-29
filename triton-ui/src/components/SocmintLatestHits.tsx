import { useMemo } from "react";
import type { SocmintMessage } from "../lib/socmint";
import { DataTable } from "./DataTable";

function shortTweet(text: string, max = 100) {
  return text.length > max ? `${text.slice(0, max)}…` : text;
}

function tsSortDesc(a: SocmintMessage, b: SocmintMessage) {
  return String(b.ts).localeCompare(String(a.ts));
}

type Props = {
  messages: SocmintMessage[];
  selectedUsername?: string | null;
  selectedTs?: string | null;
  onSelect: (m: SocmintMessage) => void;
  busy?: boolean;
  useOpenSearch?: boolean;
  searchQuery?: string;
  searchMode?: "fulltext" | "semantic";
};

export function SocmintLatestHits({
  messages,
  selectedUsername,
  selectedTs,
  onSelect,
  busy,
  useOpenSearch,
  searchQuery,
  searchMode = "fulltext",
}: Props) {
  const rows = useMemo(
    () =>
      [...messages].sort(tsSortDesc).map((m) => ({
        ts: m.ts,
        user_username: m.user_username,
        platform: m.platform ?? "x",
        trust_tag: m.trust_tag ?? "—",
        intel_category: m.intel_category ?? "—",
        tweet: shortTweet(m.tweet, 100),
      })),
    [messages]
  );

  const subtitle =
    useOpenSearch && searchQuery?.trim()
      ? searchMode === "semantic"
        ? `Semantische Treffer zu „${searchQuery.trim()}" (${rows.length}${busy ? " · lädt…" : ""})`
        : `Treffer zu Volltext „${searchQuery.trim()}" (${rows.length}${busy ? " · lädt…" : ""})`
      : useOpenSearch
        ? `OpenSearch · ${rows.length} Posts${busy ? " · lädt…" : ""}`
        : `Feed · ${rows.length} Posts`;

  return (
    <section className="panel socmint-latest-hits">
      <h2 className="panel-title">Latest hits</h2>
      <p className="panel-subtitle">{subtitle} — Neueste Baltic-Posts (folgt Filtern oben)</p>
      <DataTable
        columns={["ts", "user_username", "platform", "trust_tag", "intel_category", "tweet"]}
        rows={rows}
        onRowClick={(row) => {
          const hit = messages.find(
            (m) => m.user_username === row.user_username && m.ts === row.ts
          );
          if (hit) onSelect(hit);
        }}
      />
      {selectedUsername && selectedTs ? (
        <p className="mono text-muted" style={{ marginTop: 8, fontSize: 11 }}>
          Ausgewählt: @{selectedUsername} · {String(selectedTs).slice(0, 19)}
        </p>
      ) : null}
    </section>
  );
}