import { useEffect, useMemo, useRef, useState } from "react";
import { fetchJson } from "../api";
import {
  SocmintAnalyticsPanel,
  type SocmintAnalyticsPayload,
} from "../components/SocmintAnalyticsPanel";
import { SocmintDisinfoSpotlight } from "../components/SocmintDisinfoSpotlight";
import { SocmintLatestHits } from "../components/SocmintLatestHits";
import { SocmintGaugeRow } from "../components/SocmintGaugeRow";
import { SocmintMap } from "../components/SocmintMap";
import {
  collapseGpsJammerByGeohash,
  countGpsJammerDrawableTiles,
  filterGpsJammerEvents,
  normalizeGpsJammerRow,
  type GpsJammingFilter,
  type GpsJammerEvent,
} from "../lib/gps-jammer";
import {
  normalizeSocmintDensityRow,
  normalizeSocmintRow,
  normalizeThreatTileRow,
  type SocmintMessage,
  type SocmintDensityTile,
  type ThreatHotTile,
} from "../lib/socmint";
import { socmintAnalyticsFromMessages } from "../lib/socmintAnalyticsFromMessages";
import { socmintSearchExamplesForMode } from "../lib/socmint-search-examples";

type FeedPayload = {
  ok?: boolean;
  source?: string;
  messages?: Record<string, unknown>[];
  threatTiles?: Record<string, unknown>[];
  densityTiles?: Record<string, unknown>[];
  gpsJammerEvents?: Record<string, unknown>[];
  gpsJammerSource?: string;
};

type OsSemanticConfig = {
  semanticAvailable?: boolean;
  dimension?: number;
  provider?: string;
  modelHint?: string;
};

type OsConfigPayload = {
  configured?: boolean;
  index?: string;
  gatewayHost?: string;
  semantic?: OsSemanticConfig;
};

type OsSearchMode = "fulltext" | "semantic";

type OsSearchPayload = {
  ok?: boolean;
  source?: string;
  total?: number;
  messages?: Record<string, unknown>[];
  error?: string;
};

type OsCountPayload = {
  ok?: boolean;
  count?: number;
};

const TRUST_FILTERS = [
  { id: "all", label: "Alle Trust-Tags" },
  { id: "SENSOR_CORROBORATED", label: "Sensor bestätigt" },
  { id: "UNVERIFIED_SOCMINT", label: "Unverifiziert" },
  { id: "DISINFORMATION_CONFIRMED", label: "Desinformation" },
  { id: "LOW_CONFIDENCE", label: "Niedrig" },
] as const;

export function SocmintPage() {
  const [source, setSource] = useState("…");
  const [messages, setMessages] = useState<SocmintMessage[]>([]);
  const [threatTiles, setThreatTiles] = useState<ThreatHotTile[]>([]);
  const [densityTiles, setDensityTiles] = useState<SocmintDensityTile[]>([]);
  const [gpsJammerEvents, setGpsJammerEvents] = useState<GpsJammerEvent[]>([]);
  const [gpsJammerSource, setGpsJammerSource] = useState("…");
  const [trustFilter, setTrustFilter] = useState<string>("all");
  const [platformFilter, setPlatformFilter] = useState<string>("");
  const [iwOnly, setIwOnly] = useState(false);
  const [selected, setSelected] = useState<SocmintMessage | null>(null);
  const [layers, setLayers] = useState({
    posts: true,
    threatTiles: true,
    densityTiles: false,
    gpsJammer: true,
  });
  const [gpsJammingFilter, setGpsJammingFilter] = useState<GpsJammingFilter>("jamming");
  const [gpsMaxSignalIntegrity, setGpsMaxSignalIntegrity] = useState(1);
  const [osConfigured, setOsConfigured] = useState(false);
  const [osIndex, setOsIndex] = useState("triton_ops_text");
  const [osGateway, setOsGateway] = useState("");
  const [osTotal, setOsTotal] = useState<number | null>(null);
  const [osQuery, setOsQuery] = useState("");
  /** Debounced / Enter-applied query sent to Knox (avoids a stale slow response overwriting a newer search). */
  const [osSearchQ, setOsSearchQ] = useState("");
  const [osBusy, setOsBusy] = useState(false);
  const [osError, setOsError] = useState("");
  const [osMessages, setOsMessages] = useState<SocmintMessage[]>([]);
  const [osSearchMode, setOsSearchMode] = useState<OsSearchMode>("fulltext");
  const [osSemanticReady, setOsSemanticReady] = useState(false);
  const [useOpenSearch, setUseOpenSearch] = useState(false);
  const osSearchGen = useRef(0);
  const osDebounceTimer = useRef<ReturnType<typeof setTimeout> | null>(null);
  const [analytics, setAnalytics] = useState<SocmintAnalyticsPayload | null>(null);

  useEffect(() => {
    void fetchJson<SocmintAnalyticsPayload>("/api/analyses/socmint-analytics").then(setAnalytics);
  }, []);

  useEffect(() => {
    void (async () => {
      const res = await fetchJson<FeedPayload>("/api/socmint/feed");
      setSource(res.source ?? "unknown");
      setMessages(
        (res.messages ?? [])
          .map((r) => normalizeSocmintRow(r))
          .filter((r): r is SocmintMessage => r != null)
      );
      setThreatTiles(
        (res.threatTiles ?? [])
          .map((r) => normalizeThreatTileRow(r))
          .filter((r): r is ThreatHotTile => r != null)
      );
      setDensityTiles(
        (res.densityTiles ?? [])
          .map((r) => normalizeSocmintDensityRow(r))
          .filter((r): r is SocmintDensityTile => r != null)
      );
      setGpsJammerSource(res.gpsJammerSource ?? "unknown");
      setGpsJammerEvents(
        (res.gpsJammerEvents ?? [])
          .map((r) => normalizeGpsJammerRow(r))
          .filter((r): r is GpsJammerEvent => r != null)
      );
    })();
  }, []);

  useEffect(() => {
    void (async () => {
      const cfg = await fetchJson<OsConfigPayload>("/api/socmint/opensearch/config");
      const on = Boolean(cfg.configured);
      setOsConfigured(on);
      setOsIndex(cfg.index ?? "triton_ops_text");
      setOsGateway(cfg.gatewayHost ?? "");
      setOsSemanticReady(Boolean(cfg.semantic?.semanticAvailable));
      setUseOpenSearch(on);
      if (!on) return;
      const cnt = await fetchJson<OsCountPayload>("/api/socmint/opensearch/count");
      if (cnt.ok) setOsTotal(cnt.count ?? null);
    })();
  }, []);

  useEffect(() => {
    if (!useOpenSearch) return;
    const trimmed = osQuery.trim();
    if (osDebounceTimer.current) window.clearTimeout(osDebounceTimer.current);
    osDebounceTimer.current = window.setTimeout(() => setOsSearchQ(trimmed), 400);
    return () => {
      if (osDebounceTimer.current) window.clearTimeout(osDebounceTimer.current);
    };
  }, [osQuery, useOpenSearch]);

  useEffect(() => {
    if (!osConfigured || !useOpenSearch) return;
    const gen = ++osSearchGen.current;
    void (async () => {
      setOsBusy(true);
      setOsError("");
      try {
        const params = new URLSearchParams();
        if (osSearchQ) params.set("q", osSearchQ);
        params.set("size", "100");
        if (trustFilter !== "all") params.set("trust", trustFilter);
        if (platformFilter) params.set("platform", platformFilter);
        const searchPath =
          osSearchMode === "semantic" && osSemanticReady
            ? "/api/socmint/opensearch/semantic/search"
            : "/api/socmint/opensearch/search";
        const res = await fetchJson<OsSearchPayload>(
          `${searchPath}?${params.toString()}`
        );
        if (gen !== osSearchGen.current) return;
        if (!res.ok) {
          setOsError(res.error ?? "OpenSearch search failed");
          setOsMessages([]);
          return;
        }
        setOsMessages(
          (res.messages ?? [])
            .map((r) => normalizeSocmintRow(r))
            .filter((r): r is SocmintMessage => r != null)
        );
        if (typeof res.total === "number") setOsTotal(res.total);
      } catch (e) {
        if (gen !== osSearchGen.current) return;
        setOsError(String(e));
        setOsMessages([]);
      } finally {
        if (gen === osSearchGen.current) setOsBusy(false);
      }
    })();
  }, [
    osConfigured,
    useOpenSearch,
    osSearchQ,
    trustFilter,
    platformFilter,
    osSearchMode,
    osSemanticReady,
  ]);

  const applyOsSearchNow = () => {
    if (osDebounceTimer.current) window.clearTimeout(osDebounceTimer.current);
    setOsSearchQ(osQuery.trim());
  };

  const applyOsSearchChip = (query: string) => {
    const trimmed = query.trim();
    setOsQuery(trimmed);
    if (osDebounceTimer.current) window.clearTimeout(osDebounceTimer.current);
    setOsSearchQ(trimmed);
  };

  const osSearchExamples = useMemo(
    () => socmintSearchExamplesForMode(osSearchMode, osSemanticReady),
    [osSearchMode, osSemanticReady]
  );

  const platforms = useMemo(() => {
    const base = useOpenSearch ? osMessages : messages;
    return [...new Set(base.map((m) => m.platform ?? "x").filter(Boolean))].sort();
  }, [messages, osMessages, useOpenSearch]);

  const filteredGpsJammer = useMemo(() => {
    const narrowed = filterGpsJammerEvents(gpsJammerEvents, {
      jamming: gpsJammingFilter,
      maxSignalIntegrity: gpsMaxSignalIntegrity,
    });
    return collapseGpsJammerByGeohash(narrowed);
  }, [gpsJammerEvents, gpsJammingFilter, gpsMaxSignalIntegrity]);

  const gpsJammerTileCount = useMemo(
    () => countGpsJammerDrawableTiles(filteredGpsJammer),
    [filteredGpsJammer]
  );

  const filtered = useMemo(() => {
    const base = useOpenSearch ? osMessages : messages;
    return base.filter((m) => {
      if (iwOnly && !m.disinformation_flag) return false;
      if (!useOpenSearch && trustFilter !== "all" && m.trust_tag !== trustFilter) return false;
      if (!useOpenSearch && platformFilter && (m.platform ?? "x") !== platformFilter) return false;
      return true;
    });
  }, [messages, osMessages, useOpenSearch, trustFilter, platformFilter, iwOnly]);

  const postSource = useOpenSearch ? "opensearch-knox" : source;

  const kpis = useMemo(() => {
    const n = filtered.length;
    const corroborated = filtered.filter((m) => m.trust_tag === "SENSOR_CORROBORATED").length;
    const disinfo = filtered.filter(
      (m) => m.disinformation_flag || m.trust_tag === "DISINFORMATION_CONFIRMED"
    ).length;
    const hotTiles = threatTiles.length;
    const gpsJam = filteredGpsJammer.length;
    return { n, corroborated, disinfo, hotTiles, gpsJam };
  }, [filtered, threatTiles, filteredGpsJammer]);

  const displayAnalytics = useMemo(() => {
    if (useOpenSearch) {
      return socmintAnalyticsFromMessages(filtered, {
        openSearchIndexTotal: osTotal,
        indexTotal: osTotal,
        searchQuery: osSearchQ,
        searchMode: osSearchMode,
      });
    }
    return analytics;
  }, [useOpenSearch, filtered, osTotal, osSearchQ, osSearchMode, analytics]);

  return (
    <div className="socmint-page">
      <section className="socmint-live-section panel">
        <header className="panel-header socmint-live-header">
          <div>
            <h2 className="panel-title">Live-Lage · Karte</h2>
            <p className="panel-subtitle mono">
              Feed, OpenSearch und Layer — Latest hits und Karte
            </p>
          </div>
          <div className="socmint-toolbar">
            {osConfigured ? (
              <label className="mono checkbox-inline">
                <input
                  type="checkbox"
                  checked={useOpenSearch}
                  onChange={(e) => setUseOpenSearch(e.target.checked)}
                />
                OpenSearch (Knox)
              </label>
            ) : null}
            {useOpenSearch ? (
              <div className="socmint-os-search-block">
                <form
                  className="mono socmint-os-search"
                  onSubmit={(e) => {
                    e.preventDefault();
                    applyOsSearchNow();
                  }}
                >
                  {osSemanticReady ? (
                    <label className="mono" style={{ marginRight: 8 }}>
                      Modus
                      <select
                        value={osSearchMode}
                        onChange={(e) => setOsSearchMode(e.target.value as OsSearchMode)}
                        aria-label="OpenSearch Suchmodus"
                        style={{ marginLeft: 4 }}
                      >
                        <option value="fulltext">Volltext</option>
                        <option value="semantic">Semantisch (768 lokal)</option>
                      </select>
                    </label>
                  ) : null}
                  <label htmlFor="socmint-os-q">
                    {osSearchMode === "semantic" && osSemanticReady ? "Semantik" : "Volltext"}
                  </label>
                  <input
                    id="socmint-os-q"
                    type="search"
                    value={osQuery}
                    onChange={(e) => setOsQuery(e.target.value)}
                    placeholder={
                      osSearchMode === "semantic" && osSemanticReady
                        ? "Russische Desinformation Hafen…"
                        : "Bornholm, Desinformation…"
                    }
                    aria-label={
                      osSearchMode === "semantic" && osSemanticReady
                        ? "SOCMINT semantische Suche"
                        : "SOCMINT Volltextsuche"
                    }
                    style={{ marginLeft: 6, minWidth: 160 }}
                  />
                  <button type="submit" className="linkish-btn" disabled={osBusy}>
                    Suchen
                  </button>
                </form>
                <div
                  className="socmint-search-examples"
                  role="group"
                  aria-label="Beispiel-Suchen"
                >
                  <span className="socmint-search-examples-label mono">Beispiele</span>
                  {osSearchExamples.map((ex) => (
                    <button
                      key={ex.id}
                      type="button"
                      className={`socmint-search-chip${
                        osSearchQ === ex.query.trim() ? " socmint-search-chip--active" : ""
                      }`}
                      disabled={osBusy}
                      title={ex.query}
                      onClick={() => applyOsSearchChip(ex.query)}
                    >
                      {ex.label}
                    </button>
                  ))}
                </div>
              </div>
            ) : null}
            <label className="mono">
              Trust
              <select
                value={trustFilter}
                onChange={(e) => setTrustFilter(e.target.value)}
                aria-label="Trust filter"
              >
                {TRUST_FILTERS.map((f) => (
                  <option key={f.id} value={f.id}>
                    {f.label}
                  </option>
                ))}
              </select>
            </label>
            <label className="mono">
              Plattform
              <select
                value={platformFilter}
                onChange={(e) => setPlatformFilter(e.target.value)}
                aria-label="Platform filter"
              >
                <option value="">Alle</option>
                {platforms.map((p) => (
                  <option key={p} value={p}>
                    {p}
                  </option>
                ))}
              </select>
            </label>
            <label className="mono checkbox-inline">
              <input
                type="checkbox"
                checked={iwOnly}
                onChange={(e) => setIwOnly(e.target.checked)}
              />
              nur IW
            </label>
          </div>
        </header>

        <SocmintGaugeRow
          postCount={kpis.n}
          corroborated={kpis.corroborated}
          disinfo={kpis.disinfo}
          indexTotal={useOpenSearch ? osTotal : null}
          totalRetweets={
            useOpenSearch
              ? null
              : Number(displayAnalytics?.panels?.kpi?.rows?.[0]?.total_retweets ?? 0)
          }
          avgEngagement={
            useOpenSearch
              ? null
              : Number(displayAnalytics?.panels?.kpi?.rows?.[0]?.avg_engagement ?? 0)
          }
        />

      <SocmintLatestHits
        messages={filtered}
        selectedUsername={selected?.user_username}
        selectedTs={selected?.ts}
        onSelect={setSelected}
        busy={osBusy}
        useOpenSearch={useOpenSearch}
        searchQuery={osSearchQ}
        searchMode={osSearchMode}
      />

      {selected ? (
        <motionDetail selected={selected} />
      ) : null}

      <div className="socmint-layer-toggles mono">
        {(
          [
            ["posts", "Posts"],
            ["threatTiles", "Threat-Kacheln (sketch)"],
            ["densityTiles", "SOCMINT-Dichte"],
            ["gpsJammer", `GPS jammer (${filteredGpsJammer.length})`],
          ] as const
        ).map(([key, label]) => (
          <label key={key} className="checkbox-inline">
            <input
              type="checkbox"
              checked={layers[key]}
              onChange={(e) => setLayers((prev) => ({ ...prev, [key]: e.target.checked }))}
            />
            {label}
          </label>
        ))}
      </div>

      {layers.gpsJammer ? (
        <div className="socmint-gps-filters mono">
          <label>
            jamming_indicator
            <select
              value={gpsJammingFilter}
              onChange={(e) => setGpsJammingFilter(e.target.value as GpsJammingFilter)}
              aria-label="GPS jamming indicator filter"
            >
              <option value="all">Alle</option>
              <option value="jamming">Jamming (true)</option>
              <option value="monitor">Monitor (false)</option>
            </select>
          </label>
          <label className="socmint-range">
            signal_integrity ≤{" "}
            <input
              type="range"
              min={0}
              max={100}
              value={Math.round(gpsMaxSignalIntegrity * 100)}
              onChange={(e) => setGpsMaxSignalIntegrity(Number(e.target.value) / 100)}
              aria-label="Maximum signal integrity"
            />
            <span>{gpsMaxSignalIntegrity.toFixed(2)}</span>
          </label>
          <span className="text-muted">
            Kacheln auf Karte: {gpsJammerTileCount} · Zeilen: {filteredGpsJammer.length} (Geohash-Rechtecke,
            bei Zoom 6 vergrößert für Sichtbarkeit)
          </span>
        </div>
      ) : null}

      <div className="socmint-layout socmint-layout-map-only">
        <div className="socmint-map-panel">
          <SocmintMap
            messages={filtered}
            threatTiles={threatTiles}
            densityTiles={densityTiles}
            selectedUsername={selected?.user_username}
            selectedTs={selected?.ts}
            showPosts={layers.posts}
            showThreatTiles={layers.threatTiles}
            showDensityTiles={layers.densityTiles}
            showGpsJammer={layers.gpsJammer}
            gpsJammerEvents={layers.gpsJammer ? filteredGpsJammer : []}
            onSelectMessage={setSelected}
          />
        </div>
      </div>
      </section>

      <header className="panel-header socmint-summary-header">
        <div>
          <h1 className="panel-title">SOCMINT · Ostsee</h1>
          <p className="panel-subtitle mono">
            Quelle {postSource}
            {osConfigured
              ? ` · CSS ${osIndex}@${osGateway}${osTotal != null ? ` (${osTotal} socmint)` : ""}`
              : ""}
            · Posts {kpis.n} · bestätigt {kpis.corroborated} · IW {kpis.disinfo} · Hot tiles{" "}
            {kpis.hotTiles}
            {layers.gpsJammer ? ` · GPS jammer ${kpis.gpsJam} (${gpsJammerSource})` : ""}
            {useOpenSearch && osSearchQ
              ? osSearchMode === "semantic" && osSemanticReady
                ? ` · Semantik „${osSearchQ}"`
                : ` · Volltext „${osSearchQ}"`
              : ""}
            {osBusy ? " · Index…" : ""}
            {osError ? ` · ${osError}` : ""}
          </p>
        </div>
      </header>

      <SocmintAnalyticsPanel
        data={displayAnalytics}
        openSearchLive={useOpenSearch}
        searchQuery={osSearchQ}
        searchMode={osSearchMode}
        hitCount={filtered.length}
        indexTotal={osTotal}
      />

      <SocmintDisinfoSpotlight data={displayAnalytics} />
    </div>
  );
}

function motionDetail({ selected }: { selected: SocmintMessage }) {
  return (
    <div className="socmint-detail-card">
      <div className="mono" style={{ fontSize: 12, color: "var(--text-muted)" }}>
        @{selected.user_username} · {selected.platform ?? "x"} · Kachel {selected.quadkey}
      </div>
      <div style={{ fontWeight: 600, marginTop: 6 }}>
        Trust: {selected.trust_tag}
        {selected.disinformation_flag ? " · IW flagged" : ""}
      </div>
      <p className="socmint-tweet-full">{selected.tweet}</p>
      {selected.verification_notes ? (
        <p className="mono" style={{ fontSize: 12, color: "var(--accent-amber)" }}>
          Verify: {selected.verification_notes}
        </p>
      ) : null}
      <div className="mono" style={{ fontSize: 11, color: "var(--text-muted)", marginTop: 8 }}>
        {selected.intel_category ?? "—"} · {selected.scenario_id ?? "—"} ·{" "}
        {selected.correlation_hint ?? "—"}
      </div>
    </div>
  );
}