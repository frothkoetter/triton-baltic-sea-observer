import { useCallback, useEffect, useMemo, useState } from "react";
import { fetchJson, getClientDataMode, setServerDataMode } from "./api";
import { TRITON_UI_BUILD } from "./lib/build-info";
import { FilterRail, type FilterRailPicklists } from "./components/FilterRail";
import { EMPTY_LAGEBILD_FILTERS, type LagebildFilters } from "./lib/lagebild-filters";
import { loadFilterRailExpanded, saveFilterRailExpanded } from "./lib/filter-rail-prefs";
import { AnalysenPage } from "./pages/Analysen";
import { LagebildPage } from "./pages/Lagebild";
import { NbaHitlPage } from "./pages/NbaHitl";
import { DataSemanticChatPage } from "./pages/DataSemanticChat";
import { LidarPage } from "./pages/Lidar";
import { DcsDiagnosticsPage } from "./pages/DcsDiagnostics";
import { DcsIdentityPage } from "./pages/DcsIdentity";
import { DasCablePage } from "./pages/DasCable";
import { TrinoConsolePage } from "./pages/TrinoConsole";
import { TrinoLoginScreen } from "./components/TrinoLoginScreen";
import { SitrepPage } from "./pages/Sitrep";
import { SocmintPage } from "./pages/Socmint";
import { introAlreadySeen, TritonIntroSplash } from "./components/TritonIntroSplash";
import { DataQualityScore } from "./components/DataQualityScore";
import type { DataQualitySummary } from "./lib/dq-score";
import { dcsSubviewFromLocationHash, zoneFromLocationHash, type AppZone } from "./lib/app-routing";
import type { DcsUserContext } from "./lib/dcs-user-context";

type Zone = AppZone;

const ZONE_HASH: Record<Zone, string> = {
  lagebild: "",
  analysen: "analysen",
  lidar: "lidar",
  das: "das",
  socmint: "socmint",
  sitrep: "sitrep",
  agents: "agents",
  trino: "trino",
  nba: "nba",
  dcs: "dcs",
};

function zoneFromHash(): Zone {
  return zoneFromLocationHash(window.location.hash);
}

type Health = {
  dataSource: string;
  database: string;
  catalog?: string;
  dataMode?: "live" | "sample" | "auto";
  dataModeLocked?: boolean;
  sampleReason?: string | null;
  warehouseProbeError?: string | null;
  shouldUseSample?: boolean;
  trinoConfigured?: boolean;
  impala: { lastError?: string | null; engine?: string | null };
  nba?: { trinoLive?: boolean; lastError?: string | null };
  dataQuality?: DataQualitySummary;
  dcs?: DcsUserContext;
};

function isLiveFeed(source: string | undefined) {
  return source === "impala" || source === "trino";
}

type TrinoSessionMeta = {
  envConfigured?: boolean;
  catalog?: string;
  schema?: string;
};

export default function App() {
  const [showIntro, setShowIntro] = useState(() => {
    const initial = zoneFromLocationHash(window.location.hash);
    return !introAlreadySeen() && initial !== "trino";
  });
  const [zone, setZone] = useState<Zone>(() => zoneFromHash());
  const [dcsSubview, setDcsSubview] = useState(() => dcsSubviewFromLocationHash(window.location.hash));
  const [trinoAuth, setTrinoAuth] = useState<boolean | null>(null);
  const [trinoSessionMeta, setTrinoSessionMeta] = useState<TrinoSessionMeta | null>(null);

  useEffect(() => {
    const onHash = () => {
      setZone(zoneFromHash());
      setDcsSubview(dcsSubviewFromLocationHash(window.location.hash));
    };
    window.addEventListener("hashchange", onHash);
    return () => window.removeEventListener("hashchange", onHash);
  }, []);

  useEffect(() => {
    if (zone !== "trino") {
      setTrinoAuth(null);
      return;
    }
    setTrinoAuth(null);
    void fetchJson<TrinoSessionMeta & { loggedIn?: boolean }>("/api/trino/session").then((s) => {
      setTrinoSessionMeta({
        envConfigured: s.envConfigured,
        catalog: s.catalog,
        schema: s.schema,
      });
      setTrinoAuth(Boolean(s.loggedIn));
    });
  }, [zone]);

  function navigate(next: Zone) {
    setZone(next);
    const hash = ZONE_HASH[next];
    window.location.hash = hash ? `#${hash}` : "";
  }
  const [health, setHealth] = useState<Health | null>(null);
  const [dataMode, setDataMode] = useState<"live" | "sample" | "auto">(() => getClientDataMode());
  const [modeBusy, setModeBusy] = useState(false);
  const [lagebildFilters, setLagebildFilters] = useState<LagebildFilters>(EMPTY_LAGEBILD_FILTERS);
  const [filterRailExpanded, setFilterRailExpanded] = useState(() => loadFilterRailExpanded());

  const setFilterRailExpandedPersist = useCallback((next: boolean) => {
    setFilterRailExpanded(next);
    saveFilterRailExpanded(next);
  }, []);
  const [filterOptions, setFilterOptions] = useState<FilterRailPicklists>({
    flags: [],
    vesselTypes: [],
    shipNames: [],
    germanUnits: [],
    russianUnits: [],
  });

  const refreshHealth = useCallback(async (opts?: { dcsRefresh?: boolean }) => {
    const q = opts?.dcsRefresh ? "?dcsRefresh=1" : "";
    const h = await fetchJson<Health>(`/api/health${q}`);
    setHealth(h);
    if (h.dataMode && h.dataMode !== dataMode && !h.dataModeLocked) {
      setDataMode(h.dataMode);
    }
  }, [dataMode]);

  useEffect(() => {
    const onDcsIdentityUpdated = (ev: Event) => {
      const refresh = Boolean((ev as CustomEvent<{ refresh?: boolean }>).detail?.refresh);
      void refreshHealth({ dcsRefresh: refresh });
    };
    window.addEventListener("triton-dcs-identity-updated", onDcsIdentityUpdated);
    return () => window.removeEventListener("triton-dcs-identity-updated", onDcsIdentityUpdated);
  }, [refreshHealth]);

  useEffect(() => {
    void (async () => {
      await refreshHealth();
      const [ais, fleet] = await Promise.all([
        fetchJson<{ rows?: Record<string, unknown>[] }>("/api/ais"),
        fetchJson<{ german?: Record<string, unknown>[]; russian?: Record<string, unknown>[] }>(
          "/api/fleet-positions"
        ),
      ]);
      const rows = ais.rows ?? [];
      const germanLabels = (fleet.german ?? [])
        .map((r) => String(r.unit_name ?? r.Unit_Name ?? r.name ?? "").trim())
        .filter(Boolean);
      const russianLabels = (fleet.russian ?? [])
        .map((r) => String(r.unit_name ?? r.Unit_Name ?? r.name ?? "").trim())
        .filter(Boolean);
      setFilterOptions({
        flags: uniq(rows.map((r) => String(r.flag ?? "")).filter(Boolean)),
        vesselTypes: uniq(rows.map((r) => String(r.vessel_type ?? "")).filter(Boolean)),
        shipNames: uniq(rows.map((r) => String(r.ship_name ?? "")).filter(Boolean)),
        germanUnits: uniq(germanLabels),
        russianUnits: uniq(russianLabels),
      });
    })();
  }, [refreshHealth]);

  async function switchDataMode(next: "live" | "sample") {
    if (health?.dataModeLocked || modeBusy) return;
    setModeBusy(true);
    try {
      const res = await setServerDataMode(next);
      if (res.ok) {
        setDataMode(next);
        await refreshHealth();
        window.location.reload();
      }
    } finally {
      setModeBusy(false);
    }
  }

  const zulu = useMemo(() => {
    return new Date().toISOString().slice(11, 19) + "Z";
  }, [zone]);

  const feedStatus = isLiveFeed(health?.dataSource) ? (
    <span className="status-ok">DATA FEED OK</span>
  ) : (
    <span className="status-warn">SAMPLE DATA</span>
  );

  if (zone === "trino" && trinoAuth !== true) {
    return (
      <div className="app-root app-root--trino-gate">
        {trinoAuth === null ? (
          <div className="trino-gate trino-gate--loading">
            <div className="classification-banner">
              NATO UNCLASSIFIED // TRAINING — TRITON BALTIC SEA OBSERVER
            </div>
            <p className="panel-sub">Trino-Session wird geladen…</p>
          </div>
        ) : (
          <TrinoLoginScreen
            sessionMeta={trinoSessionMeta}
            onLoggedIn={() => setTrinoAuth(true)}
          />
        )}
      </div>
    );
  }

  return (
    <div className="app-root">
      {showIntro ? <TritonIntroSplash onEnter={() => setShowIntro(false)} /> : null}
      <div className="classification-banner">NATO UNCLASSIFIED // TRAINING — TRITON BALTIC SEA OBSERVER</div>
      <header className="app-header">
        <div className="app-brand">
          <img
            className="app-partner-logo"
            src="/images/cloudera_logo_WHITE.png"
            alt="Cloudera"
            width={120}
            height={24}
          />
          <img
            className="app-logo"
            src="/images/tritonLogo.jpg"
            alt="Triton"
            width={120}
            height={40}
          />
          <div className="app-title">TRITON BALTIC SEA OBSERVER</div>
        </div>
        <nav className="app-nav" aria-label="Main">
          {(
            [
              ["lagebild", "Lagebild"],
              ["analysen", "Analysen"],
              ["lidar", "LiDAR"],
              ["das", "Acoustic Sensors"],
              ["socmint", "SOCMINT"],
              ["sitrep", "SITREP"],
              ["agents", "Agent TTYD"],
              ["trino", "Trino"],
              ["nba", "COA HITL"],
            ] as const
          ).map(([id, label]) => (
            <button
              key={id}
              type="button"
              className={`nav-btn ${zone === id ? "active" : ""}`}
              onClick={() => navigate(id)}
            >
              {label}
            </button>
          ))}
        </nav>
        <DcsIdentityBadge dcs={health?.dcs} onOpen={() => navigate("dcs")} />
        <div className="mono" style={{ fontSize: 12, color: "var(--text-muted)" }}>
          Zulu: {zulu}
        </div>
      </header>

      <div
        className={`app-body ${filterRailExpanded ? "" : "app-body--filter-mini"}${zone === "trino" ? " app-body--no-filter" : ""}`}
      >
        {zone !== "trino" ? (
          <FilterRail
            {...filterOptions}
            filters={lagebildFilters}
            onFiltersChange={setLagebildFilters}
            expanded={filterRailExpanded}
            onExpandedChange={setFilterRailExpandedPersist}
          />
        ) : null}
        <main className="main-pane">
          {zone === "lagebild" && <LagebildPage filters={lagebildFilters} />}
          {zone === "analysen" && <AnalysenPage filters={lagebildFilters} />}
          {zone === "lidar" && <LidarPage />}
          {zone === "das" && <DasCablePage />}
          {zone === "socmint" && <SocmintPage />}
          {zone === "sitrep" && <SitrepPage />}
          {zone === "agents" && <DataSemanticChatPage />}
          {zone === "trino" && <TrinoConsolePage onAuthChange={setTrinoAuth} />}
          {zone === "nba" && <NbaHitlPage />}
          {zone === "dcs" && dcsSubview === "diagnostik" ? (
            <DcsDiagnosticsPage />
          ) : zone === "dcs" ? (
            <DcsIdentityPage />
          ) : null}
        </main>
      </div>

      <footer className="status-bar">
        <span>{feedStatus}</span>
        <span>
          AIS: {isLiveFeed(health?.dataSource)
            ? `LIVE (${health?.dataSource})`
            : "DEMO"}
        </span>
        <span>
          Schema: {health?.catalog ? `${health.catalog}.` : ""}
          {health?.database ?? "defense"}
        </span>
        <span className="data-mode-toggle" title={health?.warehouseProbeError ?? health?.sampleReason ?? ""}>
          Daten:
          <button
            type="button"
            className={`data-mode-btn ${dataMode === "live" ? "active" : ""}`}
            disabled={health?.dataModeLocked || modeBusy}
            onClick={() => void switchDataMode("live")}
          >
            Trino live
          </button>
          <button
            type="button"
            className={`data-mode-btn ${dataMode === "sample" ? "active" : ""}`}
            disabled={health?.dataModeLocked || modeBusy}
            onClick={() => void switchDataMode("sample")}
          >
            Demo
          </button>
        </span>
        {health?.warehouseProbeError && dataMode === "live" ? (
          <span className="status-warn" title={health.warehouseProbeError}>
            Trino: {health.trinoConfigured ? "Fehler" : "keine Credentials"}
          </span>
        ) : null}
        {health?.impala?.lastError && !isLiveFeed(health?.dataSource) && (
          <span title={health.impala.lastError}>Warehouse: offline</span>
        )}
        <DataQualityScore summary={health?.dataQuality ?? null} compact />
        <DcsIdentityFooter dcs={health?.dcs} />
        <span className="mono" title="UI build — if missing, run bash cdsw-build.sh">
          Build {TRITON_UI_BUILD}
        </span>
      </footer>
      <div className="classification-banner">NATO UNCLASSIFIED // TRAINING</div>
    </div>
  );
}

function uniq(values: string[]) {
  return [...new Set(values)].sort();
}

function DcsIdentityBadge({
  dcs,
  onOpen,
}: {
  dcs?: DcsUserContext;
  onOpen: () => void;
}) {
  if (!dcs) return null;
  const nat = dcs.natoNationality;
  const clr = dcs.natoClearanceLevel;
  const openTitle = "DCS-Rollen & Security Context öffnen";
  if (!nat && !clr) {
    return (
      <button
        type="button"
        className="dcs-badge dcs-badge--muted dcs-badge--btn"
        title={[dcs.hint, openTitle].filter(Boolean).join(" · ")}
        onClick={onOpen}
      >
        DCS — {dcs.trinoUser ? `User ${dcs.trinoUser}` : "kein Trino-User"}
      </button>
    );
  }
  const sourceLabel =
    dcs.source === "rangerApi"
      ? "Ranger"
      : dcs.source === "bindings"
          ? "Bindings"
          : dcs.source === "env"
            ? "Env"
            : null;
  const title = [sourceLabel ? `Quelle: ${sourceLabel}` : null, dcs.persona, dcs.rangerRoles?.join(", "), dcs.hint, openTitle]
    .filter(Boolean)
    .join(" · ");
  return (
    <button type="button" className="dcs-badge dcs-badge--btn" title={title} onClick={onOpen}>
      <span className="dcs-badge__label">DCS</span>
      {sourceLabel ? (
        <span className="dcs-badge__src" title={`Identity source: ${sourceLabel}`}>
          {sourceLabel}
        </span>
      ) : null}
      <span>{nat ?? "—"}</span>
      <span className="dcs-badge__sep">·</span>
      <span>Clr {clr ?? "—"}</span>
      {dcs.clearanceLabel ? (
        <>
          <span className="dcs-badge__sep">·</span>
          <span className="dcs-badge__clr">{dcs.clearanceLabel}</span>
        </>
      ) : null}
    </button>
  );
}

function DcsIdentityFooter({ dcs }: { dcs?: DcsUserContext }) {
  if (!dcs?.trinoUser && !dcs?.rangerRoles?.length) return null;
  const roles = dcs.rangerRoles?.length ? dcs.rangerRoles.join(", ") : "—";
  return (
    <span className="mono dcs-footer" title="Trino session user + Ranger roles (lab display)">
      DCS: {dcs.trinoUser ?? "—"} · {roles}
    </span>
  );
}
