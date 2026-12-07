import { useEffect, useMemo, useState } from "react";
import { fetchJson } from "../api";
import type { DcsUserContext } from "../lib/dcs-user-context";
import { DataTable } from "../components/DataTable";
import { LidarMap } from "../components/LidarMap";
import { LidarPointPreview } from "../components/LidarPointPreview";
import type { LidarScan } from "../lib/lidar";
import {
  formatReleasableTo,
  formatRowClassificationLevel,
  lidarEffectiveVesselType,
  LIDAR_SECURITY_CLASSIFICATION_LABEL,
  scanKey,
} from "../lib/lidar";
import { consumeLidarScanSelection } from "../lib/lidar-nav";

export function LidarPage() {
  const [scans, setScans] = useState<LidarScan[]>([]);
  const [source, setSource] = useState("…");
  const [selectedKey, setSelectedKey] = useState<string | null>(null);
  const [filterType, setFilterType] = useState("");
  const [dcs, setDcs] = useState<DcsUserContext | null>(null);

  useEffect(() => {
    void fetchJson<{ dcs?: DcsUserContext }>("/api/health").then((h) => setDcs(h.dcs ?? null));
  }, []);

  useEffect(() => {
    void (async () => {
      const res = await fetchJson<{ rows?: LidarScan[]; source?: string; fallbackReason?: string }>(
        "/api/lidar/scans"
      );
      const rows = res.rows ?? [];
      setScans(rows);
      setSource(res.source ?? "unknown");
      const pending = consumeLidarScanSelection();
      if (pending) {
        const match = rows.find((s) => scanKey(s) === pending || s.filename === pending);
        if (match) {
          setFilterType("");
          setSelectedKey(scanKey(match));
          return;
        }
      }
      if (rows[0]) setSelectedKey(scanKey(rows[0]));
    })();
  }, []);

  const types = useMemo(() => {
    return [...new Set(scans.map((s) => lidarEffectiveVesselType(s)).filter(Boolean))].sort();
  }, [scans]);

  const filtered = useMemo(() => {
    if (!filterType) return scans;
    return scans.filter((s) => lidarEffectiveVesselType(s) === filterType);
  }, [scans, filterType]);

  useEffect(() => {
    if (!filterType) return;
    if (filtered.some((s) => scanKey(s) === selectedKey)) return;
    const next = filtered[0];
    setSelectedKey(next ? scanKey(next) : null);
  }, [filterType, filtered, selectedKey]);

  const scanTableRows = useMemo(() => {
    return filtered.map((s) => ({
      ...s,
      "Released to": formatReleasableTo(s),
      [LIDAR_SECURITY_CLASSIFICATION_LABEL]: formatRowClassificationLevel(s.row_classification_level),
    }));
  }, [filtered]);

  const selected = scans.find((s) => scanKey(s) === selectedKey) ?? null;

  return (
    <div className="lidar-page">
      <div className="lidar-toolbar">
        {dcs?.natoNationality || dcs?.natoClearanceLevel ? (
          <p className="lidar-dcs-hint">
            Ranger/Trino identity: <strong>{dcs.natoNationality ?? "—"}</strong> · clearance{" "}
            <strong>{dcs.natoClearanceLevel ?? "—"}</strong>
            {dcs.clearanceLabel ? ` (${dcs.clearanceLabel})` : ""}. MLS-protected scans (class 0, 6–9)
            are filtered server-side; civilian vessel types remain visible to all users.
          </p>
        ) : null}
        {source === "sample-snapshot" ? (
          <span className="mono" style={{ fontSize: 11, color: "var(--text-muted)", display: "block", marginBottom: 6 }}>
            Demo catalog from live-snapshot · LAS point clouds still loaded from S3 (
            <code>hadoop_file_url</code>)
          </span>
        ) : null}
        <span className="mono" style={{ fontSize: 11, color: "var(--text-muted)" }}>
          lidar_simulation_metadata · Data: {source}
        </span>
        <label className="lidar-filter">
          Vessel type
          <select value={filterType} onChange={(e) => setFilterType(e.target.value)}>
            <option value="">All</option>
            {types.map((t) => (
              <option key={t} value={t}>
                {t}
              </option>
            ))}
          </select>
        </label>
      </div>

      <div className="lidar-grid">
        <section className="panel lidar-map-panel">
          <h2 className="panel-title">LiDAR scene centers (24h catalog)</h2>
          <LidarMap
            scans={filtered}
            markersLayerKey={filterType || "all"}
            selectedKey={selectedKey}
            onSelect={(s) => setSelectedKey(scanKey(s))}
          />
        </section>
        <section className="panel lidar-detail-panel">
          <h2 className="panel-title">Scene detail</h2>
          <LidarPointPreview scan={selected} />
        </section>
      </div>

      <section className="panel" style={{ marginTop: 8 }}>
        <h2 className="panel-title">Scans ({filtered.length})</h2>
        <DataTable
          columns={[
            "filename",
            "vessel_name",
            "vessel_type",
            "classification",
            "Released to",
            LIDAR_SECURITY_CLASSIFICATION_LABEL,
            "center_lat",
            "center_lon",
            "point_count",
            "ingested_at",
          ]}
          rows={scanTableRows as unknown as Record<string, unknown>[]}
          onRowClick={(row) => {
            const fn = String(row.filename ?? "");
            const match = scans.find((s) => s.filename === fn);
            if (match) setSelectedKey(scanKey(match));
          }}
        />
      </section>
    </div>
  );
}