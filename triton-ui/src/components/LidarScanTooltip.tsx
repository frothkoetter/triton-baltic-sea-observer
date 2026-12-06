import type { LidarScan } from "../lib/lidar";
import { classificationDescription, formatReleasableTo, isMlsProtectedClassification } from "../lib/lidar";

type Props = { scan: LidarScan };

/** Hover box for LiDAR markers (Lagebild + LiDAR page). */
export function LidarScanTooltip({ scan }: Props) {
  const mls = isMlsProtectedClassification(scan.classification);
  return (
    <div className="map-lidar-tooltip">
      <div className="map-lidar-tooltip__title">{scan.vessel_name ?? "UNCLASSIFIED"}</div>
      <TooltipRow label="Vessel type" value={scan.vessel_type ?? "—"} />
      <TooltipRow label="Classification" value={classificationDescription(scan.classification, scan.vessel_type)} />
      <TooltipRow label="Released to" value={formatReleasableTo(scan)} />
      {scan.row_near_country ? (
        <TooltipRow label="Nearest coast" value={scan.row_near_country} />
      ) : null}
      {mls && scan.row_classification_level != null ? (
        <TooltipRow label="Row level" value={String(scan.row_classification_level)} />
      ) : null}
      <TooltipRow
        label="Points"
        value={scan.point_count != null ? scan.point_count.toLocaleString("de-DE") : "—"}
      />
    </div>
  );
}

function TooltipRow({ label, value }: { label: string; value: string }) {
  return (
    <div className="map-lidar-tooltip__row">
      <span className="map-lidar-tooltip__label">{label}</span>
      <span className="map-lidar-tooltip__value mono">{value}</span>
    </div>
  );
}