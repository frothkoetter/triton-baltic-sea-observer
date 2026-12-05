/** Lagebild header KPI copy — tied to `/api/kpis` and live NBA/outlier feeds. */

export type KpisApiFields = "surveillanceReports" | "alerts";

export type LagebildKpiKey = "surveillanceReports" | "outliers" | "nbaIncidents";

export type LagebildKpiDef = {
  key: LagebildKpiKey;
  title: string;
  /** Shown under the number (UI). */
  hint: string;
  /** Tooltip with source table / rule. */
  detail: string;
  alert?: boolean;
  /** Pull primary number from GET /api/kpis (e.g. outliers → alerts aggregate). */
  kpiField?: KpisApiFields;
  /** In-app hash route when the KPI tile is clicked (e.g. analysen/outliers). */
  linkHash?: string;
};

export const LAGEBILD_KPI_DEFS: LagebildKpiDef[] = [
  {
    key: "surveillanceReports",
    title: "Maritime Lageberichte gesamt",
    hint: "maritime_surveillance_reports",
    kpiField: "surveillanceReports",
    detail:
      "Anzahl Meldungen in defense.maritime_surveillance_reports (STANAG/Simulator inkl. SOCINT-INTREP, SITREP, POSREP).",
  },
  {
    key: "outliers",
    title: "Outliers",
    hint: "AIS-Anomalien 24 h (severity ≥ 70)",
    kpiField: "alerts",
    detail:
      "COUNT aus defense.vessel_outliers — gleiche Schwelle wie früheres KPI „Alerts“ (Pipeline outlier_detection_trino.sql).",
    alert: true,
    linkHash: "analysen/outliers",
  },
  {
    key: "nbaIncidents",
    title: "NBA Incidents",
    hint: "nba_incidents · Next Best Action / HITL",
    detail:
      "Offene bzw. persistierte NBA-Fälle aus Trino iceberg.defense.nba_incidents — gleiche Quelle wie Kartenebene „NBA incidents“.",
    linkHash: "nba",
  },
];