/** Mirrors GET /api/health → dcs (Ranger lab identity for display). */
export type DcsUserContext = {
  ok?: boolean;
  source?: string;
  persona?: string | null;
  /** Impersonated workload user (Ranger / row filter). */
  trinoUser?: string | null;
  trinoAuthUser?: string | null;
  trinoSessionUser?: string | null;
  impersonation?: boolean;
  rangerRoles?: string[];
  natoNationality?: string | null;
  natoClearanceLevel?: string | null;
  clearanceLabel?: string | null;
  hint?: string;
  warning?: string;
};