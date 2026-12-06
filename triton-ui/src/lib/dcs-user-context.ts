/** Mirrors GET /api/health → dcs (Ranger lab identity for display). */
export type DcsUserContext = {
  ok?: boolean;
  source?: string;
  persona?: string | null;
  /** Trino session user from Application env (TRINO_USER). */
  trinoUser?: string | null;
  remoteUser?: string | null;
  mismatchWarning?: string | null;
  rangerRoles?: string[];
  natoNationality?: string | null;
  natoClearanceLevel?: string | null;
  clearanceLabel?: string | null;
  hint?: string;
  warning?: string;
};