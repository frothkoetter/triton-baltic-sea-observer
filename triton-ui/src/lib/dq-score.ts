export type DqProfileScore = {
  profile: string;
  contract_id?: string | null;
  version?: string | null;
  score: number | null;
  passed?: boolean | null;
  checksPassed?: number;
  checksTotal?: number;
  criticalFailure?: boolean;
  finished_at?: string | null;
  engine?: string | null;
};

export type DataQualitySummary = {
  schema?: string;
  source?: string;
  demoMode?: boolean;
  sampleReason?: string | null;
  overallScore: number | null;
  passed?: boolean;
  profiles?: {
    uc1?: DqProfileScore;
    uc2?: DqProfileScore;
  };
};

export function dqScoreTone(score: number | null | undefined): "ok" | "warn" | "alert" | "muted" {
  if (score == null || !Number.isFinite(score)) return "muted";
  if (score >= 90) return "ok";
  if (score >= 70) return "warn";
  return "alert";
}

export function dqScoreClass(score: number | null | undefined): string {
  const tone = dqScoreTone(score);
  if (tone === "ok") return "status-ok";
  if (tone === "warn") return "status-warn";
  if (tone === "alert") return "status-alert";
  return "";
}