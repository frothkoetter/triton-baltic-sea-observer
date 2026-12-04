/**
 * Data contract quality scores from CML artifacts (cai-workbench/data-contract-dq).
 */

import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { shouldUseSampleData, getSampleReason } from "./data-mode.js";
import sampleBundle from "./data/dq-score-sample.json" with { type: "json" };

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const REPO_ROOT = path.resolve(__dirname, "../..");

function dqArtifactsDir() {
  if (process.env.DQ_ARTIFACTS_DIR) {
    return path.resolve(process.env.DQ_ARTIFACTS_DIR);
  }
  return path.join(REPO_ROOT, "cai-workbench/data-contract-dq/artifacts");
}

function readArtifact(profile) {
  const p = path.join(dqArtifactsDir(), `latest_${profile}.json`);
  if (!fs.existsSync(p)) return null;
  try {
    return JSON.parse(fs.readFileSync(p, "utf8"));
  } catch {
    return null;
  }
}

/**
 * @param {Record<string, unknown> | null} report
 */
export function scoreFromReport(report) {
  if (!report) {
    return {
      score: null,
      passed: null,
      checksPassed: 0,
      checksTotal: 0,
      criticalFailure: false,
    };
  }
  const checks = Array.isArray(report.checks) ? report.checks : [];
  const total = checks.length;
  if (total === 0) {
    const passed = Boolean(report.passed);
    return {
      score: passed ? 100 : 0,
      passed,
      checksPassed: passed ? 1 : 0,
      checksTotal: passed ? 1 : 0,
      criticalFailure: Boolean(report.critical_failure),
    };
  }
  const passedN = checks.filter((c) => c && c.passed).length;
  let score = Math.round((100 * passedN) / total);
  if (report.critical_failure) {
    score = Math.min(score, 45);
  }
  return {
    score,
    passed: Boolean(report.passed),
    checksPassed: passedN,
    checksTotal: total,
    criticalFailure: Boolean(report.critical_failure),
  };
}

function profileSummary(profile, report) {
  const s = scoreFromReport(report);
  return {
    profile,
    contract_id: report?.contract_id ?? null,
    version: report?.version ?? null,
    score: s.score,
    passed: s.passed,
    checksPassed: s.checksPassed,
    checksTotal: s.checksTotal,
    criticalFailure: s.criticalFailure,
    finished_at: report?.finished_at ?? report?.started_at ?? null,
    engine: report?.engine ?? null,
    checks: Array.isArray(report?.checks)
      ? report.checks.map((c) => ({
          name: c.name,
          passed: Boolean(c.passed),
          severity: c.severity,
        }))
      : [],
  };
}

function overallScore(uc1Score, uc2Score) {
  const scores = [uc1Score, uc2Score].filter((n) => typeof n === "number" && Number.isFinite(n));
  if (!scores.length) return null;
  return Math.round(scores.reduce((a, b) => a + b, 0) / scores.length);
}

/**
 * @returns {Promise<Record<string, unknown>>}
 */
export function getDataQualitySummary() {
  const useSample = shouldUseSampleData();
  const uc1Raw = useSample ? null : readArtifact("uc1");
  const uc2Raw = useSample ? null : readArtifact("uc2");

  if (useSample || (!uc1Raw && !uc2Raw)) {
    const demo = { ...sampleBundle };
    demo.demoMode = true;
    demo.sampleReason = useSample
      ? getSampleReason()
      : "No DQ artifacts — run data-contract-dq/cml_job.py on CML";
    return demo;
  }

  const uc1 = profileSummary("uc1", uc1Raw);
  const uc2 = profileSummary("uc2", uc2Raw);
  const overall = overallScore(uc1.score, uc2.score);
  const passed =
    (uc1.passed !== false && uc2.passed !== false) &&
    !uc1.criticalFailure &&
    !uc2.criticalFailure;

  return {
    schema: "triton-dq-score/1",
    source: "cml-artifacts",
    demoMode: false,
    artifactsDir: dqArtifactsDir(),
    overallScore: overall,
    passed,
    profiles: {
      uc1,
      uc2,
    },
  };
}