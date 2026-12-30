import { describe, expect, it } from "vitest";
import { DEMO_CORPUS, mergeCorpusWithAnalytics } from "./socmint-corpus-showcase";

describe("socmint-corpus-showcase", () => {
  it("scales KPI total from OpenSearch index count", () => {
    const view = mergeCorpusWithAnalytics(DEMO_CORPUS, {
      indexTotal: 50000,
      disinfoPosts: 1200,
    });
    expect(view.kpis[0].value).toBe("50,000");
    expect(view.kpis[1].value).toContain("1,200");
  });
});