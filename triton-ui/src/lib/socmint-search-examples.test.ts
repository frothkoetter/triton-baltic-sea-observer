import { describe, expect, it } from "vitest";
import { socmintSearchExamplesForMode } from "./socmint-search-examples";

describe("socmintSearchExamplesForMode", () => {
  it("returns semantic examples when semantic mode is ready", () => {
    const examples = socmintSearchExamplesForMode("semantic", true);
    expect(examples.length).toBeGreaterThan(0);
    expect(examples.every((e) => e.mode === "semantic")).toBe(true);
  });

  it("falls back to fulltext when semantic is not ready", () => {
    const examples = socmintSearchExamplesForMode("semantic", false);
    expect(examples.every((e) => e.mode === "fulltext")).toBe(true);
  });
});