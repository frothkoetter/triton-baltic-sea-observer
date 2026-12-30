import { describe, expect, it } from "vitest";
import { pulseBucketMinutes, pulseSeriesFromMessages } from "./socmintPulseSeries";
import type { SocmintMessage } from "./socmint";

describe("pulseSeriesFromMessages", () => {
  it("uses 5-minute buckets for short spans", () => {
    const base = Date.parse("2026-01-01T10:00:00Z");
    const messages: SocmintMessage[] = [
      { ts: new Date(base).toISOString(), tweet: "a", user_name: "u", user_username: "u", latitude: 55, longitude: 15, trust_tag: "UNVERIFIED_SOCMINT", disinformation_flag: false, quadkey: "x" },
      { ts: new Date(base + 6 * 60_000).toISOString(), tweet: "b", user_name: "u", user_username: "u", latitude: 55, longitude: 15, trust_tag: "UNVERIFIED_SOCMINT", disinformation_flag: false, quadkey: "x" },
    ];
    const series = pulseSeriesFromMessages(messages);
    expect(series.length).toBeGreaterThan(1);
    expect(pulseBucketMinutes(6 * 60_000)).toBe(5);
  });
});