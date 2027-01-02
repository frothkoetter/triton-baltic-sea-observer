import { describe, expect, it } from "vitest";
import {
  buildAisOutlierShowcase,
  normalizeOutlierCategory,
  balticPlot,
  loiterMapSvgFromLatLon,
  loiterMapSvgPoint,
} from "./ais-outlier-showcase";

describe("ais-outlier-showcase", () => {
  it("normalizes Trino outlier types to showcase categories", () => {
    expect(normalizeOutlierCategory("Rendezvous")).toBe("rendezvous");
    expect(normalizeOutlierCategory("Pipeline Korridor Crossing")).toBe("pipeline");
    expect(normalizeOutlierCategory("Loitering")).toBe("loitering");
    expect(normalizeOutlierCategory("Misreported Status")).toBe("misreported");
  });

  it("builds showcase sections from recent rows", () => {
    const recent = [
      {
        mmsi: 123,
        ship_name: "Star Chaser",
        latitude: 54.2,
        longitude: 18.1,
        speed: 52,
        status: "Under way using engine",
        outlier_type: "Misreported Status",
        reason: "SOG 52 kn vs baseline P99 18.2 kn",
        severity_level: 90,
        event_timestamp: new Date().toISOString(),
      },
      {
        mmsi: 456,
        ship_name: "FV Demo",
        latitude: 54.5,
        longitude: 13.6,
        speed: 3,
        outlier_type: "Rendezvous",
        reason: "STS candidate: 90 m from partner",
        severity_level: 75,
        event_timestamp: new Date().toISOString(),
      },
      {
        mmsi: 789,
        ship_name: "North Star",
        latitude: 55.1,
        longitude: 14.5,
        speed: 22,
        outlier_type: "Pipeline Korridor Crossing",
        reason: "Pipeline corridor crossing #2",
        severity_level: 68,
        event_timestamp: new Date().toISOString(),
      },
    ];
    const view = buildAisOutlierShowcase({
      kpi: { total_events: 3, unique_mmsi: 3, high_severity: 2, distinct_types: 3 },
      recent,
    });
    expect(view).not.toBeNull();
    expect(view!.velocity.compare[0]?.shipName).toBe("Star Chaser");
    expect(view!.sts.totalEvents).toBeGreaterThanOrEqual(1);
    expect(view!.pipeline.totalEvents).toBeGreaterThanOrEqual(1);
    const p = balticPlot(54.5, 13.6);
    expect(p.plotX).toBeGreaterThan(0);
    expect(p.plotY).toBeGreaterThan(0);
    const svg = loiterMapSvgFromLatLon(54.5, 13.6);
    const fromPlot = loiterMapSvgPoint(p.plotX, p.plotY);
    expect(svg.x).toBeCloseTo(fromPlot.x, 5);
    expect(svg.y).toBeCloseTo(fromPlot.y, 5);
  });

  it("fills timeline from warehouse hourly, not truncated recent", () => {
    const anchor = new Date();
    anchor.setUTCMinutes(0, 0, 0);
    const oldHour = new Date(anchor.getTime() - 20 * 3_600_000);
    oldHour.setUTCMinutes(0, 0, 0);
    const recentHour = new Date(anchor.getTime() - 2 * 3_600_000);
    recentHour.setUTCMinutes(0, 0, 0);
    const hourly = [
      {
        hour_bucket: oldHour.toISOString(),
        outlier_type: "Loitering",
        event_count: 42,
        high_severity: 3,
      },
      {
        hour_bucket: recentHour.toISOString(),
        outlier_type: "Rendezvous",
        event_count: 8,
        high_severity: 1,
      },
    ];
    const recent = Array.from({ length: 100 }, (_, i) => ({
      mmsi: String(900_000 + i),
      latitude: 55,
      longitude: 15,
      speed: 6,
      outlier_type: "Rendezvous",
      severity_level: 55,
      event_timestamp: recentHour.toISOString(),
    }));
    const view = buildAisOutlierShowcase({ recent, hourly });
    const oldBucket = view!.hourly.find((h) => h.hourStart === oldHour.getTime());
    const recentBucket = view!.hourly.find((h) => h.hourStart === recentHour.getTime());
    expect(oldBucket?.total).toBe(42);
    expect(oldBucket?.byCategory.loitering).toBe(42);
    expect(recentBucket?.total).toBe(8);
    expect(recentBucket?.byCategory.rendezvous).toBe(8);
  });

  it("pads hourly timeline to 24 buckets", () => {
    const recent = [
      {
        mmsi: "123",
        ship_name: "A",
        latitude: 54.2,
        longitude: 18.1,
        speed: 12,
        outlier_type: "Loitering",
        reason: "dwell",
        severity_level: 40,
        event_timestamp: new Date().toISOString(),
      },
    ];
    const view = buildAisOutlierShowcase({ recent });
    expect(view!.hourly.length).toBe(24);
  });

  it("parses warehouse row keys case-insensitively", () => {
    const view = buildAisOutlierShowcase({
      recent: [
        {
          MMSI: 999,
          SHIP_NAME: "Case Test",
          LATITUDE: 55,
          LONGITUDE: 15,
          SPEED: 44,
          OUTLIER_TYPE: "Misreported Status",
          SEVERITY_LEVEL: 80,
          EVENT_TIMESTAMP: new Date().toISOString(),
          REASON: "SOG 44 kn vs baseline P99 20 kn",
        },
      ],
    });
    expect(view?.events[0]?.shipName).toBe("Case Test");
  });
});