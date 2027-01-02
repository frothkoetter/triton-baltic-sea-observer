import { describe, expect, it } from "vitest";
import {
  buildAisOutlierShowcase,
  isVelocityOutlierCandidate,
  normalizeOutlierCategory,
  balticPlot,
  loiterMapSvgFromLatLon,
  loiterMapSvgPoint,
  loiteringEventsToMapOutliers,
  parseOutlierEvents,
  parsePipelineAsset,
  pipelineVesselTooltipLines,
  parseStsDistanceM,
  VELOCITY_EXTREME_SOG_KN,
} from "./ais-outlier-showcase";

describe("ais-outlier-showcase", () => {
  it("normalizes Trino outlier types to showcase categories", () => {
    expect(normalizeOutlierCategory("Rendezvous")).toBe("rendezvous");
    expect(normalizeOutlierCategory("Pipeline Korridor Crossing")).toBe("pipeline");
    expect(normalizeOutlierCategory("Loitering")).toBe("loitering");
    expect(normalizeOutlierCategory("Misreported Status")).toBe("misreported");
  });

  it("includes kinematic outliers in velocity compare from velocity panel", () => {
    const ts = new Date().toISOString();
    const velocity = [
      {
        mmsi: "123456032",
        ship_name: "Star Chaser",
        latitude: 54.2,
        longitude: 18.1,
        speed: 52,
        outlier_type: "Misreported Status",
        reason: "SOG 52 kn vs baseline P99 18 kn",
        severity_level: 90,
        event_timestamp: ts,
      },
      {
        mmsi: "211111111",
        ship_name: "Fast Trader",
        latitude: 55,
        longitude: 16,
        speed: 31,
        outlier_type: "Inconsistent Maneuvering",
        reason: "SOG 31.0 kn exceeds baseline P99 22.0 kn in quadkey u123",
        severity_level: 65,
        event_timestamp: ts,
      },
      {
        mmsi: "211222222",
        ship_name: "Baltic Runner",
        latitude: 56,
        longitude: 17,
        speed: 28,
        outlier_type: "Inconsistent Maneuvering",
        reason: "SOG 28.0 kn exceeds baseline P99 19.5 kn in quadkey u456",
        severity_level: 65,
        event_timestamp: ts,
      },
    ];
    const view = buildAisOutlierShowcase({
      recent: velocity.slice(0, 1),
      velocity,
    });
    expect(view!.velocity.compare.length).toBeGreaterThanOrEqual(3);
    expect(view!.velocity.compare.map((r) => r.shipName)).toContain("Fast Trader");
    expect(isVelocityOutlierCandidate(parseOutlierEvents(velocity)[1]!)).toBe(true);
    expect(VELOCITY_EXTREME_SOG_KN).toBeLessThan(40);
  });

  it("builds pipeline vessel tooltips and schematic positions", () => {
    const view = buildAisOutlierShowcase({
      recent: [
        {
          mmsi: "999",
          ship_name: "Swift Wind",
          latitude: 55.2,
          longitude: 14.1,
          speed: 21.8,
          outlier_type: "Pipeline Korridor Crossing",
          reason: "Pipeline corridor crossing #1",
          severity_level: 55,
          event_timestamp: new Date().toISOString(),
        },
      ],
    });
    const v = view!.pipeline.vessels[0];
    expect(v?.shipName).toBe("Swift Wind");
    expect(v?.crossings).toBe(1);
    expect(v?.schematicX).toBeGreaterThan(50);
    const lines = pipelineVesselTooltipLines(v!);
    expect(lines.join(" ")).toMatch(/Swift Wind/);
    expect(lines.join(" ")).toMatch(/21\.8 kn/);
    expect(view!.pipeline.tracks.length).toBeGreaterThanOrEqual(0);
    expect(view!.pipeline.byAsset.length).toBeGreaterThanOrEqual(1);
  });

  it("parses pipeline asset labels and builds crossing tracks", () => {
    expect(parsePipelineAsset("Nord Stream 2 corridor")).toBe("ns2");
    expect(parsePipelineAsset("Offshore power cable BSH")).toBe("power");
    const ts = new Date().toISOString();
    const view = buildAisOutlierShowcase({
      recent: [
        {
          mmsi: "123456003",
          ship_name: "North Star",
          latitude: 55.2,
          longitude: 14.0,
          speed: 22.1,
          outlier_type: "Pipeline Korridor Crossing",
          reason: "Nord Stream 2 corridor crossing",
          severity_level: 70,
          event_timestamp: ts,
        },
        {
          mmsi: "123456003",
          ship_name: "North Star",
          latitude: 55.35,
          longitude: 14.5,
          speed: 21.4,
          outlier_type: "Pipeline Korridor Crossing",
          reason: "Nord Stream 1 corridor crossing",
          severity_level: 68,
          event_timestamp: ts,
        },
      ],
    });
    expect(view!.pipeline.mostCrossedAsset.id).toBe("ns2");
    expect(view!.pipeline.tracks[0]?.points.length).toBeGreaterThanOrEqual(2);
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

  it("maps loitering events for Lagebild TacticalMap outliers", () => {
    const events = parseOutlierEvents([
      {
        mmsi: "211000001",
        ship_name: "Drifter One",
        latitude: 54.48,
        longitude: 12.1,
        speed: 1.2,
        status: "Underway",
        outlier_type: "Loitering",
        reason: "Dwell 180 min in quadkey",
        severity_level: 62,
        event_timestamp: new Date().toISOString(),
      },
    ]);
    const rows = loiteringEventsToMapOutliers(events);
    expect(rows).toHaveLength(1);
    expect(rows[0]!.latitude).toBeCloseTo(54.48);
    expect(rows[0]!.reason).toMatch(/180/);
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

  it("ignores zero STS distances and builds named clusters from sts panel", () => {
    expect(parseStsDistanceM("0 m from partner MMSI")).toBeNull();
    expect(parseStsDistanceM("STS candidate: 80 m from partner MMSI")).toBe(80);
    const ts = "2026-01-02T14:20:00.000Z";
    const sts = [
      {
        mmsi: "111",
        ship_name: "Voyages Glory",
        latitude: 54.52,
        longitude: 13.66,
        speed: 3.1,
        status: "Underway",
        outlier_type: "Rendezvous",
        reason: "STS candidate: 80 m from partner MMSI, SOG < 4 kn (Arkona / Sassnitz)",
        severity_level: 78,
        event_timestamp: ts,
      },
      {
        mmsi: "222",
        ship_name: "FV Arkonasee",
        latitude: 54.51,
        longitude: 13.67,
        speed: 2.2,
        status: "Underway",
        outlier_type: "Rendezvous",
        reason: "STS candidate: 115 m from partner MMSI, SOG < 4 kn (Arkona / Sassnitz)",
        severity_level: 55,
        event_timestamp: ts,
      },
      {
        mmsi: "111",
        ship_name: "Voyages Glory",
        latitude: 54.52,
        longitude: 18.54,
        speed: 0,
        status: "Moored",
        outlier_type: "Rendezvous",
        reason: "STS candidate: 0 m from partner MMSI, SOG < 4 kn (Gulf of Gdansk)",
        severity_level: 50,
        event_timestamp: ts,
      },
      {
        mmsi: "333",
        ship_name: "Scandi Hauler 0123",
        latitude: 54.52,
        longitude: 18.54,
        speed: 0,
        status: "Moored",
        outlier_type: "Rendezvous",
        reason: "STS candidate: 155 m from partner MMSI, SOG < 4 kn (Gulf of Gdansk)",
        severity_level: 70,
        event_timestamp: ts,
      },
    ];
    const view = buildAisOutlierShowcase({
      recent: sts.slice(0, 1),
      sts,
      kpi: { total_events: 284 },
    });
    expect(view!.sts.totalEvents).toBe(4);
    expect(view!.sts.closestM).toBe(80);
    expect(view!.sts.clusters.length).toBe(2);
    expect(view!.sts.clusters[0]!.title).toMatch(/Arkona \/ Sassnitz/);
    expect(view!.sts.clusters[0]!.nodes.some((n) => n.isHub && n.mmsi === "111")).toBe(true);
    expect(view!.sts.clusters[0]!.nodes.find((n) => n.mmsi === "222")?.distanceToHubM).toBe(115);
  });
});