import { describe, expect, it } from "vitest";
import { buildRedFleetShowcase } from "./red-fleet-showcase";
import {
  buildKinematicOutlierView,
  buildSogBoxplotView,
  distancePlotX,
} from "./red-fleet-kinematic-outliers";

describe("red-fleet kinematic outliers", () => {
  it("flags high-speed and deep-distance units", () => {
    const disposition = [
      ...Array.from({ length: 8 }, (_, i) => ({
        mmsi: `RUS${i}`,
        unit_name: `Corvette ${i}`,
        unit_class: "20380",
        home_base: "Baltiysk",
        vessel_category: "corvette",
        dist_home_km: 10 + i * 2,
        max_sog_24h: 10 + i * 0.3,
        activity: "Transit",
      })),
      {
        mmsi: "RUS-fast",
        unit_name: "Fast Patrol",
        unit_class: "1331",
        home_base: "Baltiysk",
        vessel_category: "patrol",
        dist_home_km: 12,
        max_sog_24h: 31,
        activity: "Transit",
      },
      {
        mmsi: "RUS-deep",
        unit_name: "Deep Sub",
        unit_class: "877",
        home_base: "Kronstadt",
        vessel_category: "submarine",
        dist_home_km: 1169,
        max_sog_24h: 12,
        activity: "Transit",
      },
    ];
    const registry = disposition.map((d) => ({
      mmsi: d.mmsi,
      besatzung: 50,
      jahr_in_dienst: 2000,
      default_mission_state: "Eligible Mission",
    }));
    const view = buildRedFleetShowcase(registry, disposition, 0);
    const kinematic = buildKinematicOutlierView(view.units);
    expect(kinematic).not.toBeNull();
    expect(kinematic!.outlierCount).toBeGreaterThanOrEqual(2);
    expect(kinematic!.topOutliers[0]?.name).toMatch(/Fast Patrol|Deep Sub/);
    expect(distancePlotX(1169)).toBeGreaterThan(90);

    const box = buildSogBoxplotView(view.units);
    expect(box!.rows.length).toBeGreaterThan(1);
    expect(box!.fleetSog.max).toBe(31);
    expect(kinematic!.points.find((p) => p.name === "Fast Patrol")?.isOutlier).toBe(true);
  });
});