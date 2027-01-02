import { describe, expect, it } from "vitest";
import { buildRedFleetShowcase, buildSpeedScatterLayout } from "./red-fleet-showcase";

describe("buildRedFleetShowcase", () => {
  it("aggregates disposition rows", () => {
    const disposition = [
      {
        mmsi: "RUS1",
        unit_name: "Boikiy",
        unit_class: "Project 20380",
        home_base: "Baltiysk",
        vessel_category: "corvette",
        dist_home_km: 20,
        max_sog_24h: 14,
        activity: "Transit",
      },
      {
        mmsi: "RUS2",
        unit_name: "Dmitrov",
        unit_class: "Project 877",
        home_base: "Kronstadt",
        vessel_category: "submarine",
        dist_home_km: 18,
        max_sog_24h: 12,
        activity: "Transit",
      },
    ];
    const registry = [
      {
        mmsi: "RUS1",
        besatzung: 100,
        jahr_in_dienst: 2013,
        default_mission_state: "Eligible Mission",
      },
      { mmsi: "RUS2", besatzung: 52, jahr_in_dienst: 1985, default_mission_state: "Home Standby" },
    ];
    const view = buildRedFleetShowcase(registry, disposition, 0);
    expect(view.totalUnits).toBe(2);
    expect(view.totalCrew).toBe(152);
    expect(view.missionEligible).toBe(1);
    expect(view.speedScatter.points[0]?.vesselName).toBe("Boikiy");
    expect(view.deploymentSankey.links01.length).toBeGreaterThan(0);
    expect(view.deploymentFlow.homeBases.length).toBeGreaterThan(0);
    expect(view.deploymentFlow.summary.totalUnits).toBe(2);
  });

  it("caps scatter distance axis when submarines are far from home", () => {
    const near = Array.from({ length: 8 }, (_, i) => ({
      mmsi: `RUS${i}`,
      name: `Unit ${i}`,
      category: "corvette",
      distKm: i * 3,
      maxSog: 10 + i,
      avgSog: 8,
      color: "#4FC3F7",
    }));
    const subs = [
      {
        mmsi: "RUS-sub-a",
        name: "U-boat A",
        category: "submarine",
        distKm: 1180,
        maxSog: 22,
        avgSog: 12,
        color: "#66BB6A",
      },
      {
        mmsi: "RUS-sub-b",
        name: "U-boat B",
        category: "submarine",
        distKm: 1205,
        maxSog: 9,
        avgSog: 6,
        color: "#66BB6A",
      },
    ];
    const layout = buildSpeedScatterLayout([...near, ...subs]);
    expect(layout.axisMaxKm).toBeLessThan(200);
    expect(layout.outlierCount).toBe(2);
    expect(layout.points.find((p) => p.name === "U-boat A")?.isDistOutlier).toBe(true);
    expect(layout.points.find((p) => p.name === "Unit 3")?.plotDistKm).toBe(9);
  });
});