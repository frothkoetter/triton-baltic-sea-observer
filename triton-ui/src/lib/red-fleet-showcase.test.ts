import { describe, expect, it } from "vitest";
import { buildRedFleetShowcase } from "./red-fleet-showcase";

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
    expect(view.deploymentSankey.links01.length).toBeGreaterThan(0);
  });
});