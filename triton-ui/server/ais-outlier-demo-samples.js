/**
 * Rich 24h Baltic AIS outlier events for Analysen showcase (sample / offline mode).
 * Mirrors Trino `vessel_outliers` outlier_type labels.
 */

function isoHoursAgo(h, min = 0) {
  const d = new Date();
  d.setUTCMinutes(d.getUTCMinutes() - h * 60 - min);
  return d.toISOString().replace(/\.\d{3}Z$/, "Z");
}

export function demoVesselOutlierRows() {
  const rows = [];
  let i = 0;
  const push = (evt) => {
    rows.push({
      mmsi: evt.mmsi,
      ship_name: evt.ship_name ?? null,
      event_timestamp: evt.event_timestamp ?? isoHoursAgo(20 - (i % 22)),
      latitude: evt.latitude,
      longitude: evt.longitude,
      speed: evt.speed,
      course: evt.course ?? 90,
      status: evt.status ?? "Under way using engine",
      outlier_type: evt.outlier_type,
      reason: evt.reason,
      severity_level: evt.severity_level ?? 55,
    });
    i += 1;
  };

  const loiteringVessels = [
    { mmsi: 211871008, name: "FV Kieler Bucht", lat: 54.55, lon: 10.207, speed: 7.0 },
    { mmsi: 211871007, name: "FV Holsteiner Hecht", lat: 54.45, lon: 10.3, speed: 7.0 },
    { mmsi: 211871009, name: "FV Wismarer Hering", lat: 54.141, lon: 11.172, speed: 6.9 },
    { mmsi: 211871010, name: "FV Poeler Garn", lat: 54.142, lon: 11.17, speed: 5.1 },
    { mmsi: 211871017, name: "FV Vorpommern", lat: 54.205, lon: 13.488, speed: 4.5 },
    { mmsi: 211871020, name: "FV Arkonasee", lat: 54.526, lon: 13.666, speed: 6.0 },
    { mmsi: 123456039, name: "Neptunes Grace", lat: 54.567, lon: 18.41, speed: 6.5 },
    { mmsi: 123456045, name: "Marine Express", lat: 54.484, lon: 18.646, speed: 6.6 },
  ];
  for (const v of loiteringVessels) {
    for (let k = 0; k < 2; k += 1) {
      push({
        mmsi: v.mmsi,
        ship_name: v.name,
        latitude: v.lat + k * 0.002,
        longitude: v.lon + k * 0.001,
        speed: v.speed,
        status: k ? "Moored" : "Engaged in fishing",
        outlier_type: "Loitering",
        reason: `Prolonged dwell in quadkey tile (${216 + k * 8} min, max SOG ${v.speed.toFixed(1)} kn)`,
        severity_level: 48 + k * 4,
        event_timestamp: isoHoursAgo(8, k * 12),
      });
    }
  }
  for (let j = 0; j < 5; j += 1) {
    push({
      mmsi: 211871099,
      ship_name: "FV Demo Drift",
      latitude: 54.3 + j * 0.01,
      longitude: 11.5,
      speed: 2.1,
      outlier_type: "Loitering",
      reason: "Fishing drift pattern — low SOG in single tile",
      severity_level: 42,
    });
  }

  const starMmsi = 123456032;
  const starSlots = [
    [14.03, 54.12, 17.92, 50.9],
    [14.12, 54.18, 17.98, 51.8],
    [14.22, 54.24, 18.05, 52.4],
    [14.35, 54.31, 18.12, 53.1],
    [14.48, 54.38, 18.22, 53.5],
  ];
  for (const [hm, lat, lon, sog] of starSlots) {
    const h = 14 + (hm % 1) * 0.6;
    const mins = Math.floor((hm % 1) * 60);
    push({
      mmsi: starMmsi,
      ship_name: "Star Chaser",
      latitude: lat,
      longitude: lon,
      speed: sog,
      outlier_type: "Misreported Status",
      reason: `SOG ${sog} kn exceeds vessel class P99 baseline (18.2 kn) — status Under way using engine`,
      severity_level: sog >= 53 ? 95 : 88,
      event_timestamp: isoHoursAgo(1, 60 - mins),
    });
  }
  for (let s = 0; s < 128; s += 1) {
    push({
      mmsi: starMmsi,
      ship_name: "Star Chaser",
      latitude: 54.2 + (s % 10) * 0.02,
      longitude: 18.0 + s * 0.008,
      speed: 50.5 + (s % 5) * 0.2,
      outlier_type: "Misreported Status",
      reason: "Extreme SOG (>40 kn) — likely spoofing or transponder malfunction",
      severity_level: 92,
      event_timestamp: isoHoursAgo(1, s % 45),
    });
  }

  const medSpeed = [
    { mmsi: 123456023, name: "Phoenix Rising", sog: 23.5, base: 16.7, lat: 55.1, lon: 16.2 },
    { mmsi: 123456024, name: "Golden Compass", sog: 23.8, base: 16.3, lat: 55.0, lon: 16.5 },
    { mmsi: 123456003, name: "North Star", sog: 22.6, base: 7.0, lat: 54.9, lon: 15.8 },
  ];
  for (const v of medSpeed) {
    for (let n = 0; n < 14; n += 1) {
      push({
        mmsi: v.mmsi,
        ship_name: v.name,
        latitude: v.lat,
        longitude: v.lon + n * 0.02,
        speed: v.sog,
        outlier_type: "Misreported Status",
        reason: `SOG ${v.sog} kn vs baseline P99 ${v.base} kn (+${(v.sog - v.base).toFixed(1)} kn)`,
        severity_level: 62,
        event_timestamp: isoHoursAgo(2, n * 3),
      });
    }
  }

  const pipelineVessels = [
    { mmsi: 123456003, name: "North Star", crossings: 4, sog: 22.0 },
    { mmsi: 123456023, name: "Phoenix Rising", crossings: 5, sog: 22.5 },
    { mmsi: 123456030, name: "Seafarer", crossings: 4, sog: 8.2 },
    { mmsi: 123456031, name: "Island Hopper", crossings: 3, sog: 6.4 },
  ];
  const pipeLat = 55.2;
  for (const v of pipelineVessels) {
    for (let c = 0; c < v.crossings; c += 1) {
      push({
        mmsi: v.mmsi,
        ship_name: v.name,
        latitude: pipeLat + c * 0.08,
        longitude: 14.5 + c * 0.35,
        speed: v.sog,
        outlier_type: c % 2 ? "Pipeline Korridor Crossing" : "Pipeline Korridor Loitering",
        reason:
          c % 3 === 0
            ? `Nord Stream 1 corridor crossing #${c + 1}`
            : c % 3 === 1
              ? `Nord Stream 2 corridor — crossing #${c + 1}`
              : `Offshore power cable (BSH/CONTIS) segment — crossing #${c + 1}`,
        severity_level: c >= 3 ? 72 : 58,
        event_timestamp: isoHoursAgo(3, c * 8),
      });
    }
  }
  for (let p = 0; p < 40; p += 1) {
    push({
      mmsi: 123456088,
      ship_name: "Kattegat Navigator",
      latitude: 55.4 + (p % 5) * 0.05,
      longitude: 13.8 + p * 0.04,
      speed: 11 + (p % 4),
      outlier_type: "Pipeline Korridor Crossing",
      reason: "Nord Stream 2 corridor — multiple crossings",
      severity_level: p % 7 === 0 ? 70 : 55,
    });
  }

  const stsAnchors = [
    { lat: 54.52, lon: 13.66, label: "Arkona / Sassnitz" },
    { lat: 54.52, lon: 18.54, label: "Gulf of Gdansk" },
  ];
  const stsNames = [
    "Scandi Hauler 0123",
    "Maersk Star 0219",
    "Elbe Spirit 0699",
    "Voyages Glory",
    "FV Arkonasee",
    "Poseidon Pride",
  ];
  let sts = 0;
  for (const anchor of stsAnchors) {
    for (let v = 0; v < 6; v += 1) {
      const mmsi = 123456040 + sts;
      const distM = 80 + v * 70;
      for (let e = 0; e < 12; e += 1) {
        push({
          mmsi,
          ship_name: stsNames[v % stsNames.length],
          latitude: anchor.lat + Math.sin(v) * 0.04,
          longitude: anchor.lon + Math.cos(v) * 0.05,
          speed: 2.5 + (e % 3) * 0.4,
          status: "Moored",
          outlier_type: "Rendezvous",
          reason: `STS candidate: ${distM} m from partner MMSI, SOG < 4 kn (${anchor.label})`,
          severity_level: distM < 120 ? 78 : 58,
          event_timestamp: isoHoursAgo(0, 45 - e),
        });
        sts += 1;
      }
    }
  }

  for (let m = 0; m < 18; m += 1) {
    push({
      mmsi: 273445566 + m,
      latitude: 55.0 + (m % 6) * 0.1,
      longitude: 17.0 + m * 0.08,
      speed: 14 + (m % 5),
      outlier_type: "Inconsistent Maneuvering",
      reason: "Course / SOG inconsistency vs tile baseline",
      severity_level: 52,
      event_timestamp: isoHoursAgo(10 + (m % 12)),
    });
  }

  push({
    mmsi: 273445566,
    ship_name: "Sample Teleport",
    latitude: 55.38,
    longitude: 18.79,
    speed: 22.1,
    outlier_type: "MMSI Teleportation",
    reason: "Implied hop speed 89 kn over 1.2 nm in 3.0 min",
    severity_level: 80,
    event_timestamp: isoHoursAgo(6),
  });

  return rows;
}