/**
 * Demo sanctioned fleet (46 MMSI) + AIS destination history for Analysen showcase (offline).
 */

const PORT_WEIGHTS = [
  ["Ventspils", 220],
  ["Liepāja", 145],
  ["Bolderāja", 98],
  ["Helsinki", 85],
  ["Rostock", 65],
  ["Primorsk", 58],
  ["Gdynia", 48],
  ["Sassnitz", 32],
  ["Turku", 28],
  ["St. Petersburg", 22],
  ["Gdańsk", 18],
  ["Ustka", 14],
  ["Paldiski", 11],
  ["Stralsund", 9],
  ["Nynäshamn", 7],
  ["Mariehamn", 5],
];

const ROUTE_LEGS = [
  ["Turku", "Mariehamn", 9],
  ["Sassnitz", "Rostock", 8],
  ["Tallinn", "Helsinki", 7],
  ["Helsinki", "Tallinn", 6],
  ["Mariehamn", "Turku", 5],
  ["St. Petersburg", "Helsinki", 5],
  ["Liepāja", "Helsinki", 4],
  ["Helsinki", "Ustka", 4],
  ["Ustka", "Helsinki", 4],
  ["Rostock", "Sassnitz", 3],
];

const RU_VESSELS = [
  "Andromeda Star",
  "Audax",
  "Beks Aqua",
  "Canis Power",
  "Enisey",
  "Galian 2",
  "Hana",
  "Hebe",
  "Hunter Star",
  "Kaliningrad",
  "Kemerovo",
  "Koryak FSU",
  "Krasnoyarsk",
  "Krymsk",
  "Lady R",
  "M/V Angara",
  "M/V Maria",
  "Maia-1",
  "NS Lotus",
  "NS Spirit",
  "NS Stream",
  "Pugnax",
  "Robon",
  "Saam FSU",
  "SCF Amur",
];

const LR_VESSELS = [
  "ARISTO",
  "BALAZS",
  "HAI II",
  "HS ARGE",
  "HS Atlantica",
  "HS Buraq",
  "HS Esberg",
  "HS Everett",
  "HS Glory",
  "HS Legend",
  "HS Star",
  "LA Pride",
  "Mona",
  "Nellis",
  "Osperous",
  "Peria",
  "Sara II",
  "Sensus",
  "Uze",
  "Vela Rain",
  "Aurora Tide",
];

function mmsiFor(idx) {
  return 123456000 + idx;
}

export function demoSanctionsList() {
  const rows = [];
  let idx = 1;
  for (const name of RU_VESSELS) {
    const isFsu = name.includes("FSU");
    rows.push({
      Name: name,
      MMSI: mmsiFor(idx),
      IMO: 9400000 + idx,
      Type: isFsu
        ? "Floating Storage Unit"
        : name.includes("Angara") || name.includes("Maria") || name === "Lady R"
          ? "Defense Cargo"
          : "Crude Oil Tanker",
      Flag: "Russia",
      Sanction_Reason: "EU Annex XIII / Article 4x — irregular shipping practices",
      Linked_To: "EU",
    });
    idx += 1;
  }
  for (const name of LR_VESSELS) {
    const active = ["ARISTO", "BALAZS", "HAI II", "HS ARGE"].includes(name);
    let type = "Crude Oil Tanker";
    if (name === "ARISTO" || name === "BALAZS") type = "Chemical/Products Tanker";
    if (name === "HS Buraq" || name === "HS Esberg" || name === "Sensus") type = "Products Tanker";
    rows.push({
      Name: name,
      MMSI: mmsiFor(idx),
      IMO: 9500000 + idx,
      Type: type,
      Flag: "Liberia",
      Sanction_Reason: "Blocked under OFAC E.O. 14024 (Hennesea Holdings network)",
      Linked_To: "Hennesea Holdings Limited",
    });
    idx += 1;
  }
  return rows;
}

export function demoSanctionedDestHistory() {
  const sanctions = demoSanctionsList();
  const rows = [];
  let mmsiIdx = 0;
  for (const sv of sanctions) {
    mmsiIdx += 1;
    const mmsi = sv.MMSI;
    for (const [port, weight] of PORT_WEIGHTS) {
      const n = Math.max(1, Math.floor(weight / 46));
      for (let i = 0; i < n; i += 1) {
        rows.push({ mmsi, destination: port });
      }
    }
    if (mmsiIdx <= 4) {
      for (let i = 0; i < 12; i += 1) {
        rows.push({ mmsi, destination: PORT_WEIGHTS[mmsiIdx % 4][0] });
      }
    }
  }
  for (const [prev, next, count] of ROUTE_LEGS) {
    for (let i = 0; i < count; i += 1) {
      const mmsi = mmsiFor(1 + (i % 46));
      rows.push({ mmsi, destination: next, _prev: prev });
    }
  }
  return rows;
}

/** Positions for active AIS reporting demo vessels. */
export function demoSanctionedAisPositions() {
  const now = new Date().toISOString().replace(/\.\d{3}Z$/, "Z");
  return [
    {
      mmsi: mmsiFor(RU_VESSELS.length + 1),
      ship_name: "ARISTO",
      vessel_type: "Chemical/Products Tanker",
      flag: "Liberia",
      latitude: 57.38,
      longitude: 21.52,
      speed: 11.2,
      course: 180,
      event_timestamp: now,
      status: "Under way using engine",
      destination: "Ventspils",
      sanctioned: true,
    },
    {
      mmsi: mmsiFor(RU_VESSELS.length + 2),
      ship_name: "BALAZS",
      vessel_type: "Chemical/Products Tanker",
      flag: "Liberia",
      latitude: 57.05,
      longitude: 24.05,
      speed: 9.4,
      course: 95,
      event_timestamp: now,
      status: "Under way using engine",
      destination: "Bolderāja",
      sanctioned: true,
    },
    {
      mmsi: mmsiFor(RU_VESSELS.length + 3),
      ship_name: "HAI II",
      vessel_type: "Crude Oil Tanker",
      flag: "Liberia",
      latitude: 59.9,
      longitude: 24.9,
      speed: 10.1,
      course: 220,
      event_timestamp: now,
      status: "Under way using engine",
      destination: "Helsinki",
      sanctioned: true,
    },
    {
      mmsi: mmsiFor(RU_VESSELS.length + 4),
      ship_name: "HS ARGE",
      vessel_type: "Crude Oil Tanker",
      flag: "Liberia",
      latitude: 56.52,
      longitude: 21.0,
      speed: 8.8,
      course: 160,
      event_timestamp: now,
      status: "Under way using engine",
      destination: "Liepāja",
      sanctioned: true,
    },
  ];
}

export { PORT_WEIGHTS, ROUTE_LEGS };