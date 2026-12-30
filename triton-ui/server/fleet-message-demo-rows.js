/**
 * Rich Blue Fleet message stream for Analysen visuals (offline / fallback).
 * Mirrors STANAG-style traffic mix shown in design mockups.
 */
const BASE = Date.UTC(2026, 11, 30, 12, 42, 0);

function row(i, partial) {
  const minute = partial.minute ?? i * 2;
  const ts = new Date(BASE + minute * 60_000).toISOString();
  const hh = String(12 + Math.floor((42 + minute) / 60)).padStart(2, "0");
  const mm = String((42 + minute) % 60).padStart(2, "0");
  return {
    message_timestamp: ts,
    message_dtg: `30${hh}${mm}ZDEC26`,
    ...partial,
  };
}

/** @type {Record<string, unknown>[]} */
export const fleetMessageDemoRows = [
  row(0, { unit_name: "A516 Donau", unit_class: "Versorgungsschiffe/Tender", message_id: "m1", message_from: "A516 Donau", message_to: "FGS Berlin", message_subject: "RENDEZVOUS (LOGREQ RV)" }),
  row(1, { unit_name: "FGS Homburg", unit_class: "Minenabwehreinheiten", message_id: "m2", message_from: "FGS Homburg", message_to: "FGS Dillingen", message_subject: "RENDEZVOUS (LOGREQ RV)" }),
  row(2, { unit_name: "U-32", unit_class: "U-Boote", message_id: "m3", message_from: "U-32", message_to: "U-31", message_subject: "PICTURE EXCHANGE (INTSNO)" }),
  row(3, { unit_name: "FGS Magdeburg", unit_class: "Korvetten", message_id: "m4", message_from: "FGS Magdeburg", message_to: "MARITIME OPERATIONS CENTRE", message_subject: "SITUATION REPORT (SITREP)" }),
  row(4, { unit_name: "FGS Sachsen", unit_class: "Fregatten", message_id: "m5", message_from: "FGS Sachsen", message_to: "FGS Berlin", message_subject: "RENDEZVOUS (LOGREQ RV)" }),
  row(5, { unit_name: "FGS Berlin", unit_class: "Fregatten", message_id: "m6", message_from: "FGS Berlin", message_to: "NETWORK OPERATIONS CENTRE", message_subject: "CONTACT REPORT (SPOT)" }),
  row(6, { unit_name: "A515 Main", unit_class: "Versorgungsschiffe/Tender", message_id: "m7", message_from: "A515 Main", message_to: "FGS Braunschweig", message_subject: "RENDEZVOUS (LOGREQ RV)" }),
  row(7, { unit_name: "U-31", unit_class: "U-Boote", message_id: "m8", message_from: "U-31", message_to: "U-32", message_subject: "PICTURE EXCHANGE (INTSNO)" }),
  row(8, { unit_name: "FGS Braunschweig", unit_class: "Korvetten", message_id: "m9", message_from: "FGS Braunschweig", message_to: "LOGISTICS COORDINATION CELL", message_subject: "POSITION REPORT (POSREP)" }),
  row(9, { unit_name: "FGS Brandenburg", unit_class: "Fregatten", message_id: "m10", message_from: "FGS Brandenburg", message_to: "MEDICAL COORDINATION CELL", message_subject: "MEDICAL REPORT (MEDREP)" }),
  row(10, { unit_name: "FGS Fulda", unit_class: "Minenabwehreinheiten", message_id: "m11", message_from: "FGS Fulda", message_to: "FGS Homburg", message_subject: "RENDEZVOUS (LOGREQ RV)" }),
  row(11, { unit_name: "FGS Dillingen", unit_class: "Minenabwehreinheiten", message_id: "m12", message_from: "FGS Dillingen", message_to: "FGS Fulda", message_subject: "RENDEZVOUS (LOGREQ RV)" }),
  row(12, { unit_name: "FGS Schleswig-Holstein", unit_class: "Fregatten", message_id: "m13", message_from: "FGS Schleswig-Holstein", message_to: "TASK FORCE HQ BALTIC", message_subject: "SITUATION REPORT (SITREP)" }),
  row(13, { unit_name: "U-32", unit_class: "U-Boote", message_id: "m14", message_from: "U-32", message_to: "STRIKING FORCE HQ SNMG1", message_subject: "POSITION REPORT (POSREP)" }),
  row(14, { unit_name: "A516 Donau", unit_class: "Versorgungsschiffe/Tender", message_id: "m15", message_from: "A516 Donau", message_to: "A515 Main", message_subject: "RENDEZVOUS (LOGREQ RV)", minute: 18 }),
  row(15, { unit_name: "FGS Homburg", unit_class: "Minenabwehreinheiten", message_id: "m16", message_from: "FGS Homburg", message_to: "MARITIME OPERATIONS CENTRE", message_subject: "CONTACT REPORT (SPOT)", minute: 20 }),
  row(16, { unit_name: "FGS Magdeburg", unit_class: "Korvetten", message_id: "m17", message_from: "FGS Magdeburg", message_to: "FGS Braunschweig", message_subject: "RENDEZVOUS (LOGREQ RV)", minute: 22 }),
  row(17, { unit_name: "FGS Sachsen", unit_class: "Fregatten", message_id: "m18", message_from: "FGS Sachsen", message_to: "FGS Schleswig-Holstein", message_subject: "PICTURE EXCHANGE (INTSNO)", minute: 24 }),
  row(18, { unit_name: "FGS Berlin", unit_class: "Fregatten", message_id: "m19", message_from: "FGS Berlin", message_to: "NETWORK OPERATIONS CENTRE", message_subject: "SITUATION REPORT (SITREP)", minute: 26 }),
  row(19, { unit_name: "U-31", unit_class: "U-Boote", message_id: "m20", message_from: "U-31", message_to: "U-32", message_subject: "PICTURE EXCHANGE (INTSNO)", minute: 28 }),
  row(20, { unit_name: "A515 Main", unit_class: "Versorgungsschiffe/Tender", message_id: "m21", message_from: "A515 Main", message_to: "A516 Donau", message_subject: "RENDEZVOUS (LOGREQ RV)", minute: 30 }),
  row(21, { unit_name: "FGS Brandenburg", unit_class: "Fregatten", message_id: "m22", message_from: "FGS Brandenburg", message_to: "MEDICAL COORDINATION CELL", message_subject: "MEDICAL REPORT (MEDREP)", minute: 32 }),
  row(22, { unit_name: "FGS Fulda", unit_class: "Minenabwehreinheiten", message_id: "m23", message_from: "FGS Fulda", message_to: "FGS Dillingen", message_subject: "RENDEZVOUS (LOGREQ RV)", minute: 34 }),
  row(23, { unit_name: "FGS Dillingen", unit_class: "Minenabwehreinheiten", message_id: "m24", message_from: "FGS Dillingen", message_to: "FGS Homburg", message_subject: "RENDEZVOUS (LOGREQ RV)", minute: 36 }),
  row(24, { unit_name: "FGS Braunschweig", unit_class: "Korvetten", message_id: "m25", message_from: "FGS Braunschweig", message_to: "LOGISTICS COORDINATION CELL", message_subject: "POSITION REPORT (POSREP)", minute: 38 }),
  row(25, { unit_name: "FGS Schleswig-Holstein", unit_class: "Fregatten", message_id: "m26", message_from: "FGS Schleswig-Holstein", message_to: "TASK FORCE HQ BALTIC", message_subject: "SITUATION REPORT (SITREP)", minute: 40 }),
  row(26, { unit_name: "U-32", unit_class: "U-Boote", message_id: "m27", message_from: "U-32", message_to: "FGS Berlin", message_subject: "PICTURE EXCHANGE (INTSNO)", minute: 42 }),
  row(27, { unit_name: "FGS Magdeburg", unit_class: "Korvetten", message_id: "m28", message_from: "FGS Magdeburg", message_to: "STRIKING FORCE HQ SNMG1", message_subject: "CONTACT REPORT (SPOT)", minute: 44 }),
  row(28, { unit_name: "A516 Donau", unit_class: "Versorgungsschiffe/Tender", message_id: "m29", message_from: "A516 Donau", message_to: "FGS Sachsen", message_subject: "RENDEZVOUS (LOGREQ RV)", minute: 46 }),
  row(29, { unit_name: "FGS Homburg", unit_class: "Minenabwehreinheiten", message_id: "m30", message_from: "FGS Homburg", message_to: "MARITIME OPERATIONS CENTRE", message_subject: "CONTACT REPORT (SPOT)", minute: 48 }),
  row(30, { unit_name: "FGS Berlin", unit_class: "Fregatten", message_id: "m31", message_from: "FGS Berlin", message_to: "FGS Brandenburg", message_subject: "RENDEZVOUS (LOGREQ RV)", minute: 50 }),
  row(31, { unit_name: "U-31", unit_class: "U-Boote", message_id: "m32", message_from: "U-31", message_to: "NETWORK OPERATIONS CENTRE", message_subject: "POSITION REPORT (POSREP)", minute: 52 }),
  row(32, { unit_name: "FGS Sachsen", unit_class: "Fregatten", message_id: "m33", message_from: "FGS Sachsen", message_to: "MEDICAL COORDINATION CELL", message_subject: "MEDICAL REPORT (MEDREP)", minute: 54 }),
  row(33, { unit_name: "FGS Fulda", unit_class: "Minenabwehreinheiten", message_id: "m34", message_from: "FGS Fulda", message_to: "FGS Dillingen", message_subject: "RENDEZVOUS (LOGREQ RV)", minute: 56 }),
  row(34, { unit_name: "A515 Main", unit_class: "Versorgungsschiffe/Tender", message_id: "m35", message_from: "A515 Main", message_to: "FGS Magdeburg", message_subject: "RENDEZVOUS (LOGREQ RV)", minute: 58 }),
  row(35, { unit_name: "FGS Dillingen", unit_class: "Minenabwehreinheiten", message_id: "m36", message_from: "FGS Dillingen", message_to: "FGS Fulda", message_subject: "RENDEZVOUS (LOGREQ RV)", minute: 60 }),
  row(36, { unit_name: "FGS Braunschweig", unit_class: "Korvetten", message_id: "m37", message_from: "FGS Braunschweig", message_to: "FGS Magdeburg", message_subject: "PICTURE EXCHANGE (INTSNO)", minute: 64 }),
  row(37, { unit_name: "FGS Brandenburg", unit_class: "Fregatten", message_id: "m38", message_from: "FGS Brandenburg", message_to: "MARITIME OPERATIONS CENTRE", message_subject: "SOCINT REPORT (INTREP)", minute: 68 }),
  row(38, { unit_name: "U-32", unit_class: "U-Boote", message_id: "m39", message_from: "U-32", message_to: "U-31", message_subject: "PICTURE EXCHANGE (INTSNO)", minute: 76 }),
  row(39, { unit_name: "FGS Rhein", unit_class: "Sonstige", message_id: "m40", message_from: "FGS Rhein", message_to: "NETWORK OPERATIONS CENTRE", message_subject: "SOCINT REPORT (INTREP)", minute: 82 }),
];