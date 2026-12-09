/**
 * Ontology-driven dynamic Trino SQL (templates + slots), aligned with queries.js / business rules.
 */

import { buildAisLatestSnapshotCte, PREDEFINED } from "./queries.js";
import { validateReadOnlySql } from "./sql-validator.js";
import {
  GERMAN_NAVAL_UNIT_NAME_HINTS,
  HARBOUR_NAME_HINTS,
  loadOntologyBundle,
} from "./agent-ttyd-ontology-config.js";

function norm(s) {
  return String(s ?? "")
    .toLowerCase()
    .normalize("NFKD")
    .replace(/\p{M}/gu, "");
}

export function extractNavalUnitSearchTerm(text) {
  const hay = norm(text);
  for (const token of GERMAN_NAVAL_UNIT_NAME_HINTS) {
    if (hay.includes(norm(token))) return token.replace("wurttemberg", "württemberg");
  }
  const afterClass = hay.match(/\b(?:fregatte|korvette|zerstorer|zerstörer)\s+(?:der\s+)?([a-z0-9äöüß\-]+)/);
  if (afterClass?.[1] && afterClass[1].length > 2) return afterClass[1];
  const afterFgs = hay.match(/\bfgs\s+([a-z0-9äöüß\-]+)/);
  if (afterFgs?.[1]) return afterFgs[1];
  return null;
}

/** Parse harbour, radius, aggregate, vessel segment from NL. */
export function parseQuerySlots(text, thresholds = {}) {
  const hay = norm(text);
  const navalContext =
    /\bfregatte\b|\bkorvette\b|\bfgs\b|\bzerstorer\b|\bzerstörer\b|\beinheit\b|\bmarineeinheit\b/.test(
      hay,
    ) ||
    /\bgerman_navy_fleet\b|\bnavalunit\b/.test(hay) ||
    /\bmarine\b|\bnaval\b|\bdeutsche\s+marine\b|\bdeutschen\s+marine\b/.test(hay);
  const positionCue = /\bwo\b.*\bbefindet\b|\bbefindet\s+sich\b|\bposition\b|\bstandort\b|\bwhere\s+is\b|\blocation\b/.test(
    hay,
  );
  const unitPositionQuery =
    positionCue && (navalContext || Boolean(extractNavalUnitSearchTerm(text)));

  const slots = {
    harbour_name: null,
    radius_m: thresholds.proximity_harbour_lagebild_ais_m ?? 30000,
    output: "list",
    vessel_segment: "any",
    vessel_type_like: null,
    require_ship_name: false,
    naval_unit_query: navalContext || Boolean(extractNavalUnitSearchTerm(text)),
    unit_position_query: unitPositionQuery,
    unit_search: extractNavalUnitSearchTerm(text),
    lagebild: /\blagebild\b|\bsituation\s*picture\b/.test(hay),
    gps_jamming: /\bgps\b|\bjamming\b|\bew\b|\bnic\b/.test(hay),
    area_violation:
      /\barea\b|\bbornholm\b|\bviolation\b|\beintritt\b|\bverletz|\buberwachungsgebiet|\bbeobachtungsgebiet|\bobservation\s*area|\bsurveillance\s*area/.test(
        hay,
      ),
    surveillance_areas_only:
      /\buberwachungsgebiet|\bbeobachtungsgebiet/.test(hay) &&
      !/\bverletz|\bviolation|\beintritt\b/.test(hay),
    lookback_hours: null,
    sanctioned: /\bsanction\b|\bsanktion/.test(hay),
  };

  const skipHarbour = slots.naval_unit_query || slots.unit_position_query;
  if (skipHarbour) return slots;

  for (const h of HARBOUR_NAME_HINTS) {
    if (hay.includes(norm(h.name)) || h.aliases.some((a) => hay.includes(norm(a)))) {
      slots.harbour_name = h.name;
      break;
    }
  }

  const km = hay.match(/(\d+(?:[.,]\d+)?)\s*(?:km|kilometer)/);
  if (km) slots.radius_m = Math.round(parseFloat(km[1].replace(",", ".")) * 1000);
  const mOnly = hay.match(/(\d{4,6})\s*m(?:eter)?\b/);
  if (mOnly && !km) slots.radius_m = Number(mOnly[1]);

  if (/\banzahl\b|\bcount\b|\bwie viele\b|\bhow many\b/.test(hay)) slots.output = "count";

  const hours = hay.match(/(\d+)\s*(?:stunden|hours|h)\b/);
  if (/\b(letzte[n]?\s+)?24\s*(?:stunden|hours|h)\b/.test(hay)) slots.lookback_hours = 24;
  else if (hours) slots.lookback_hours = Number(hours[1]);

  const typeLike = [];
  if (
    /\bcontainerschiff|\bcontainer[-\s]?schiff|\bcontainership|\bcontainer\b/.test(hay) &&
    !/\bcontainer\s*terminal/.test(hay)
  ) {
    typeLike.push("%container%");
  }
  if (/\btanker|\boltanker|\boeltanker|\bchemikalientanker|\bchemical\s+tanker/.test(hay)) {
    typeLike.push("%tanker%");
  }
  if (/\bro-?ro\b|\broro\b/.test(hay)) typeLike.push("%ro-ro%", "%roro%");
  if (/\bbulk\b|\bbulker|\bbulk\s*carrier/.test(hay)) typeLike.push("%bulk%");
  if (/\bgeneral\s+cargo\b|\bgeneral\s+freight/.test(hay)) typeLike.push("%general cargo%");
  if (typeLike.length) slots.vessel_type_like = [...new Set(typeLike)];

  if (/\bvollem?\s+namen\b|\bvollständig|\bfull\s+name\b|\bmit\s+namen\b/.test(hay)) {
    slots.require_ship_name = true;
  }

  if (!slots.vessel_type_like) {
    if (/\bzivil|\bcivilian\b|\bmerchant\b|\bhandel/.test(hay)) slots.vessel_segment = "civilian";
    else if (/\bfish|\bfisch/.test(hay)) slots.vessel_segment = "fishing";
    else if (/\bnaval\b|\bmarine\b|\bkriegs/.test(hay)) slots.vessel_segment = "naval";
  }

  return slots;
}

function vesselSegmentSql(segment, alias = "s") {
  const vt = `lower(coalesce(${alias}.vessel_type, ''))`;
  if (segment === "fishing") return `AND ${vt} LIKE '%fish%'`;
  if (segment === "naval") {
    return `AND (${vt} LIKE '%naval%' OR ${vt} LIKE '%military%' OR ${vt} LIKE '%warship%')`;
  }
  if (segment === "civilian") {
    return `AND ${vt} NOT LIKE '%naval%'
        AND ${vt} NOT LIKE '%military%'
        AND ${vt} NOT LIKE '%fish%'
        AND ${vt} NOT LIKE '%warship%'`;
  }
  return "";
}

function buildVesselFilterSql(slots, alias = "s") {
  const clauses = [];
  const vt = `lower(coalesce(${alias}.vessel_type, ''))`;

  if (slots.vessel_type_like?.length) {
    const likes = slots.vessel_type_like
      .map((p) => `${vt} LIKE '${String(p).replace(/'/g, "''")}'`)
      .join(" OR ");
    clauses.push(`(${likes})`);
  } else {
    const seg = vesselSegmentSql(slots.vessel_segment, alias);
    if (seg) clauses.push(seg.replace(/^\s*AND\s+/i, ""));
  }

  if (slots.require_ship_name) {
    clauses.push(
      `${alias}.ship_name IS NOT NULL AND length(trim(${alias}.ship_name)) >= 3`,
    );
  }

  if (!clauses.length) return "";
  return `AND ${clauses.join(" AND ")}`;
}

export function enrichMappingPlan(basePlan, classIds, slots, bundle) {
  const joins = [];
  const filters = [];
  const tables = new Set(basePlan?.tables || []);
  const views = new Set(basePlan?.views || []);

  const classSet = new Set(classIds || []);
  const { rulesYaml, r2rml } = bundle;

  if (classSet.has("NavalUnit") || slots.naval_unit_query || slots.unit_search) {
    tables.add("german_navy_fleet");
    tables.add("marine_vessel_status");
    tables.add("ais_events_ice");
    joins.push({
      id: "navalUnitLatestStatus",
      from: "german_navy_fleet",
      to: "marine_vessel_status",
      on: "mmsi",
      source: "queries.js:germanFleetPositions",
    });
    joins.push({
      id: "navalUnitLatestAis",
      from: "german_navy_fleet",
      to: "ais_events_ice",
      on: "mmsi",
      source: "defense_business_rules position_rule",
    });
  }
  if (classSet.has("MaritimePlatform") || classSet.has("AISTrackReport")) {
    tables.add("ships");
    tables.add("ais_events_ice");
    joins.push({
      id: "hasLatestTrack",
      from: "MaritimePlatform/ships",
      to: "AISTrackReport/ais_events_ice",
      on: "mmsi",
      source: "defense_business_rules.yaml",
    });
  }
  if (classSet.has("PortFacility") || slots.harbour_name) {
    tables.add("baltic_sea_harbours");
  }
  if (classSet.has("SituationPictureEntry") || slots.lagebild) {
    views.add("lagebild");
    filters.push({ key: "lagebild_lookback_hours", value: bundle.thresholds.lagebild_lookback_hours ?? 24 });
  }
  if (classSet.has("GPSElectronicWarfareIndicator") || slots.gps_jamming) {
    tables.add("gps_jammer_events");
    filters.push({
      key: "gps_jamming_nic_threshold",
      value: bundle.thresholds.gps_jamming_nic_threshold ?? 5,
    });
  }
  if (classSet.has("AreaViolationEvent") || slots.area_violation) {
    views.add("area_violation");
    tables.add("observation_areas");
    joins.push({
      id: "violatesArea",
      from: "area_violation",
      to: "observation_areas",
      on: "area_id",
      source: "defense_business_rules.yaml",
    });
    const lookbackH =
      slots.lookback_hours ??
      (bundle.thresholds.area_violation_lookback_days
        ? bundle.thresholds.area_violation_lookback_days * 24
        : 168);
    filters.push({ key: "area_violation_lookback_hours", value: lookbackH });
  }
  if (classSet.has("SurveillanceArea") && slots.surveillance_areas_only) {
    tables.add("observation_areas");
  }
  if (classSet.has("SanctionedMaritimePlatform") || slots.sanctioned) {
    tables.add("sanctioned_vessels");
    tables.add("ais_events_ice");
    joins.push({
      id: "hasSanctionListing",
      from: "sanctioned_vessels",
      to: "ais_events_ice",
      on: "mmsi",
      source: "defense_business_rules.yaml",
    });
  }

  for (const fk of r2rml.foreign_keys || []) {
    if (tables.has(fk.source_table) && tables.has(fk.target_table)) {
      joins.push({
        id: fk.edge_type || "foreign_key",
        from: fk.source_table,
        to: fk.target_table,
        on: `${fk.source_column}=${fk.target_column}`,
        source: "defense_r2rml_db_mapping.yaml",
      });
    }
  }

  if (slots.harbour_name) {
    filters.push({ key: "harbour_name", value: slots.harbour_name });
    filters.push({ key: "radius_m", value: slots.radius_m });
  }
  if (slots.vessel_segment !== "any") {
    filters.push({ key: "vessel_segment", value: slots.vessel_segment });
  }
  if (slots.vessel_type_like?.length) {
    filters.push({ key: "vessel_type_like", value: slots.vessel_type_like });
  }
  if (slots.require_ship_name) {
    filters.push({ key: "require_ship_name", value: true });
  }
  if (slots.unit_search) {
    filters.push({ key: "unit_search", value: slots.unit_search });
  }
  if (slots.output === "count") {
    filters.push({ key: "aggregate", value: "count_distinct_mmsi" });
  }

  return {
    ...basePlan,
    schema: "triton-mapping-plan/2",
    joins,
    filters,
    threshold_keys: filters.filter((f) => f.key.includes("threshold") || f.key.endsWith("_hours") || f.key.endsWith("_days")).map((f) => f.key),
    spatial: slots.harbour_name
      ? { relation: "near_port", harbour_name: slots.harbour_name, radius_m: slots.radius_m }
      : null,
    tables: [...tables],
    views: [...views],
    sql_mode: "dynamic_ontology",
    business_rule_joins: Object.keys(rulesYaml.object_property_joins || {}),
  };
}

function composeHarbourProximitySql(slots) {
  const harbour = slots.harbour_name;
  if (!harbour) return { ok: false, error: "harbour_name required" };
  const radius = Number(slots.radius_m) || 30000;
  const segSql = buildVesselFilterSql(slots);
  const harbourLit = harbour.replace(/'/g, "''");

  if (slots.output === "count") {
    const sql = `
      WITH port AS (
        SELECT latitude, longitude FROM defense.baltic_sea_harbours WHERE name = '${harbourLit}' LIMIT 1
      ),
      latest AS (
        SELECT a.mmsi, a.latitude, a.longitude,
          row_number() OVER (PARTITION BY a.mmsi ORDER BY coalesce(
            try(from_iso8601_timestamp(replace(a.event_timestamp, ' ', 'T'))),
            try_cast(a.event_timestamp AS timestamp)
          ) DESC) AS rn
        FROM defense.ais_events_ice a
        WHERE a.latitude IS NOT NULL
      )
      SELECT COUNT(DISTINCT l.mmsi) AS ship_count,
        '${harbourLit}' AS harbour_name,
        ${radius} AS radius_m,
        '${slots.vessel_segment}' AS vessel_segment
      FROM latest l
      JOIN defense.ships s ON l.mmsi = s.mmsi
      CROSS JOIN port p
      WHERE l.rn = 1
        ${segSql}
        AND great_circle_distance(l.latitude, l.longitude, p.latitude, p.longitude) * 1000 <= ${radius}
    `;
    return { ok: true, template_id: "dynamic_harbour_proximity_count", sql: sql.trim() };
  }

  const sql = `
      WITH port AS (
        SELECT latitude, longitude FROM defense.baltic_sea_harbours WHERE name = '${harbourLit}' LIMIT 1
      ),
      latest AS (
        SELECT a.mmsi, a.latitude, a.longitude, a.event_timestamp,
          row_number() OVER (PARTITION BY a.mmsi ORDER BY coalesce(
            try(from_iso8601_timestamp(replace(a.event_timestamp, ' ', 'T'))),
            try_cast(a.event_timestamp AS timestamp)
          ) DESC) AS rn
        FROM defense.ais_events_ice a
        WHERE a.latitude IS NOT NULL
      )
      SELECT s.ship_name, s.vessel_type, l.mmsi, l.latitude, l.longitude,
        great_circle_distance(l.latitude, l.longitude, p.latitude, p.longitude) * 1000 AS distance_m
      FROM latest l
      JOIN defense.ships s ON l.mmsi = s.mmsi
      CROSS JOIN port p
      WHERE l.rn = 1
        ${segSql}
        AND great_circle_distance(l.latitude, l.longitude, p.latitude, p.longitude) * 1000 <= ${radius}
      ORDER BY distance_m
      LIMIT 25
    `;
  return { ok: true, template_id: "dynamic_harbour_proximity_list", sql: sql.trim() };
}

function composeLagebildHarbourSql(slots, thresholds) {
  const harbour = slots.harbour_name;
  if (!harbour) return { ok: false, error: "harbour_name required for lagebild" };
  const hours = thresholds.lagebild_lookback_hours ?? 24;
  const harbourLit = harbour.replace(/'/g, "''");
  const sql = `
      SELECT Data_Source, harbour_name, event_time, latitude, longitude, description
      FROM defense.lagebild
      WHERE harbour_name = '${harbourLit}'
        AND event_time >= current_timestamp - interval '${hours}' hour
      ORDER BY event_time DESC
      LIMIT 40
    `;
  return { ok: true, template_id: "dynamic_lagebild_harbour", sql: sql.trim() };
}

function areaViolationEventTsExpr(alias = "av") {
  return `coalesce(
    try(from_iso8601_timestamp(replace(${alias}.event_timestamp, ' ', 'T'))),
    try_cast(${alias}.event_timestamp AS timestamp)
  )`;
}

function composeAreaViolationSql(slots, thresholds) {
  const hours =
    slots.lookback_hours ??
    (thresholds.area_violation_lookback_days
      ? thresholds.area_violation_lookback_days * 24
      : 168);
  const ts = areaViolationEventTsExpr("av");
  const sql = `
      SELECT
        oa.area_id,
        oa.area_type,
        oa.country,
        oa.tier,
        av.mmsi,
        av.transition,
        av.event_timestamp,
        ${ts} AS event_ts
      FROM defense.area_violation av
      JOIN defense.observation_areas oa ON av.area_id = oa.area_id
      WHERE ${ts} >= current_timestamp - interval '${hours}' hour
      ORDER BY ${ts} DESC
      LIMIT 50
    `;
  return { ok: true, template_id: "dynamic_area_violation_surveillance", sql: sql.trim() };
}

function composeObservationAreasSql() {
  const sql = `
      SELECT area_id, area_type, country, tier, source
      FROM defense.observation_areas
      WHERE coalesce(tier, 'A') = 'A'
      ORDER BY country, area_id
      LIMIT 50
    `;
  return { ok: true, template_id: "dynamic_observation_areas", sql: sql.trim() };
}

function composeGpsJammingSql(thresholds) {
  const nic = thresholds.gps_jamming_nic_threshold ?? 5;
  const sql = `
      SELECT geohash, ts, latitude, longitude, adsb_nic, jamming_indicator
      FROM defense.gps_jammer_events
      WHERE adsb_nic IS NOT NULL AND adsb_nic < ${nic}
      ORDER BY ts DESC
      LIMIT 40
    `;
  return { ok: true, template_id: "dynamic_gps_jamming_nic", sql: sql.trim() };
}

function composeNavalUnitFleetSql() {
  return {
    ok: true,
    template_id: "dynamic_naval_fleet_positions",
    sql: PREDEFINED.germanFleetPositions.trim(),
  };
}

function composeNavalUnitPositionSql(slots) {
  const term = slots.unit_search;
  if (!term) return composeNavalUnitFleetSql();
  const lit = term.replace(/'/g, "''");
  const sql = `
      WITH fleet AS (
        SELECT class, name, mmsi, besatzung, jahr_in_dienst
        FROM (
          SELECT
            class,
            name,
            mmsi,
            besatzung,
            jahr_in_dienst,
            row_number() OVER (PARTITION BY mmsi ORDER BY name) AS rn
          FROM defense.german_navy_fleet
        ) g
        WHERE g.rn = 1
          AND lower(g.name) LIKE '%${lit.toLowerCase().replace(/'/g, "''")}%'
      ),
      status_ranked AS (
        SELECT
          cast(m.mmsi AS varchar) AS mmsi,
          m.event_timestamp,
          m.latitude,
          m.longitude,
          m.speed,
          m.course,
          m.status,
          m.operational_status,
          f.name AS unit_name,
          f.class AS unit_class,
          'marine_vessel_status' AS position_source,
          row_number() OVER (
            PARTITION BY m.mmsi
            ORDER BY coalesce(
              try(from_iso8601_timestamp(replace(m.event_timestamp, 'Z', '+00:00'))),
              try_cast(replace(m.event_timestamp, 'Z', '') AS timestamp)
            ) DESC
          ) AS rn
        FROM defense.marine_vessel_status m
        INNER JOIN fleet f ON cast(m.mmsi AS varchar) = f.mmsi
        WHERE m.latitude IS NOT NULL AND m.longitude IS NOT NULL
      ),
      ais_ranked AS (
        SELECT
          cast(a.mmsi AS varchar) AS mmsi,
          a.event_timestamp,
          a.latitude,
          a.longitude,
          a.speed,
          a.course,
          a.status,
          f.name AS unit_name,
          f.class AS unit_class,
          'ais_events_ice' AS position_source,
          row_number() OVER (
            PARTITION BY a.mmsi
            ORDER BY coalesce(
              try(from_iso8601_timestamp(replace(a.event_timestamp, ' ', 'T'))),
              try_cast(a.event_timestamp AS timestamp)
            ) DESC
          ) AS rn
        FROM defense.ais_events_ice a
        INNER JOIN fleet f ON cast(a.mmsi AS varchar) = f.mmsi
        WHERE a.latitude IS NOT NULL AND a.longitude IS NOT NULL
      )
      SELECT
        unit_name,
        unit_class,
        mmsi,
        latitude,
        longitude,
        speed,
        course,
        status,
        operational_status,
        position_source,
        event_timestamp
      FROM status_ranked
      WHERE rn = 1
      UNION ALL
      SELECT
        unit_name,
        unit_class,
        mmsi,
        latitude,
        longitude,
        speed,
        course,
        status,
        NULL AS operational_status,
        position_source,
        event_timestamp
      FROM ais_ranked
      WHERE rn = 1
        AND mmsi NOT IN (SELECT mmsi FROM status_ranked WHERE rn = 1)
      ORDER BY unit_name
      LIMIT 10
    `;
  return { ok: true, template_id: "dynamic_naval_unit_position", sql: sql.trim() };
}

function composeAisSnapshotSql(slots) {
  const filters = {};
  if (slots.vessel_segment === "fishing") filters.vesselTypes = ["Fishing"];
  const cte = buildAisLatestSnapshotCte(filters);
  const sql = `${cte}
    SELECT mmsi, ship_name, vessel_type, flag, latitude, longitude, event_timestamp
    FROM ais_snapshot
  ORDER BY event_timestamp DESC
  LIMIT 50`;
  return { ok: true, template_id: "dynamic_ais_snapshot", sql: sql.trim() };
}

/**
 * Try ontology-composed SQL when mapping plan + slots match a template.
 */
export function tryComposeDynamicSql({ text, mappingPlan, classIds, slots: slotsIn }) {
  const bundle = loadOntologyBundle();
  const slots = slotsIn || parseQuerySlots(text, bundle.thresholds);
  const classes = classIds || mappingPlan?.kdm_classes || [];

  const hasMaritime =
    classes.includes("MaritimePlatform") ||
    classes.includes("AISTrackReport") ||
    (mappingPlan?.tables || []).includes("ais_events_ice");
  const hasPort =
    classes.includes("PortFacility") ||
    slots.harbour_name ||
    (mappingPlan?.tables || []).includes("baltic_sea_harbours");

  let composed = { ok: false, error: "no template matched" };

  const wantsAreaSurveillance =
    classes.includes("AreaViolationEvent") ||
    slots.area_violation ||
    (mappingPlan?.views || []).includes("area_violation") ||
    (mappingPlan?.joins || []).some((j) => j.id === "violatesArea");

  const wantsNavalPosition =
    classes.includes("NavalUnit") ||
    mappingPlan?.example_id === "gq_naval_unit_position" ||
    (mappingPlan?.tables || []).includes("german_navy_fleet") ||
    slots.naval_unit_query ||
    slots.unit_position_query ||
    Boolean(slots.unit_search);

  if (wantsNavalPosition) {
    composed = composeNavalUnitPositionSql(slots);
  } else if (wantsAreaSurveillance) {
    composed = composeAreaViolationSql(slots, bundle.thresholds);
  } else if (
    (classes.includes("SurveillanceArea") || slots.surveillance_areas_only) &&
    !hasPort &&
    !slots.harbour_name
  ) {
    composed = composeObservationAreasSql();
  } else if (hasMaritime && hasPort && slots.harbour_name) {
    composed = composeHarbourProximitySql(slots);
  } else if ((classes.includes("SituationPictureEntry") || slots.lagebild) && slots.harbour_name) {
    composed = composeLagebildHarbourSql(slots, bundle.thresholds);
  } else if (classes.includes("GPSElectronicWarfareIndicator") || slots.gps_jamming) {
    composed = composeGpsJammingSql(bundle.thresholds);
  } else if (hasMaritime && slots.vessel_segment !== "any" && !slots.harbour_name) {
    composed = composeAisSnapshotSql(slots);
  }

  if (!composed.ok) return composed;
  const ro = validateReadOnlySql(composed.sql);
  if (!ro.ok) return { ok: false, error: ro.error };
  return {
    ok: true,
    template_id: composed.template_id,
    sql: ro.sql,
    slots,
    sql_mode: "dynamic_ontology",
  };
}