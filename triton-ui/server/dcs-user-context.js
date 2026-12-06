import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const REPO_RANGER_DIR = path.resolve(__dirname, "../../cdw-analyse/ranger");

const CLEARANCE_LABELS = {
  "1": "OFFEN / UNCLASS",
  "2": "NC (VS-VERTRAULICH)",
  "3": "GEHEIM (NATO SECRET)",
  "4": "STRENG GEHEIM",
};

let cachedRolesDoc = null;
let cachedBindingsDoc = null;

function readJsonSafe(filePath) {
  try {
    return JSON.parse(fs.readFileSync(filePath, "utf8"));
  } catch {
    return null;
  }
}

function loadPersonas() {
  if (cachedRolesDoc) return cachedRolesDoc;
  cachedRolesDoc = readJsonSafe(path.join(REPO_RANGER_DIR, "lidar_demo_roles.json"));
  return cachedRolesDoc;
}

function loadBindings() {
  if (cachedBindingsDoc) return cachedBindingsDoc;
  cachedBindingsDoc = readJsonSafe(path.join(REPO_RANGER_DIR, "triton_ui_user_bindings.json"));
  return cachedBindingsDoc;
}

export function clearanceLabel(level) {
  const key = String(level ?? "").trim();
  return CLEARANCE_LABELS[key] ?? (key ? `Level ${key}` : null);
}

function personaByLabel(label) {
  const doc = loadPersonas();
  if (!doc?.roles) return null;
  return doc.roles.find((r) => r.persona === label) ?? null;
}

function resolveFromEnv() {
  const nat = String(process.env.DCS_NATO_NATIONALITY ?? "").trim().toUpperCase();
  const clr = String(process.env.DCS_NATO_CLEARANCE_LEVEL ?? "").trim();
  const personaLabel = String(process.env.DCS_PERSONA_LABEL ?? "").trim();
  if (!nat && !clr) return null;
  const roles = [];
  if (nat) roles.push(`natoNationality.${nat}`);
  if (clr) roles.push(`natoClearanceLevel.${clr}`);
  return {
    source: "env",
    persona: personaLabel || null,
    trinoUser: String(process.env.TRINO_USER ?? "").trim() || null,
    rangerRoles: roles,
    natoNationality: nat || null,
    natoClearanceLevel: clr || null,
    clearanceLabel: clearanceLabel(clr),
  };
}

function resolveFromBindings(trinoUser) {
  const bindings = loadBindings();
  const personaLabel = bindings?.bindings?.[trinoUser];
  if (!personaLabel) return null;
  const persona = personaByLabel(personaLabel);
  if (!persona) {
    return {
      source: "bindings",
      persona: personaLabel,
      trinoUser,
      rangerRoles: [],
      natoNationality: null,
      natoClearanceLevel: null,
      clearanceLabel: null,
      warning: "persona not found in lidar_demo_roles.json",
    };
  }
  const nat = persona.effectiveAttributes?.natoNationality ?? null;
  const clr = persona.effectiveAttributes?.natoClearanceLevel ?? null;
  return {
    source: "bindings",
    persona: persona.persona,
    trinoUser,
    rangerRoles: persona.rangerRoles ?? [],
    natoNationality: nat,
    natoClearanceLevel: clr,
    clearanceLabel: clearanceLabel(clr),
  };
}

/**
 * Effective DCS identity shown in triton-ui — must match Ranger + impersonated Trino session.
 * @param {{ sessionUser?: string | null, authUser?: string | null, impersonation?: boolean }} [opts]
 */
export function getDcsUserContext(opts = {}) {
  const authUser = opts.authUser ?? (String(process.env.TRINO_USER ?? "").trim() || null);
  const impersonation = opts.impersonation ?? false;
  const sessionUser =
    opts.sessionUser !== undefined
      ? opts.sessionUser
      : impersonation
        ? null
        : authUser;
  const identityUser = sessionUser ?? (impersonation ? null : authUser);

  const fromEnv = resolveFromEnv();
  if (fromEnv) {
    return {
      ok: true,
      ...fromEnv,
      trinoAuthUser: authUser,
      trinoSessionUser: sessionUser,
      impersonation,
    };
  }
  if (identityUser) {
    const fromBindings = resolveFromBindings(identityUser);
    if (fromBindings) {
      return {
        ok: true,
        ...fromBindings,
        trinoUser: identityUser,
        trinoAuthUser: authUser,
        trinoSessionUser: sessionUser,
        impersonation,
      };
    }
  }
  return {
    ok: Boolean(identityUser || authUser),
    source: identityUser ? "unmapped" : impersonation ? "impersonation-pending" : "none",
    persona: null,
    trinoUser: identityUser,
    trinoAuthUser: authUser,
    trinoSessionUser: sessionUser,
    impersonation,
    rangerRoles: [],
    natoNationality: null,
    natoClearanceLevel: null,
    clearanceLabel: null,
    hint: impersonation && !identityUser
      ? "Trino-Impersonation aktiv — CDP REMOTE-USER Header fehlt (CML Transparent Auth) oder TRINO_SESSION_USER fürs Lab"
      : identityUser
        ? `Add ${identityUser} to cdw-analyse/ranger/triton_ui_user_bindings.json or set DCS_NATO_* / Ranger API`
        : "Set TRINO_USER (auth) + impersonation target (REMOTE-USER) für live DCS",
  };
}