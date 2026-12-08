import { fetchCdpIamIdentity, cdpIamConfigured } from "./cdp-iam-client.js";
import {
  fetchRangerRolesForUser,
  parseNatoAttributesFromRangerRoleNames,
  rangerApiConfigured,
  rangerRolesFromEnvOverride,
} from "./ranger-api-client.js";
import { clearanceLabel, effectiveWorkloadUser, getDcsUserContext } from "./dcs-user-context.js";

/** Bump when #dcs identity behaviour changes — shown in API for CML deploy checks. */
export const DCS_IDENTITY_STACK_REVISION = "2025-12-08-dcs-v3";

const CACHE_TTL_MS = Number(process.env.DCS_IDENTITY_CACHE_MS || 60_000);
let cached = null;
let cachedAt = 0;

function workloadUserForRanger() {
  return effectiveWorkloadUser();
}

export function buildEffectiveLayer(sources, ctxOpts) {
  const order = ["env", "rangerApi", "cdpIam", "bindings", "none"];
  for (const key of order) {
    const layer = sources[key];
    if (layer?.natoNationality || layer?.natoClearanceLevel) {
      return {
        source: key,
        ...layer,
        clearanceLabel: clearanceLabel(layer.natoClearanceLevel),
      };
    }
  }
  const fallback = getDcsUserContext(ctxOpts);
  return {
    source: fallback.source ?? "none",
    persona: fallback.persona ?? null,
    trinoUser: fallback.trinoUser ?? null,
    rangerRoles: fallback.rangerRoles ?? [],
    natoNationality: fallback.natoNationality ?? null,
    natoClearanceLevel: fallback.natoClearanceLevel ?? null,
    clearanceLabel: fallback.clearanceLabel ?? null,
    hint: fallback.hint,
    warning: fallback.warning,
  };
}

/** Map resolved identity layer → shape used by /api/health and header badge. */
export function effectiveLayerToUserContext(effective, { ok = true } = {}) {
  if (!effective) {
    return getDcsUserContext({ trinoUser: effectiveWorkloadUser() });
  }
  return {
    ok,
    source: effective.source ?? "none",
    persona: effective.persona ?? null,
    trinoUser: effective.trinoUser ?? effectiveWorkloadUser(),
    rangerRoles: effective.rangerRoles ?? [],
    natoNationality: effective.natoNationality ?? null,
    natoClearanceLevel: effective.natoClearanceLevel ?? null,
    clearanceLabel: effective.clearanceLabel ?? null,
    hint: effective.hint,
    warning: effective.warning,
    bindingsNote: effective.bindingsNote,
    iamClarification: effective.iamClarification,
  };
}

export async function getDcsUserContextResolved({ refresh = false } = {}) {
  const identity = await resolveDcsIdentity({ refresh });
  return effectiveLayerToUserContext(identity.effective, { ok: identity.ok });
}

export async function resolveDcsIdentity({ refresh = false } = {}) {
  const now = Date.now();
  const cacheKey = effectiveWorkloadUser() ?? "";
  if (!refresh && cached && cached.cacheKey === cacheKey && now - cachedAt < CACHE_TTL_MS) {
    return cached.payload;
  }

  const trinoUser = effectiveWorkloadUser();
  const ctxOpts = { trinoUser };
  const staticCtx = getDcsUserContext(ctxOpts);
  const rangerUser = workloadUserForRanger();

  const sources = {
    env: null,
    bindings: null,
    rangerApi: null,
  };

  if (staticCtx.source === "env") {
    sources.env = {
      persona: staticCtx.persona,
      trinoUser: staticCtx.trinoUser,
      rangerRoles: staticCtx.rangerRoles,
      natoNationality: staticCtx.natoNationality,
      natoClearanceLevel: staticCtx.natoClearanceLevel,
    };
  } else if (staticCtx.source === "bindings") {
    sources.bindings = {
      persona: staticCtx.persona,
      trinoUser: staticCtx.trinoUser,
      rangerRoles: staticCtx.rangerRoles,
      natoNationality: staticCtx.natoNationality,
      natoClearanceLevel: staticCtx.natoClearanceLevel,
    };
  }

  let rangerFetch = null;
  if (rangerUser && rangerApiConfigured()) {
    rangerFetch = await fetchRangerRolesForUser(rangerUser);
    if (rangerFetch.ok) {
      sources.rangerApi = {
        persona: null,
        trinoUser: rangerUser,
        rangerRoles: rangerFetch.rangerRoles,
        natoNationality: rangerFetch.natoNationality,
        natoClearanceLevel: rangerFetch.natoClearanceLevel,
        roleNames: rangerFetch.roleNames,
      };
    } else {
      const envRoles = rangerRolesFromEnvOverride();
      const hasEnvRoles =
        envRoles &&
        (envRoles.natoNationality ||
          envRoles.natoClearanceLevel ||
          envRoles.rangerRoles?.length);
      sources.rangerApi = {
        persona: null,
        trinoUser: rangerUser,
        rangerRoles: hasEnvRoles ? envRoles.rangerRoles : [],
        natoNationality: hasEnvRoles ? envRoles.natoNationality : null,
        natoClearanceLevel: hasEnvRoles ? envRoles.natoClearanceLevel : null,
        roleNames: hasEnvRoles ? envRoles.roleNames : undefined,
        fetchError: rangerFetch.error,
        fetchStatus: rangerFetch.status,
        requestUrl: rangerFetch.requestUrl,
        timeoutMs: rangerFetch.timeoutMs,
        attempts: rangerFetch.attempts,
        tcpProbe: rangerFetch.tcpProbe,
        troubleshooting: rangerFetch.troubleshooting,
        rangerEnvFallback: hasEnvRoles ? "DCS_RANGER_ROLES" : undefined,
        fallbackWarning: hasEnvRoles
          ? "Ranger-API nicht erreichbar — MLS-Anzeige aus DCS_RANGER_ROLES (Trino-Policies weiter nur über Ranger am Data Hub)."
          : undefined,
      };
    }
  }

  let cdpIam = null;
  if (cdpIamConfigured()) {
    cdpIam = await fetchCdpIamIdentity({
      userId: process.env.DCS_CDP_USER_ID,
      workloadUsername: trinoUser,
    });
    if (cdpIam.ok) {
      const hint = cdpIam.natoFromIamHints;
      const roleLabels = [
        ...cdpIam.assignedRoles.map((r) => r.crn),
        ...cdpIam.groups.map((g) => g.name).filter(Boolean),
      ];
      sources.cdpIam = {
        persona: null,
        trinoUser,
        iamRoles: roleLabels.length ? roleLabels : [],
        rangerRoles: [],
        natoNationality: hint?.natoNationality ?? null,
        natoClearanceLevel: hint?.natoClearanceLevel ?? null,
        iamMlsNote: cdpIam.iamMlsNote,
      };
    }
  }

  const effective = buildEffectiveLayer(sources, ctxOpts);
  if (effective.source === "bindings" && rangerFetch && !rangerFetch.ok) {
    effective.bindingsNote =
      "Anzeige aus Repo-Bindings (Lab). Ranger-API vom CML-Pod nicht erreichbar — Trino-Row-Filter folgen den im Data Hub synchronisierten Ranger-Rollen, nicht dieser UI-Schicht.";
  }
  if (
    (effective.source === "unmapped" || effective.source === "none") &&
    cdpIam?.ok &&
    !effective.natoNationality &&
    !effective.natoClearanceLevel
  ) {
    effective.iamClarification = cdpIam.iamMlsNote;
  }
  const result = {
    ok: Boolean(
      effective.trinoUser || effective.natoNationality || effective.natoClearanceLevel
    ),
    identityStackRevision: DCS_IDENTITY_STACK_REVISION,
    trinoUser: trinoUser ?? staticCtx.trinoUser ?? rangerUser,
    rangerLookupUser: rangerUser,
    effective,
    architecture:
      "CDP IAM: Rollen/Gruppen zuweisen → Ranger (Data Hub): Rollen in Session-Attribute → Policies filtern Zeilen in Trino.",
    note:
      "TRINO_USER auf der Application = Trino-Session-User. Ranger erzwingt MLS; die Rollenpflege erfolgt in CDP IAM.",
    sources,
    apis: {
      ranger: rangerFetch ?? {
        configured: rangerApiConfigured(),
        skipped: !rangerApiConfigured(),
        hint: "Set RANGER_GATEWAY_URL, RANGER_USER, RANGER_PASS on the Application",
      },
      cdpIam: cdpIam ?? {
        configured: false,
        skipped: true,
        hint: "Set CDP_ACCESS_KEY_ID + CDP_PRIVATE_KEY for IAM getUser / listGroupsForUser",
      },
    },
    documentation: {
      cdpIamRoles:
        "POST /iam/listUserAssignedRoles — dem User in CDP IAM zugewiesene Rollen (CRNs)",
      cdpIamGroups: "POST /iam/listGroupsForUser — IAM-Gruppenmitgliedschaft",
      rangerEnforcement:
        "GET …/roles/user/{TRINO_USER} — effective Ranger-Rollen für Policy-Auswertung (nach Sync)",
      runbook: "docs/DCS_RANGER_USER_ROLES_CDP.md",
    },
  };

  cached = { cacheKey, payload: result };
  cachedAt = now;
  return result;
}

export { parseNatoAttributesFromRangerRoleNames };