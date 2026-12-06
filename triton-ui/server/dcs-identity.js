import { fetchCdpIamIdentity, cdpIamConfigured } from "./cdp-iam-client.js";
import {
  fetchRangerRolesForUser,
  parseNatoAttributesFromRangerRoleNames,
  rangerApiConfigured,
} from "./ranger-api-client.js";
import { clearanceLabel, getDcsUserContext } from "./dcs-user-context.js";
import {
  effectiveWorkloadUser,
  remoteUserFromRequest,
  remoteUserPermFromRequest,
  viewerIdentityMismatchWarning,
} from "./viewer-identity.js";

const CACHE_TTL_MS = Number(process.env.DCS_IDENTITY_CACHE_MS || 60_000);
let cached = null;
let cachedAt = 0;

function workloadUserForRanger(req) {
  const explicit = String(process.env.DCS_RANGER_USER ?? "").trim();
  if (explicit) return explicit;
  return effectiveWorkloadUser(req);
}

function buildEffectiveLayer(sources, ctxOpts) {
  const order = ["env", "rangerApi", "bindings", "none"];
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

export async function resolveDcsIdentity({ refresh = false, req = null } = {}) {
  const now = Date.now();
  const cacheKey = `${effectiveWorkloadUser(req) ?? ""}:${remoteUserFromRequest(req) ?? ""}`;
  if (!refresh && cached && cached.cacheKey === cacheKey && now - cachedAt < CACHE_TTL_MS) {
    return cached.payload;
  }

  const trinoUser = effectiveWorkloadUser(req);
  const remoteUser = remoteUserFromRequest(req);
  const mismatchWarning = viewerIdentityMismatchWarning(trinoUser, remoteUser);
  const ctxOpts = { trinoUser, remoteUser, mismatchWarning };
  const staticCtx = getDcsUserContext(ctxOpts);
  const rangerUser = workloadUserForRanger(req);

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
    }
  }

  let cdpIam = null;
  if (cdpIamConfigured()) {
    cdpIam = await fetchCdpIamIdentity({
      userId: process.env.DCS_CDP_USER_ID,
    });
  }

  const effective = buildEffectiveLayer(sources, ctxOpts);
  const result = {
    ok: Boolean(
      effective.trinoUser || effective.natoNationality || effective.natoClearanceLevel
    ),
    trinoUser: trinoUser ?? staticCtx.trinoUser ?? rangerUser,
    remoteUser,
    remoteUserPerm: remoteUserPermFromRequest(req),
    mismatchWarning,
    rangerLookupUser: rangerUser,
    effective,
    note:
      "TRINO_USER in der Application-Env ist der Trino-Session-User (z. B. frothkoetter). " +
      "CDP-Impersonation auf dem Coordinator ändert daran nichts — kein separater System-Account in der UI.",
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
      cdpIamGetUser: "POST {CDP_IAM_ENDPOINT}/iam/getUser — Control Plane user (access key caller or userId)",
      cdpIamGroups: "POST /iam/listGroupsForUser — CDP groups (not NATO clearance)",
      rangerRoles: "GET {RANGER_GATEWAY_URL}/public/v2/api/roles/user/{workloadUser} — natoNationality.* / natoClearanceLevel.*",
      runbook: "docs/DCS_RANGER_USER_ROLES_CDP.md",
    },
  };

  cached = { cacheKey, payload: result };
  cachedAt = now;
  return result;
}

export { parseNatoAttributesFromRangerRoleNames };