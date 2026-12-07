import type { DcsUserContext } from "./dcs-user-context";

export type DcsIdentityLayer = {
  persona?: string | null;
  trinoUser?: string | null;
  iamRoles?: string[];
  rangerRoles?: string[];
  iamMlsNote?: string;
  natoNationality?: string | null;
  natoClearanceLevel?: string | null;
  roleNames?: string[];
  fetchError?: string;
  fetchStatus?: number;
  requestUrl?: string;
  troubleshooting?: string;
};

export type DcsIdentityResponse = {
  ok?: boolean;
  trinoUser?: string | null;
  rangerLookupUser?: string | null;
  effective?: DcsUserContext & { source?: string; roleNames?: string[] };
  sources?: {
    env?: DcsIdentityLayer | null;
    bindings?: DcsIdentityLayer | null;
    rangerApi?: DcsIdentityLayer | null;
    cdpIam?: DcsIdentityLayer | null;
  };
  architecture?: string;
  note?: string;
  apis?: {
    ranger?: Record<string, unknown>;
    cdpIam?: Record<string, unknown>;
  };
  documentation?: Record<string, string>;
  error?: string;
};