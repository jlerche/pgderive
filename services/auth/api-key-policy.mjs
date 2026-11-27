import { apiKey } from "@better-auth/api-key";
import { createAccessControl } from "better-auth/plugins/access";
import { defaultStatements, ownerAc, adminAc, memberAc } from "better-auth/plugins/organization/access";

const keyActions = ["create", "read", "update", "delete"];
export const organizationAccess = createAccessControl({ ...defaultStatements, apiKey: keyActions });
export const organizationRoles = {
  owner: organizationAccess.newRole({ ...ownerAc.statements, apiKey: keyActions }),
  admin: organizationAccess.newRole({ ...adminAc.statements, apiKey: keyActions }),
  member: organizationAccess.newRole({ ...memberAc.statements, apiKey: [] }),
};
export const organizationApiKeys = apiKey([
  { configId: "default", permissions: { defaultPermissions: { api: ["read"] } } },
  { configId: "organization-write", permissions: { defaultPermissions: { api: ["read", "write"] } } },
].map((scope) => ({
  ...scope,
  references: "organization",
  defaultPrefix: "pgd_",
  defaultKeyLength: 64,
  requireName: true,
  minimumNameLength: 1,
  maximumNameLength: 100,
  startingCharactersConfig: { shouldStore: true, charactersLength: 12 },
  keyExpiration: { defaultExpiresIn: 90 * 86400, disableCustomExpiresTime: true },
  rateLimit: { enabled: true, timeWindow: 60000, maxRequests: 120 },
  disableKeyHashing: false,
  enableSessionForAPIKeys: false,
  enableMetadata: false,
  storage: "database",
  deferUpdates: false,
})));

export function keyAccess(key, organizationId, method) {
  if (key?.referenceId !== organizationId || !["default", "organization-write"].includes(key.configId)) return false;
  const action = method === "GET" ? "read" : method === "POST" ? "write" : null;
  return action !== null && key.permissions?.api?.includes(action) === true;
}
