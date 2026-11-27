import { APIError } from "better-auth/api";

export function organizationFields(organization) {
  if (organization.name !== undefined && (typeof organization.name !== "string" || !organization.name.trim() || /[\u0000-\u001f\u007f]/.test(organization.name) || [...organization.name.trim()].length > 100)) {
    throw new APIError("BAD_REQUEST", { message: "Enter an organization name of 1–100 characters." });
  }
  if (organization.slug !== undefined && (typeof organization.slug !== "string" || organization.slug.length < 3 || organization.slug.length > 63 || !/^[a-z0-9]+(?:-[a-z0-9]+)*$/.test(organization.slug))) {
    throw new APIError("BAD_REQUEST", { message: "Use 3–63 lowercase letters, numbers and single hyphens for the organization slug." });
  }
  return { ...organization, ...(organization.name !== undefined ? { name: organization.name.trim() } : {}) };
}
function managedRole(role) {
  if (!["admin", "member"].includes(role)) throw new APIError("BAD_REQUEST", { message: "Choose admin or member. Ownership transfer is not available." });
}
function preserveOwner(member) {
  if (member.role.split(",").includes("owner")) throw new APIError("BAD_REQUEST", { message: "The organization owner cannot be removed or have their role changed." });
}
export const organizationHooks = {
  beforeCreateOrganization: async ({ organization }) => ({ data: organizationFields(organization) }),
  beforeUpdateOrganization: async ({ organization }) => ({ data: organizationFields(organization) }),
  beforeCreateInvitation: async ({ invitation }) => { managedRole(invitation.role); },
  beforeAcceptInvitation: async ({ invitation }) => { managedRole(invitation.role); },
  beforeUpdateMemberRole: async ({ member, newRole }) => { preserveOwner(member); managedRole(newRole); },
  beforeRemoveMember: async ({ member }) => { preserveOwner(member); },
};
