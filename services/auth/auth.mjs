import { betterAuth } from "better-auth";
import { organization } from "better-auth/plugins";
import pg from "pg";
import { organizationHooks } from "./organization-policy.mjs";
import { organizationAccess, organizationRoles, organizationApiKeys } from "./api-key-policy.mjs";
import { sendMail } from "./mail.mjs";

const { DATABASE_URL, BETTER_AUTH_URL, BETTER_AUTH_SECRET } = process.env;
if (!DATABASE_URL || !BETTER_AUTH_URL || !BETTER_AUTH_SECRET) {
  throw new Error("DATABASE_URL, BETTER_AUTH_URL and BETTER_AUTH_SECRET are required");
}

export const database = new pg.Pool({ connectionString: DATABASE_URL });
export const auth = betterAuth({
  baseURL: BETTER_AUTH_URL,
  secret: BETTER_AUTH_SECRET,
  database,
  session: { disableSessionRefresh: true },
  emailAndPassword: { enabled: true },
  emailVerification: {
    sendVerificationEmail: async ({ user, url }) => sendMail(user.email, "Verify your Pgderive email", `Verify your email to join your team on Pgderive:\n\n${url}\n\nIf you did not request this, ignore this email.`),
  },
  plugins: [organizationApiKeys, organization({
    ac: organizationAccess,
    roles: organizationRoles,
    disableOrganizationDeletion: true,
    requireEmailVerificationOnInvitation: true,
    invitationExpiresIn: 60 * 60 * 48,
    organizationHooks,
    sendInvitationEmail: async ({ email, id, organization, inviter }) => {
      const url = new URL(`/invitations/${encodeURIComponent(id)}`, BETTER_AUTH_URL);
      await sendMail(email, `Join ${organization.name} on Pgderive`, `${inviter.user.name} invited you to join ${organization.name} on Pgderive.\n\n${url}\n\nSign in or create an account with ${email}, verify your email, then accept the invitation. This invitation expires in 48 hours.`);
    },
  })],
});
