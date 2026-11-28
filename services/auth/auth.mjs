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
  advanced: { ipAddress: { ipAddressHeaders: ["x-pgderive-client-ip"] } },
  rateLimit: {
    enabled: true, storage: "database", window: 60, max: 300,
    customRules: {
      "/sign-in/email": { window: 60, max: 30 },
      "/sign-up/email": { window: 60, max: 10 },
      "/request-password-reset": { window: 60, max: 10 },
      "/send-verification-email": { window: 60, max: 10 },
      "/reset-password": { window: 60, max: 20 },
    },
  },
  emailAndPassword: {
    enabled: true,
    requireEmailVerification: false,
    minPasswordLength: 8,
    maxPasswordLength: 128,
    revokeSessionsOnPasswordReset: true,
    resetPasswordTokenExpiresIn: 3600,
    sendResetPassword: async ({ user, url }) => {
      // Keep the public response neutral and independent of SMTP timing/failure.
      void sendMail(user.email, "Reset your Pgderive password", `Reset your Pgderive password:\n\n${url}\n\nThis link expires in one hour and works once. If you did not request a reset, ignore this email.`)
        .catch(() => console.error("Password-reset email delivery failed"));
    },
  },
  emailVerification: {
    sendOnSignUp: true,
    autoSignInAfterVerification: false,
    expiresIn: 3600,
    sendVerificationEmail: async ({ user, url }, request) => {
      const delivery = sendMail(user.email, "Verify your Pgderive email", `Verify your Pgderive email:\n\n${url}\n\nThis link expires in one hour. If you did not request this, ignore this email.`);
      if (request && new URL(request.url).pathname.endsWith("/sign-up/email")) {
        // Account creation must not fail after committing the user just because
        // mail is unavailable. Signed-in users can explicitly resend verification.
        void delivery.catch(() => console.error("Signup verification email delivery failed"));
      } else await delivery;
    },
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
