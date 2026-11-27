import nodemailer from "nodemailer";

const { SMTP_HOST, SMTP_PORT = "587", SMTP_USER, SMTP_PASSWORD, SMTP_ALLOW_INSECURE, MAIL_FROM, BETTER_AUTH_URL } = process.env;
if (!SMTP_HOST || !MAIL_FROM) throw new Error("SMTP_HOST and MAIL_FROM are required");
const local = ["localhost", "127.0.0.1", "[::1]"].includes(new URL(BETTER_AUTH_URL).hostname);
if (SMTP_ALLOW_INSECURE === "true" && !local) throw new Error("Unencrypted SMTP is only supported by the localhost development stack");
const port = Number(SMTP_PORT);
if (!Number.isInteger(port) || port < 1 || port > 65535) throw new Error("Invalid SMTP_PORT");
const transport = nodemailer.createTransport({
  host: SMTP_HOST, port, secure: port === 465, requireTLS: SMTP_ALLOW_INSECURE !== "true",
  ...(SMTP_USER ? { auth: { user: SMTP_USER, pass: SMTP_PASSWORD } } : {}),
  connectionTimeout: 5000, greetingTimeout: 5000, socketTimeout: 10000,
  disableFileAccess: true, disableUrlAccess: true,
});
export async function sendMail(to, subject, text) {
  try {
    await transport.sendMail({ from: MAIL_FROM, to, subject, text });
  } catch {
    // Do not log invitation/verification URLs or SMTP credentials.
    throw new Error("Email delivery failed. Please try again.");
  }
}
