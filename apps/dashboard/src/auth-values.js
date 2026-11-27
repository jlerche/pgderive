const accountErrors = {
  INVALID_EMAIL_OR_PASSWORD: "The email or password is incorrect.",
  INVALID_PASSWORD: "The password is incorrect.",
  INVALID_EMAIL: "Enter a valid email address.",
  USER_ALREADY_EXISTS: "An account with this email already exists. Sign in or reset your password.",
  USER_ALREADY_EXISTS_USE_ANOTHER_EMAIL: "An account with this email already exists. Sign in or reset your password.",
  PASSWORD_TOO_SHORT: "Use at least 8 characters for your password.",
  PASSWORD_TOO_LONG: "Use no more than 128 characters for your password.",
  INVALID_TOKEN: "This link is invalid, expired, or already used. Request a new link.",
  TOKEN_EXPIRED: "This link has expired. Request a new link.",
  EMAIL_NOT_VERIFIED: "Verify your email before continuing.",
  EMAIL_ALREADY_VERIFIED: "This email is already verified. Refresh this page to continue.",
  EMAIL_MISMATCH: "Use the email address for your signed-in account.",
  INVALID_ORIGIN: "This address is not enabled for sign-in. Open Pgderive at your team's configured address.",
  INVALID_CALLBACK_URL: "This return address is not allowed. Open Pgderive at your team's configured address.",
  INVALID_REDIRECT_URL: "This return address is not allowed. Open Pgderive at your team's configured address.",
};
const statusErrors = {
  0: "Could not reach Pgderive. Check your connection and try again.",
  400: "Check the submitted details and try again.",
  401: "Your session has expired. Sign in and try again.",
  403: "You do not have permission to perform this action.",
  404: "This item was not found or is no longer available.",
  429: "Too many attempts. Wait a moment and try again.",
};
export function requestError(path, status, result, messages = {}) {
  if (messages[status]) return messages[status];
  if (status >= 500) return "Pgderive is temporarily unavailable. Try again shortly.";
  const account = /^\/api\/auth\/(sign-in|sign-up|request-password-reset|reset-password|send-verification-email|get-session)(?:\/|$)/.test(path);
  if (account && accountErrors[result?.code]) return accountErrors[result.code];
  if (account) return statusErrors[status] || "Could not complete this account request. Try again.";
  return (typeof result?.message === "string" && result.message) || statusErrors[status] || "Could not complete the request. Try again.";
}
export function safeReturnPath(value, fallback = "/") {
  return typeof value === "string" && value.startsWith("/") && !value.startsWith("//") && !/[\\\u0000-\u001f\u007f]/.test(value) ? value : fallback;
}
export function canonicalLocalUrl(value) {
  const url = new URL(value);
  if (url.protocol !== "http:" || !["127.0.0.1", "[::1]"].includes(url.hostname)) return null;
  url.hostname = "localhost";
  return url.href;
}
