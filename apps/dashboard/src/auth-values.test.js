import test from "node:test";
import assert from "node:assert/strict";
import { canonicalLocalUrl, requestError, safeReturnPath } from "./auth-values.js";

test("account errors are actionable and never echo unexpected backend details", () => {
  assert.match(requestError("/api/auth/sign-in/email", 401, { code: "INVALID_EMAIL_OR_PASSWORD" }), /email or password is incorrect/);
  assert.match(requestError("/api/auth/sign-in/email", 403, { code: "INVALID_ORIGIN" }), /configured address/);
  assert.match(requestError("/api/auth/reset-password", 400, { code: "INVALID_TOKEN" }), /new link/);
  assert.match(requestError("/api/auth/sign-up/email", 400, { code: "PASSWORD_TOO_SHORT" }), /8 characters/);
  assert.equal(requestError("/api/auth/sign-up/email", 400, { message: "private database details" }).includes("private"), false);
  assert.equal(requestError("/api/v1/organizations/a/queries", 500, { message: "private" }).includes("private"), false);
  assert.equal(requestError("/api/v1/organizations/a/queries", 422, { message: "Unknown SQL column" }), "Unknown SQL column");
  assert.equal(requestError("/api/v1/organizations/a/queries", 400, null).includes("PostgreSQL URL"), false);
  assert.match(requestError("/api/auth/sign-in/email", 0, null), /connection/);
  assert.match(requestError("/api/auth/reset-password", 429, null), /Too many/);
  assert.equal(requestError("/api/v1/organizations/a/queries", 404, null, {404:"Query removed"}), "Query removed");
});

test("local aliases canonicalize before auth and return paths cannot leave the app", () => {
  assert.equal(canonicalLocalUrl("http://127.0.0.1:8081/org/team/queries?q=x#sql"), "http://localhost:8081/org/team/queries?q=x#sql");
  assert.equal(canonicalLocalUrl("http://[::1]:8081/sign-in"), "http://localhost:8081/sign-in");
  for (const url of ["http://localhost:8081/", "https://pgderive.com/", "http://127.0.0.1.evil.example/", "https://127.0.0.1/"]) assert.equal(canonicalLocalUrl(url), null);
  assert.equal(safeReturnPath("/invitations/opaque"), "/invitations/opaque");
  for (const path of ["https://evil.example/", "//evil.example", "/\\evil.example", "javascript:alert(1)", "/a\nb", null]) assert.equal(safeReturnPath(path, "/verify-email"), "/verify-email");
});
