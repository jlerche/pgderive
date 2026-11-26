import { test } from "node:test";
import assert from "node:assert/strict";
import { connectionFields, connectionUrl } from "./connection-url.js";

test("field URLs round-trip reserved credential and database characters", () => {
  const fields = { host: "db.example.com", port: "5433", database: "data /?#", user: "u@name", password: "p%:@/?#", tls: "verify-full" };
  assert.deepEqual(connectionFields(connectionUrl(fields)), fields);
});
test("IPv6 and plaintext mode remain explicit", () => {
  const fields = { host: "[::1]", port: "5432", database: "data", user: "u", password: "", tls: "disable" };
  assert.deepEqual(connectionFields(connectionUrl(fields)), fields);
});
test("pasted URLs reject ambiguous or unverifiable SSL modes", () => {
  for (const query of ["sslmode=require", "sslmode=prefer", "sslmode=disable&sslmode=verify-full", "sslrootcert=/secret"]) assert.throws(() => connectionFields(`postgresql://u:p@db/data?${query}`));
});
