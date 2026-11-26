import { test } from "node:test";
import assert from "node:assert/strict";
import { publicationSetup, replicaIdentitySql } from "./publication-setup.js";
const table = { id: "1", schema: 'sales"data', name: 'orders"; DROP SCHEMA public CASCADE; --', kind: "r", persistence: "p", inherited: false, replica_identity: "d" };
test("setup quotes every identifier and wraps source changes in one transaction", () => {
  const { sql } = publicationSetup('pg_source', [table], []);
  assert.ok(sql.startsWith("BEGIN;"));
  assert.ok(sql.includes('ALTER TABLE "sales""data"."orders""; DROP SCHEMA public CASCADE; --" REPLICA IDENTITY FULL;'));
  assert.ok(sql.includes('CREATE PUBLICATION "pg_source" FOR TABLE'));
  assert.ok(sql.endsWith("COMMIT;"));
});
test("existing publications and unsupported table structure never produce setup SQL", () => {
  assert.ok(publicationSetup("existing", [table], ["existing"]).error);
  assert.ok(publicationSetup("new", [{ ...table, inherited: true }], []).error);
  assert.ok(publicationSetup("new", [{ ...table, persistence: "u" }], []).error);
  assert.ok(publicationSetup("é".repeat(32), [table], []).error);
  assert.equal(replicaIdentitySql([{...table, replica_identity:"f"}]), "");
});
