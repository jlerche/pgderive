import test from "node:test";
import assert from "node:assert/strict";
import { organizationSlug, organizationUrl, loadOrganizationList } from "./organization-values.js";

test("organization name suggestions produce bounded readable slugs", () => {
  assert.equal(organizationSlug("  Café & Data — Team!  "), "cafe-data-team");
  assert.equal(organizationSlug("日本語"), "");
  assert.equal(organizationSlug("x".repeat(62) + " - team"), "x".repeat(62));
  assert.equal(organizationSlug("a".repeat(80)).length, 63);
  assert.equal(organizationUrl("analytics-team"), "/org/analytics-team");
});

test("organization refresh cannot publish across sign-out or account replacement", async () => {
  const key = Symbol("first");
  const session = { current: key };
  let resolve;
  const delayed = new Promise((done) => { resolve = done; });
  const published = [];
  const refresh = loadOrganizationList(session, key, () => delayed, (items) => published.push(items));
  session.current = Symbol("second");
  resolve([{ name: "Private first organization" }]);
  assert.equal(await refresh, null);
  assert.deepEqual(published, []);
  let loaded = false;
  assert.equal(await loadOrganizationList(session, key, () => { loaded = true; }, () => {}), null);
  assert.equal(loaded, false);
  const active = session.current;
  const rows = [{ name: "Second organization" }];
  assert.deepEqual(await loadOrganizationList(session, active, async () => rows, (items) => published.push(items)), rows);
  session.current = null;
  assert.equal(await loadOrganizationList(session, active, async () => rows, () => {}), null);
  assert.deepEqual(published, [rows]);
});
