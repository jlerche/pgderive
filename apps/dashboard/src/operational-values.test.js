import { test } from "node:test";
import assert from "node:assert/strict";
import { observationHealth, publicationLag, relativeTime } from "./operational-values.js";

const running = { state:"running", observation_age_seconds:1, operational:{ready_at_observation:true} };

test("stored readiness expires even if polling stops while the page stays open", () => {
  assert.equal(observationHealth(running,1000,1000,"").healthy,true);
  assert.equal(observationHealth(running,15000,1000,"").label,"Observation stale");
  assert.equal(observationHealth(running,15000,1000,"").healthy,false);
});

test("failure, missing observations, and request errors cannot claim engine health", () => {
  assert.equal(observationHealth({...running,state:"failed"},1000,1000,"").healthy,false);
  assert.equal(observationHealth(running,1000,1000,"Disconnected").healthy,false);
  assert.equal(observationHealth({state:"provisioning"},1000,null,"").label,"Awaiting engine observation");
  assert.equal(observationHealth({...running,operational:{ready_at_observation:false}},1000,1000,"").label,"Engine not ready");
});

test("relative timestamps use wall time and age across refreshes", () => {
  const now = Date.parse("2026-11-28T12:00:00Z");
  const created = Date.parse("2026-11-28T02:30:00Z");
  const heartbeat = now - 12_000;
  assert.equal(relativeTime(created, now), "9h ago");
  assert.equal(relativeTime(heartbeat, now), "12s ago");
  assert.equal(relativeTime(heartbeat, now + 1000), "13s ago");
});

test("publication lag uses two measured timestamps and rejects invalid samples", () => {
  const source_commit_at = "2026-11-28T12:00:00.000Z";
  assert.equal(publicationLag({ source_commit_at, publication_sample_at: "2026-11-28T12:00:01.200Z" }), 1200);
  assert.equal(publicationLag({ source_commit_at }), null);
  assert.equal(publicationLag({ source_commit_at, publication_sample_at: "2026-11-28T11:59:59Z" }), null);
});
