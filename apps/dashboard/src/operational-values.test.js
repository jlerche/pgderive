import { test } from "node:test";
import assert from "node:assert/strict";
import { observationHealth } from "./operational-values.js";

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
