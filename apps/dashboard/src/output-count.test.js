import test from "node:test";
import assert from "node:assert/strict";
import { outputCount } from "./output-count.js";

test("counts preserve zero and large values; aging continues without a response", () => {
  const fresh = { ready: true, row_count: "9007199254740993", status: "fresh", age_seconds: 89 };
  assert.equal(outputCount(fresh).text, "9,007,199,254,740,993");
  assert.equal(outputCount(fresh, 1000).status, "stale");
  assert.equal(outputCount(fresh, 0, true).label, "Unavailable · last known");
  assert.equal(outputCount({ ...fresh, status: "unavailable" }).status, "unavailable");
  assert.equal(outputCount({ ...fresh, row_count: "0" }).text, "0");
  assert.equal(outputCount(null).text, "—");
  assert.equal(outputCount(null).label, "Not measured yet");
  assert.equal(outputCount({ status: "unavailable", ready: false }).text, "—");
  assert.equal(outputCount({ ...fresh, age_seconds: null }).status, "stale");
});
