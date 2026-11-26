import { test } from "node:test";
import assert from "node:assert/strict";
import { isNumeric, resultValue } from "./result-values.js";

test("PostgreSQL numerics keep their exact precision and scale when grouped", () => {
  assert.equal(resultValue("9007199254740993.0000000001", "numeric"), "9,007,199,254,740,993.0000000001");
  assert.equal(resultValue("-1234567890123456789", "int8"), "-1,234,567,890,123,456,789");
  assert.equal(resultValue("0.000000001", "numeric"), "0.000000001");
});

test("text, special floating values, and exponents are preserved", () => {
  for (const value of ["NaN", "Infinity", "-Infinity", "1.25e+30"]) {
    assert.equal(resultValue(value, "float8"), value);
  }
  assert.equal(resultValue("1234567", "text"), "1234567");
  assert.equal(isNumeric("int8"), true);
  assert.equal(isNumeric("text"), false);
});
