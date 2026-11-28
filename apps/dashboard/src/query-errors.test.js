import test from "node:test";
import assert from "node:assert/strict";
import { sqlLocation } from "./query-errors.js";

test("PostgreSQL Unicode positions map exactly to editor offsets and human lines", () => {
  const sql = "SELECT '😀雪'\nFROM nope";
  const position = [...sql].indexOf("F") + 1;
  const location = sqlLocation(sql, position);
  assert.deepEqual(location, { from: sql.indexOf("FROM"), to: sql.indexOf("FROM") + 1, line: 2, column: 1 });
  const emoji = sqlLocation(sql, 9);
  assert.equal(sql.slice(emoji.from, emoji.to), "😀");
  assert.deepEqual(sqlLocation("a\n", 3), { from: 2, to: 2, line: 2, column: 1 });
  for (const invalid of [0, -1, null, "2", 1.5, 999]) assert.equal(sqlLocation(sql, invalid), null);
});

test("compiler token spans cover the full token after Unicode input", () => {
  const sql = "/* 🐘 */ SELECT id FROM public.orders TABLESAMPLE SYSTEM (10)";
  const start = [...sql.slice(0, sql.indexOf("SYSTEM"))].length + 1;
  const location = sqlLocation(sql, start, start + 6);
  assert.equal(sql.slice(location.from, location.to), "SYSTEM");
  assert.equal(location.column, start);
});
