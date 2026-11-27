import test from "node:test";
import assert from "node:assert/strict";
import { sampleChanges, sampleCsv, sampleJson } from "./result-snapshots.js";
const snapshot = (values) => ({ ready: true, columns: [{ name: "id", type: "int8" }, { name: "value", type: "text" }], rows: values.map(([id, value]) => ({ id, value })), measured_at: "2026-11-27T12:00:00Z", end_lsn: "0/123", has_more: true });

test("full-tuple multisets ignore order and preserve duplicate multiplicity and NULL identity", () => {
  const before = snapshot([["1", "a"], ["1", "a"], ["2", null], ["3", ""]]);
  assert.deepEqual(sampleChanges(before, snapshot([["3", ""], ["2", null], ["1", "a"], ["1", "a"]])), { comparable: true, added: [], removed: 0 });
  assert.deepEqual(sampleChanges(before, snapshot([["1", "b"], ["1", "a"], ["2", "NULL"], ["3", ""], ["3", ""]])), { comparable: true, added: [0, 2, 4], removed: 2 });
  assert.equal(sampleChanges(null, before).comparable, false);
  assert.equal(sampleChanges(before, { ...before, ready: false }).comparable, false);
  assert.equal(sampleChanges(before, { ...before, columns: [{ name: "id", type: "text" }] }).comparable, false);
});

test("JSON exports exact raw values, metadata, empty strings and NULLs", () => {
  const source = snapshot([["9007199254740993", null], ["-12345678901234567890", ""], ["0", "=SUM(A1:A2)"]]);
  const result = JSON.parse(sampleJson(source));
  assert.deepEqual(result.rows, source.rows);
  assert.deepEqual(result.columns, source.columns);
  assert.equal(result.end_lsn, source.end_lsn);
  assert.equal(result.has_more, true);
  assert.equal(result.measured_at, source.measured_at);
});

test("CSV quotes delimiters, quotes, Unicode and line breaks; neutralizes spreadsheet formulas", () => {
  const source = snapshot([["9007199254740993", 'a,"b"\n雪'], ["-2", " =1+1"], ["3", "\t@SUM(1)"], ["4", null], ["5", ""]]);
  source.columns[0].name = "=header";
  source.rows = source.rows.map(({ id, value }) => ({ "=header": id, value }));
  assert.equal(sampleCsv(source), '"\'=header","value"\r\n"9007199254740993","a,""b""\n雪"\r\n"\'-2","\' =1+1"\r\n"3","\'\t@SUM(1)"\r\n"4",\r\n"5",""\r\n');
  assert.equal(sampleCsv(snapshot([])), '"id","value"\r\n');
});
