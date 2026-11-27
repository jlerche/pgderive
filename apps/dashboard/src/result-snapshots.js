// Compare full tuples as multisets: neither row order nor a column name proves identity.
const layout = (snapshot) => JSON.stringify(snapshot.columns);
const tuple = (snapshot, row) => JSON.stringify(snapshot.columns.map(({ name }) => row[name] ?? null));

export function sampleChanges(previous, current) {
  const baseline = previous?.ready && current?.ready && layout(previous) === layout(current);
  if (!baseline) return { added: [], removed: 0, comparable: false };
  const counts = new Map();
  for (const row of previous.rows) {
    const key = tuple(previous, row);
    counts.set(key, (counts.get(key) || 0) + 1);
  }
  const added = [];
  current.rows.forEach((row, index) => {
    const key = tuple(current, row);
    const count = counts.get(key) || 0;
    if (count) counts.set(key, count - 1);
    else added.push(index);
  });
  return { added, removed: [...counts.values()].reduce((sum, count) => sum + count, 0), comparable: true };
}

// CSV is intended for spreadsheets. Escape formula-like cells, including headers.
// JSON is the exact-value format; CSV uses blank cells for NULL.
function csvCell(value) {
  if (value == null) return "";
  let text = String(value);
  if (/^\s*[=+\-@]/u.test(text) || /^[\t\r\n]/u.test(text)) text = "'" + text;
  return '"' + text.replaceAll('"', '""') + '"';
}
export function sampleCsv(snapshot) {
  return [snapshot.columns.map(({ name }) => csvCell(name)).join(","),
    ...snapshot.rows.map((row) => snapshot.columns.map(({ name }) => csvCell(row[name])).join(","))].join("\r\n") + "\r\n";
}
export function sampleJson(snapshot) {
  return JSON.stringify({ columns: snapshot.columns, rows: snapshot.rows,
    measured_at: snapshot.measured_at, end_lsn: snapshot.end_lsn, has_more: snapshot.has_more }, null, 2) + "\n";
}
