// PostgreSQL Original positions count Unicode characters from one, not UTF-16 units.
export function sqlLocation(sql, position, endPosition) {
  if (!Number.isSafeInteger(position) || position < 1) return null;
  const characters = [...sql];
  if (position > characters.length + 1) return null;
  const prefix = characters.slice(0, position - 1).join("");
  const lines = prefix.split("\n");
  const end = Number.isSafeInteger(endPosition) && endPosition > position && endPosition <= characters.length + 1
    ? endPosition - 1 : position;
  const to = prefix.length + characters.slice(position - 1, end).join("").length;
  return { from: prefix.length, to, line: lines.length, column: [...lines.at(-1)].length + 1 };
}
export const queryErrorCategories = { query: "Query rejected", source_setup: "Source setup", connection: "Connection", permissions: "Source permissions", timeout: "Timed out", worker: "Worker stopped" };
