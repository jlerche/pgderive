export const quoteIdentifier = (value) => '"' + value.replaceAll('"', '""') + '"';
export const tableName = (table) => `${quoteIdentifier(table.schema)}.${quoteIdentifier(table.name)}`;
export const selectableTable = (table) => table.kind === "r" && table.persistence === "p" && !table.inherited;

export function replicaIdentitySql(tables) {
  return tables.filter((table) => table.replica_identity !== "f").map((table) => `ALTER TABLE ${tableName(table)} REPLICA IDENTITY FULL;`).join("\n");
}
export function publicationSetup(name, tables, existingNames) {
  if (!/^[a-z_][a-z0-9_]{0,62}$/.test(name)) return { error: "Use a lowercase publication name with letters, digits, and underscores, at most 63 bytes." };
  if (existingNames.includes(name)) return { error: "That publication already exists. Choose a new name; existing publications will not be changed." };
  if (!tables.length) return { error: "Select at least one source table." };
  if (tables.some((table) => !selectableTable(table))) return { error: "Select ordinary permanent tables without inheritance or partitioning." };
  return { sql: ["BEGIN;", "SET LOCAL lock_timeout = '5s';", replicaIdentitySql(tables), `CREATE PUBLICATION ${quoteIdentifier(name)} FOR TABLE ${tables.map(tableName).join(", ")} WITH (publish = 'insert, update, delete, truncate');`, "COMMIT;"].filter(Boolean).join("\n") };
}
