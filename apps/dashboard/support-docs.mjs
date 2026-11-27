import { readFile, mkdir, writeFile } from "node:fs/promises";
const names = ["postgres-capabilities", "sql-compiler", "postgres-compatibility", "numeric-arithmetic", "temporal-arithmetic", "join-predicates", "outer-joins", "subqueries", "sql-composition", "set-operations", "ordering", "sql-coverage-inventory"];
const directory = process.env.PGDERIVE_SQL_DOCS_DIR || new URL("../../engine/docs/", import.meta.url);
const documents = {};
for (const name of names) documents[name] = await readFile(new URL(name + ".md", typeof directory === "string" ? new URL("file://" + directory + "/") : directory), "utf8");
const output = new URL("./src/generated/", import.meta.url);
await mkdir(output, { recursive: true });
await writeFile(new URL("sql-contracts.json", output), JSON.stringify(documents));
