import React, { useState } from "react";
import { Link } from "react-router-dom";
import { useResource } from "./resources.js";
import { timestamp } from "./operational.jsx";
import { publicationSetup, replicaIdentitySql, selectableTable, tableName } from "./publication-setup.js";

export function CopySql({ sql }) {
  const [message, setMessage] = useState("");
  async function copy() {
    try { await navigator.clipboard.writeText(sql); setMessage("Copied SQL"); }
    catch { setMessage("Could not copy. Select the SQL below to copy it."); }
  }
  return <div className="setup-sql"><pre className="sql-panel">{sql}</pre><button type="button" className="secondary" onClick={copy}>Copy SQL</button>{message && <span className="field-help" role="status">{message}</span>}</div>;
}

export function SourceTables({ path, setup = false, setupLink }) {
  const [search, setSearch] = useState("");
  const [refresh, setRefresh] = useState(0);
  const [selected, setSelected] = useState([]);
  const [name, setName] = useState("pgderive_source");
  const separator = path.includes("?") ? "&" : "?";
  const { items: catalog, error } = useResource(path + separator + new URLSearchParams({ q: search, refresh }));
  const tables = catalog?.tables || [];
  const chosen = selected.map((id) => tables.find((table) => table.id === id)).filter(Boolean);
  const plan = publicationSetup(name, chosen, catalog?.publications.map((publication) => publication.name) || []);
  const selectedPublication = new URLSearchParams(path.split("?")[1]).get("publication");
  const publication = catalog?.publications.find((value) => value.name === selectedPublication);
  const scopeWarning = publication && (publication.all_tables || publication.schema_scope || publication.filtered_tables || !publication.insert || !publication.update || !publication.delete || !publication.truncate);
  const identitySql = replicaIdentitySql(tables.filter(selectableTable));
  return <section className="source-tables">
    <div className="source-heading"><h2>{setup ? "Source tables" : "Tables in this publication"}</h2><button type="button" className="secondary" onClick={() => { setSelected([]); setRefresh(refresh + 1); }}>Refresh tables</button></div>
    <p className="field-help">Only tables with schema USAGE and table-level SELECT access are listed. Engine-owned and system schemas are excluded. This is a catalog observation; query creation validates the exact publication, columns, and SQL.</p>
    {setup && <label>Search tables<input type="search" value={search} onChange={(event) => { setSearch(event.target.value); setSelected([]); }} placeholder="Schema or table name" /></label>}
    {error && <p role="alert">{error}</p>}
    {!catalog && !error && <p role="status">Loading source tables…</p>}
    {catalog && <>
      <p className="field-help">Database {catalog.database} · observed {timestamp(catalog.observed_at)} · {tables.length} tables{catalog.truncated ? " · Only the first 200 matches are shown. Narrow the search to find more tables." : ""}</p>
      {scopeWarning && <p role="alert">This publication uses scope, filters, column lists, or operation settings outside the engine’s full-table publication contract. Create a dedicated publication in Sources.</p>}
      {tables.length === 0 ? <p>No readable tables found{selectedPublication ? " in this publication" : ""}.</p> : <div className="table-wrap"><table><thead><tr>{setup && <th scope="col">Include</th>}<th scope="col">Table / columns</th><th scope="col">Replica identity</th><th scope="col">Publications</th></tr></thead><tbody>{tables.map((table) => <tr key={table.id}>
        {setup && <td><input type="checkbox" aria-label={`Include ${tableName(table)}`} checked={selected.includes(table.id)} disabled={!selectableTable(table)} onChange={(event) => setSelected(event.target.checked ? [...selected, table.id] : selected.filter((id) => id !== table.id))} /></td>}
        <td><code>{tableName(table)}</code>{!selectableTable(table) && <p className="field-help">Requires a different source layout: not an ordinary permanent table without inheritance.</p>}<details><summary>{table.column_count} columns</summary><ul className="source-columns">{table.columns.map((column) => <li key={column.name}><code>{column.name}</code> <span className="muted">{column.type}{column.nullable ? " · nullable" : ""}{column.generated ? " · generated" : ""}</span></li>)}</ul>{table.column_count > table.columns.length && <p className="field-help">Only the first 64 columns are shown.</p>}</details></td>
        <td>{({ f: "Full", d: "Default", i: "Index", n: "Nothing" })[table.replica_identity] || "Unknown"}</td>
        <td>{table.publications.length ? table.publications.map((value) => <div key={value.name}><code>{value.name}</code>{(value.row_filter || value.column_list) && <span className="field-help"> · filtered or column-limited</span>}</div>) : <span className="muted">None</span>}</td>
      </tr>)}</tbody></table></div>}
      {setup ? <div className="publication-setup"><h2>Publication setup SQL</h2><label>New publication name<input value={name} onChange={(event) => setName(event.target.value)} /></label><p className="field-help">Select tables above. Run this SQL in this connection’s database as the table owner or a database administrator. ALTER TABLE takes locks; REPLICA IDENTITY FULL can increase WAL volume and affects other replication consumers. Review before running. Pgderive does not execute this SQL.</p><p className="field-help">Selection is cleared when searching or refreshing, so the generated SQL always uses the currently displayed catalog snapshot.</p>{plan.sql ? <CopySql key={plan.sql} sql={plan.sql} /> : <p role="status">{plan.error}</p>}</div> : <>
        {identitySql && <div className="publication-setup"><p>These source tables need full replica identity. Run as their owner or administrator; this takes table locks and can increase WAL volume for other replication consumers.</p><CopySql key={identitySql} sql={"BEGIN;\nSET LOCAL lock_timeout = '5s';\n" + identitySql + "\nCOMMIT;"} /></div>}
        {setupLink && <Link to={setupLink}>Configure a dedicated publication in Sources →</Link>}
      </>}
    </>}
  </section>;
}
