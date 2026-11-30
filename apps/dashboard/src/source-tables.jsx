import { ChevronDown, RefreshCw } from "lucide-react";
import { CopyButton, InfoTip, RelativeTime } from "./console-controls.jsx";
import React, { useState } from "react";
import { useObservationClock, useResource } from "./resources.js";
import { publicationSetup, replicaIdentitySql, selectableTable, quoteIdentifier } from "./publication-setup.js";

export function CopySql({ sql }) {
  return <div className="setup-sql"><div className="section-heading"><strong>SQL</strong><CopyButton value={sql} label="Copy SQL" /></div><pre className="sql-panel">{sql}</pre></div>;
}

function displayTableName(table) {
  return [table.schema, table.name].map((part) => /^[a-z_][a-z0-9_$]*$/.test(part) ? part : quoteIdentifier(part)).join(".");
}

export function SourceTables({ path, setup = false }) {
  useObservationClock();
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
  const tableControls = <span className="inline-label">
    <InfoTip label="About source tables">Only tables with schema USAGE and table-level SELECT access are listed. System and engine schemas are excluded.</InfoTip>
    <button type="button" className="secondary icon-button" aria-label="Refresh tables" title="Refresh tables" onClick={() => { setSelected([]); setRefresh((current) => current + 1); }}><RefreshCw /></button>
  </span>;
  return <section className="source-tables">
    {setup && <h2>Source tables</h2>}
    {setup && <label>Search tables<input type="search" value={search} onChange={(event) => { setSearch(event.target.value); setSelected([]); }} placeholder="Schema or table name" /></label>}
    <div className="source-heading">
      {catalog ? <p className="field-help">Database {catalog.database} · observed <RelativeTime value={catalog.observed_at} /> · {tables.length} {tables.length === 1 ? "table" : "tables"}</p>
        : error ? <p role="alert">{error}</p> : <p role="status">Loading source tables…</p>}
      {tableControls}
    </div>
    {catalog && <>
      {catalog.truncated && <p className="field-help">Only the first 200 matches are shown. Narrow the search to find more tables.</p>}
      {scopeWarning && <p role="alert">This publication uses scope, filters, column lists, or operation settings outside the engine’s full-table publication contract. Create a dedicated publication in Sources.</p>}
      {tables.length === 0 ? <p>No readable tables found{selectedPublication ? " in this publication" : ""}.</p> : <div className="table-wrap"><table><thead><tr>{setup && <th scope="col">Include</th>}<th scope="col">Table / columns</th><th scope="col">Replica identity</th>{!selectedPublication && <th scope="col">Publications</th>}</tr></thead><tbody>{tables.map((table) => <tr key={table.id}>
        {setup && <td><input type="checkbox" aria-label={`Include ${displayTableName(table)}`} checked={selected.includes(table.id)} disabled={!selectableTable(table)} onChange={(event) => setSelected(event.target.checked ? [...selected, table.id] : selected.filter((id) => id !== table.id))} /></td>}
        <td><code>{displayTableName(table)}</code>{!selectableTable(table) && <p className="field-help">Requires a different source layout: not an ordinary permanent table without inheritance.</p>}<details><summary className="chevron-summary"><ChevronDown />{table.column_count} columns</summary><ul className="source-columns">{table.columns.map((column) => <li key={column.name}><code>{column.name}</code> <span className="muted">{column.type}{column.nullable ? " · nullable" : ""}{column.generated ? " · generated" : ""}</span></li>)}</ul>{table.column_count > table.columns.length && <p className="field-help">Only the first 64 columns are shown.</p>}</details></td>
        <td>{({ f: "Full", d: "Default", i: "Index", n: "Nothing" })[table.replica_identity] || "Unknown"}</td>
        {!selectedPublication && <td>{table.publications.length ? table.publications.map((value) => <div key={value.name}><code>{value.name}</code>{(value.row_filter || value.column_list) && <span className="field-help"> · filtered or column-limited</span>}</div>) : <span className="muted">None</span>}</td>}
      </tr>)}</tbody></table></div>}
      {setup ? <div className="publication-setup"><h2>Publication setup SQL</h2><label>New publication name<input value={name} onChange={(event) => setName(event.target.value)} /></label><p className="field-help inline-label">Select tables to generate SQL. <InfoTip label="Publication SQL safety">Run as the table owner or administrator. ALTER TABLE takes locks; REPLICA IDENTITY FULL may increase WAL and affect other consumers. Searching or refreshing clears the selection. Pgderive does not execute this SQL.</InfoTip></p>{plan.sql ? <CopySql key={plan.sql} sql={plan.sql} /> : <p role="status">{plan.error}</p>}</div> : <>
        {identitySql && <div className="publication-setup"><p>These source tables need full replica identity. Run as their owner or administrator; this takes table locks and can increase WAL volume for other replication consumers.</p><CopySql key={identitySql} sql={"BEGIN;\nSET LOCAL lock_timeout = '5s';\n" + identitySql + "\nCOMMIT;"} /></div>}
      </>}
    </>}
  </section>;
}
