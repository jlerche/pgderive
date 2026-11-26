import React, { lazy, Suspense, useState } from "react";
import { Link, useNavigate, useOutletContext, useParams, useSearchParams } from "react-router-dom";
import { QueryActions } from "./query-actions.jsx";
import { OperationalOverview, timestamp } from "./operational.jsx";
import { StatusBadge } from "./status.jsx";
import { isNumeric, resultValue } from "./result-values.js";
import { useDetailName } from "./resources.js";
import { request } from "./request.js";
import { useMounted, useResource, useLiveResource } from "./resources.js";

const SqlEditor = lazy(() => import("./sql-editor.jsx"));

export function Queries({ connectionId = null }) {
  const { organizationId, base } = useOutletContext();
  const { value: allItems, error } = useLiveResource(`/api/v1/organizations/${organizationId}/queries`);
  const items = allItems?.filter((query) => connectionId == null || String(query.connection_id) === String(connectionId));
  return <>
    <div className="page-heading"><div>{connectionId ? <h2>Queries</h2> : <h1>Queries</h1>}</div>
      <Link className="button" to={base + "/queries/new" + (connectionId ? "?connection=" + connectionId : "")}>New query</Link></div>
    {error && <p role="alert">{error}</p>}
    {!items && !error && <p role="status">Loading queries…</p>}
    {items?.length === 0 && <div className="empty-state"><h2>Create your first query</h2><p>Choose a connection and write the SQL you want pgderive to maintain.</p><Link to={base + "/queries/new" + (connectionId ? "?connection=" + connectionId : "")}>New query →</Link></div>}
    {items?.length > 0 && <div className="table-wrap"><table><thead><tr><th>Name</th><th>Status</th></tr></thead>
      <tbody>{items.map((query) => <tr key={query.id}><td><Link to={base + "/queries/" + query.id}>{query.name}</Link>{!connectionId && <ConnectionLink query={query} base={base} />}</td><td><StatusBadge state={query.state} /></td></tr>)}</tbody>
    </table></div>}
  </>;
}

export function NewQuery() {
  const { organizationId } = useOutletContext();
  const { items: connections, error } = useResource(`/api/v1/organizations/${organizationId}/connections`);
  return <QueryForm key={organizationId} connections={connections} loadError={error} />;
}

function QueryForm({ connections, loadError }) {
  const { organizationId, base } = useOutletContext();
  const navigate = useNavigate();
  const mounted = useMounted();
  const [search] = useSearchParams();
  const [selected, setSelected] = useState(search.get("connection") || "");
  const connectionId = selected || String(connections?.[0]?.id || "");
  const [sql, setSql] = useState("");
  const [pending, setPending] = useState(false);
  const [error, setError] = useState("");
  async function create(event) {
    event.preventDefault();
    if (pending) return;
    const fields = Object.fromEntries(new FormData(event.currentTarget));
    if (!sql.trim() || new TextEncoder().encode(sql).length > 65536) {
      setError("Enter SQL within the 64 KiB limit.");
      return;
    }
    setPending(true); setError("");
    try {
      const query = await request(`/api/v1/organizations/${organizationId}/queries`, {
        ...fields, connection_id: Number(fields.connection_id),
      });
      if (mounted.current) navigate(base + "/queries/" + query.id);
    } catch (failure) { if (mounted.current) setError(failure.message); }
    finally { if (mounted.current) setPending(false); }
  }
  return <div className="form-page query-editor">
    <Link className="back-link" to={base + "/queries"}>← Queries</Link>
    <h1>New query</h1><p className="muted">pgderive will build the initial result and keep it up to date as your data changes.</p>
    {loadError && <p role="alert">{loadError}</p>}
    {!connections && !loadError && <p role="status">Loading connections…</p>}
    {connections?.length === 0 && <div className="empty-state"><h2>Add a connection first</h2><p>A query needs a PostgreSQL connection.</p><Link className="button" to={base + "/connections/new"}>Add connection</Link></div>}
    {connections?.length > 0 && <form onSubmit={create}>
      <fieldset className="query-fields" disabled={pending}>
        <div className="form-columns">
          <label>Query name<input name="name" maxLength={100} placeholder="Product totals" required /></label>
          <label>Connection<select name="connection_id" value={connectionId} onChange={(event) => { setSelected(event.target.value); setError(""); }} required>{connections.map(({ id, name }) => <option key={id} value={id}>{name}</option>)}</select></label>
        </div>
        <Publication key={connectionId} path={`/api/v1/organizations/${organizationId}/connections/${connectionId}/publications`} />
        <div className="sql-editor-field"><span className="field-label">SQL</span>
          <Suspense fallback={<div className="editor-loading" role="status">Loading SQL editor…</div>}>
            <SqlEditor value={sql} onChange={(value) => { setSql(value); setError(""); }} disabled={pending} describedBy={error ? "sql-editor-help query-error" : "sql-editor-help"} />
          </Suspense>
          <input type="hidden" name="sql" value={sql} />
          <span className="field-help" id="sql-editor-help">PostgreSQL syntax · ⌘/Ctrl+Enter to create · 64 KiB maximum</span>
        </div>
      </fieldset>
      {error && <p role="alert" id="query-error" className="query-error">{error}</p>}
      <div className="form-actions"><button disabled={pending}>{pending ? "Creating query…" : "Create query"}</button><Link to={base + "/queries"}>Cancel</Link></div>
    </form>}
  </div>;
}

function Publication({ path }) {
  const { items, error } = useResource(path);
  return <label>Source publication
    <select name="publication" required>
      {!items?.length && <option value="">{error ? "Could not load publications" : items ? "No publications available" : "Loading…"}</option>}
      {items?.map((name) => <option key={name} value={name}>{name}</option>)}
    </select>
    <span className="muted">Choose the PostgreSQL publication containing this query’s source tables.</span>
    {error && <span role="alert">Check that the connection can reach PostgreSQL.</span>}
    {items?.length === 0 && <span role="alert">Set up a publication with REPLICA IDENTITY FULL on its tables before creating a query.</span>}
  </label>;
}

export function QueryDetail() {
  const { organizationId, base, user } = useOutletContext();
  const [search] = useSearchParams();
  const view = ["overview", "results", "sql"].includes(search.get("view")) ? search.get("view") : "overview";
  const { queryId } = useParams();
  const path = `/api/v1/organizations/${organizationId}/queries/${queryId}`;
  const { value: query, error, requestedAt } = useLiveResource(path);
  useDetailName(query?.name);
  return <>
    {error && <p role="alert">{error}</p>}
    {!query && !error && <p role="status">Loading query…</p>}
    {query && <>
      <div className="page-heading"><h1>{query.name}</h1><div className="query-header-actions"><StatusBadge state={query.state} /><QueryActions key={path} query={query} path={path} /></div></div>
      <ConnectionLink query={query} base={base} />
      {query.state === "provisioning" && <p role="status">Preparing your query and building the initial result. This page updates automatically.</p>}
      {query.state === "recovering" && <p role="status">Waiting for the query worker to reconnect. Results may be behind the source.</p>}
      {query.state === "failed" && <section className="query-failure" role="alert"><h2>{query.operation === "delete" ? "Deletion stopped" : query.operation === "rebuild" ? "Rebuild stopped" : "Query stopped"}</h2><p>{query.error}</p><p className="field-help">Fix the source or permission issue, then retry. Retry continues the requested operation; incompatible query state requires an explicit rebuild.</p></section>}
      {query.state === "rebuilding" && <p role="status">Stopping maintenance and building a fresh snapshot. The previous result remains available until cutover. This page updates automatically.</p>}
      {query.state === "deleting" && <p role="status">Stopping the worker and removing query-owned results, replication slots, and engine state. Source tables are preserved.</p>}
      {query.pending_definition && <section className="query-failure"><h2>Requested replacement: {query.pending_definition.name}</h2><pre className="sql-panel">{query.pending_definition.sql}</pre><p className="field-help">This operation is pending. A failed rebuild may already have published the replacement while cleanup is unfinished. Retry continues the same operation; Delete removes all generations.</p></section>}
      {query.state === "pausing" && <p role="status">Finishing in-flight work and confirming the worker has stopped. If the source is unavailable, pause confirmation may take longer.</p>}
      {query.state === "paused" && <p className="muted">Paused. Existing results and the replication slot are retained. PostgreSQL may continue retaining WAL until you resume.</p>}
      {query.state === "running" && <p className="muted">The query worker is running. Overview shows source progress and engine health.</p>}
      <nav className="detail-tabs" aria-label="Query sections">{["overview", "results", "sql"].map((item) =>
        <Link key={item} to={"?view=" + item} aria-current={view === item ? "page" : undefined}>{item === "sql" ? "SQL" : item === "results" ? "Results" : "Overview"}</Link>)}</nav>
      {view === "overview" && <OperationalOverview key={path} query={query} path={path} requestedAt={requestedAt} requestError={error} user={user} />}
      {view === "results" && <><p className="field-help">{query.state !== "running" ? "The worker is not running. This view shows the last committed snapshot when one is available." : ""}</p><QueryResults key={path} path={path + "/results"} /></>}
      {view === "sql" && <><h2>{query.pending_definition ? "Last completed definition" : "SQL"}</h2><pre className="sql-panel">{query.sql}</pre></>}
    </>}
  </>;
}

function QueryResults({ path }) {
  const { value: result, error } = useLiveResource(path);
  return <section className="query-results"><h2>Results</h2>
    <p className="muted">Sample of the latest committed result, refreshed automatically. Up to 100 rows.</p>
    {error && <p role="alert">{error}</p>}
    {!result && !error && <p role="status">Loading results…</p>}
    {result && !result.ready && <p>No committed result is available yet.</p>}
    {result?.ready && <>
      <p className="field-help">{result.rows.length} sample rows · snapshot {timestamp(result.measured_at)} · source position <code>{result.end_lsn}</code></p>
      {result.rows.length === 0 ? <p>No result rows yet.</p> : <div className="table-wrap"><table>
        <thead><tr>{result.columns.map((column) => <th key={column.name} className={isNumeric(column.type) ? "numeric" : undefined}>{column.name}<span className="result-column-type">{column.type}</span></th>)}</tr></thead>
        <tbody>{result.rows.map((row, index) => <tr key={index}>{result.columns.map((column) => <td key={column.name} className={isNumeric(column.type) ? "numeric" : undefined}>{row[column.name] == null ? <span className="muted">NULL</span> : resultValue(row[column.name], column.type)}</td>)}</tr>)}</tbody>
      </table></div>}
      {result.has_more && <p className="muted">Showing the first 100 rows.</p>}
    </>}
  </section>;
}

function ConnectionLink({ query, base }) {
  return <div className="query-connection"><Link to={base + "/connections/" + query.connection_id}>{query.connection_name}</Link></div>;
}
