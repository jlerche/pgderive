import { ChevronDown, ChevronRight, Plug, Plus } from "lucide-react";
import { CopyButton, InfoTip } from "./console-controls.jsx";
import React, { lazy, Suspense, useState } from "react";
import { Link, useNavigate, useOutletContext, useParams, useSearchParams } from "react-router-dom";
import { SourceTables } from "./source-tables.jsx";
import { QueryActions } from "./query-actions.jsx";
import { OperationalOverview } from "./operational.jsx";
import { StatusBadge } from "./status.jsx";
import { QueryError } from "./query-error.jsx";
import { QueryResults } from "./query-results.jsx";
import { useDetailName } from "./resources.js";
import { request } from "./request.js";
import { useMounted, useResource, useLiveResource } from "./resources.js";

const SqlEditor = lazy(() => import("./sql-editor.jsx"));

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
    } catch (failure) { if (mounted.current) setError(failure); }
    finally { if (mounted.current) setPending(false); }
  }
  return <div className="form-page query-editor">
    <h1>New query</h1><p className="muted">pgderive will build the initial result and keep it up to date as your data changes.</p>
    {loadError && <p role="alert">{loadError}</p>}
    {!connections && !loadError && <p role="status">Loading connections…</p>}
    {connections?.length === 0 && <div className="empty-state"><h2>Add a connection first</h2><p>A query needs a PostgreSQL connection.</p><Link className="button" to={base + "/connections/new"}><Plus />Add connection</Link></div>}
    {connections?.length > 0 && <form onSubmit={create}>
      <fieldset className="query-fields" disabled={pending}>
        <div className="form-columns">
          <label>Query name<input name="name" maxLength={100} placeholder="Product totals" required /></label>
          <label>Connection<select name="connection_id" value={connectionId} onChange={(event) => { setSelected(event.target.value); setError(""); }} required>{connections.map(({ id, name }) => <option key={id} value={id}>{name}</option>)}</select></label>
        </div>
        <Publication key={connectionId} path={`/api/v1/organizations/${organizationId}/connections/${connectionId}/publications`} />
        <div className="sql-editor-field"><span className="field-label">SQL</span>
          <Suspense fallback={<div className="editor-loading" role="status">Loading SQL editor…</div>}>
            <SqlEditor value={sql} onChange={(value) => { setSql(value); setError(""); }} disabled={pending} diagnostic={error?.diagnostic} describedBy={error ? "sql-editor-help query-error" : "sql-editor-help"} />
          </Suspense>
          <input type="hidden" name="sql" value={sql} />
          <span className="field-help" id="sql-editor-help">PostgreSQL syntax · ⌘/Ctrl+Enter to create · 64 KiB maximum</span>
        </div>
      </fieldset>
      <QueryError error={error} sql={sql} id="query-error" connectionHref={base + "/connections/" + connectionId} />
      <div className="form-actions"><button disabled={pending}>{pending ? "Creating query…" : "Create query"}</button><Link to={base + "/queries"}>Cancel</Link></div>
    </form>}
  </div>;
}

function Publication({ path }) {
  const { base } = useOutletContext();
  const [selected, setSelected] = useState("");
  const { items, error } = useResource(path);
  const publication = selected || items?.[0] || "";
  return <div className="publication-picker"><label>Source publication
    <select name="publication" value={publication} onChange={(event) => setSelected(event.target.value)} required>
      {!items?.length && <option value="">{error ? "Could not load publications" : items ? "No publications available" : "Loading…"}</option>}
      {items?.map((name) => <option key={name} value={name}>{name}</option>)}
    </select>
    <span className="muted">Choose the PostgreSQL publication containing this query’s source tables.</span>
    {error && <span role="alert">Check that the connection can reach PostgreSQL.</span>}
    {items?.length === 0 && <span role="alert">Set up a publication with REPLICA IDENTITY FULL on its tables before creating a query.</span>}
  </label>
    <Link to={base + "/connections/" + path.split("/").at(-2) + "?view=sources"}>Source tables and publication setup <ChevronRight /></Link>
    {publication && <details><summary className="chevron-summary"><ChevronDown />Tables and columns</summary><SourceTables key={publication} path={path.replace(/publications$/, "sources") + "?publication=" + encodeURIComponent(publication)} setupLink={base + "/connections/" + path.split("/").at(-2) + "?view=sources"} /></details>}
  </div>;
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
      <div className="page-heading"><div><h1>{query.name}</h1><ConnectionLink query={query} base={base} /></div><div className="query-header-actions"><StatusBadge state={query.state} /><QueryActions key={path} query={query} path={path} /></div></div>
      {query.state === "failed" && <section className="query-failure"><h2>{query.operation === "delete" ? "Deletion stopped" : query.operation === "rebuild" ? "Rebuild stopped" : "Query stopped"}</h2><QueryError error={{ message: query.error, diagnostic: query.error_diagnostic }} connectionHref={base + "/connections/" + query.connection_id} /><InfoTip label="Retry and rebuild guidance">Retry continues the current operation. Incompatible query state requires an explicit rebuild.</InfoTip></section>}
      {query.pending_definition && <section className="query-failure"><h2>Requested replacement: {query.pending_definition.name}</h2><pre className="sql-panel">{query.pending_definition.sql}</pre><p className="field-help inline-label">Replacement pending <InfoTip label="About the pending replacement">A failed rebuild may have published the replacement before cleanup stopped. Retry continues the operation; Delete removes all generations.</InfoTip></p></section>}
      <nav className="detail-tabs" aria-label="Query sections">{["overview", "results", "sql"].map((item) =>
        <Link key={item} to={"?view=" + item} aria-current={view === item ? "page" : undefined}>{item === "sql" ? "SQL" : item === "results" ? "Results" : "Overview"}</Link>)}</nav>
      {view === "overview" && <OperationalOverview key={path} query={query} path={path} requestedAt={requestedAt} requestError={error} user={user} />}
      {view === "results" && <QueryResults key={path} path={path + "/results"} queryId={query.id} />}
      {view === "sql" && <section><div className="section-heading"><h2>{query.pending_definition ? "Last completed definition" : "SQL"}</h2><CopyButton value={query.sql} label="Copy SQL" /></div>
        <Suspense fallback={<p role="status">Loading SQL…</p>}><SqlEditor value={query.sql} readOnly /></Suspense></section>}
    </>}
  </>;
}

function ConnectionLink({ query, base }) {
  return <div className="query-connection"><Link to={base + "/connections/" + query.connection_id}><Plug />{query.connection_name}</Link>{query.publication && <><span aria-hidden="true">·</span><span>Publication <code>{query.publication}</code></span></>}</div>;
}
