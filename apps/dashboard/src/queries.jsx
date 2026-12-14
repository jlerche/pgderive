import { ChevronDown, ChevronRight, Database, Plus } from "lucide-react";
import { ChoiceField, CopyButton, InfoTip } from "./console-controls.jsx";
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
  const preferredConnection = selected || String(connections?.[0]?.id ?? "");
  const connectionId = connections?.some(({ id }) => String(id) === preferredConnection) ? preferredConnection : "";
  const [sql, setSql] = useState("");
  const [pending, setPending] = useState(false);
  const [error, setError] = useState("");
  async function create(event) {
    event.preventDefault();
    if (pending) return;
    const fields = Object.fromEntries(new FormData(event.currentTarget));
    if (!fields.connection_id || !fields.publication) {
      setError("Choose a connection and source publication.");
      return;
    }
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
    <h1>New query</h1><p className="muted">Pgderive will build the initial result and keep it up to date as your data changes.</p>
    {loadError && <p role="alert">{loadError}</p>}
    {!connections && !loadError && <p role="status">Loading connections…</p>}
    {connections?.length === 0 && <div className="empty-state"><Database className="empty-icon" /><h2>Add a connection first</h2><p>A query needs a PostgreSQL connection.</p><Link className="button" to={base + "/connections/new"}><Plus />Add connection</Link></div>}
    {connections?.length > 0 && <form onSubmit={create}>
      <fieldset className="query-fields" disabled={pending}>
        <div className="form-columns">
          <label>Query name<input name="name" maxLength={100} placeholder="Product totals" required /></label>
          <ChoiceField label="Connection" name="connection_id" value={connectionId} disabled={pending} placeholder="Choose a connection"
            onChange={(value) => { setSelected(value); setError(""); }}
            options={connections.map(({ id, name }) => ({ value: String(id), label: name }))} />
        </div>
        {connectionId && <Publication key={connectionId} disabled={pending} path={`/api/v1/organizations/${organizationId}/connections/${connectionId}/publications`} /> }
        <div className="sql-editor-field"><span className="field-label">SQL</span>
          <Suspense fallback={<div className="editor-loading" role="status">Loading SQL editor…</div>}>
            <SqlEditor value={sql} onChange={(value) => { setSql(value); setError(""); }} disabled={pending} diagnostic={error?.diagnostic} describedBy={error ? "sql-editor-help query-error" : "sql-editor-help"} />
          </Suspense>
          <input type="hidden" name="sql" value={sql} />
          <span className="field-help" id="sql-editor-help"><a href="/support/sql" target="_blank" rel="noopener">PostgreSQL syntax</a> · ⌘/Ctrl+Enter to create · 64 KiB maximum</span>
        </div>
      </fieldset>
      <p className="field-help">Each query creates a logical replication slot. Paused and failed queries can retain WAL until disk fills. Check the source retention limit before starting. Slot loss requires a rebuild.</p>
      <QueryError error={error} sql={sql} id="query-error" connectionHref={base + "/connections/" + connectionId} />
      <div className="form-actions"><button disabled={pending || !connectionId}>{pending ? "Creating query…" : "Create query"}</button><Link to={base + "/queries"}>Cancel</Link></div>
    </form>}
  </div>;
}

function Publication({ path, disabled }) {
  const { base } = useOutletContext();
  const [selected, setSelected] = useState("");
  const { items, error } = useResource(path);
  const publication = items?.includes(selected) ? selected : items?.[0] ?? "";
  const setupLink = base + "/connections/" + path.split("/").at(-2) + "?view=sources";
  return <div className="publication-picker">
    <ChoiceField label="Source publication" name="publication" value={publication} onChange={setSelected}
      disabled={disabled} options={(items ?? []).map((name) => ({ value: name, label: name }))}
      placeholder={error ? "Could not load publications" : items ? "No publications available" : "Loading…"} />
    {error && <span role="alert">Check that the connection can reach PostgreSQL.</span>}
    {items?.length === 0 && <span role="alert">A publication with REPLICA IDENTITY FULL is required.</span>}
    <details><summary className="chevron-summary"><ChevronDown />Tables in this publication</summary>
      {publication && <SourceTables key={publication} path={path.replace(/publications$/, "sources") + "?publication=" + encodeURIComponent(publication)} />}
      <Link to={setupLink}>Source tables and publication setup <ChevronRight /></Link>
    </details>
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
      {view === "overview" && <OperationalOverview key={path} query={query} requestedAt={requestedAt} requestError={error} user={user} />}
      {view === "results" && <QueryResults key={path} path={path + "/results"} queryId={query.id} />}
      {view === "sql" && <section><div className="section-heading"><h2>{query.pending_definition ? "Last completed definition" : "SQL"}</h2><CopyButton value={query.sql} label="Copy SQL" /></div>
        <Suspense fallback={<p role="status">Loading SQL…</p>}><SqlEditor value={query.sql} readOnly /></Suspense></section>}
    </>}
  </>;
}

function ConnectionLink({ query, base }) {
  return <div className="query-connection"><Link to={base + "/connections/" + query.connection_id}><Database />{query.connection_name}</Link>{query.publication && <><span aria-hidden="true">·</span><span>Publication <code>{query.publication}</code></span></>}</div>;
}
