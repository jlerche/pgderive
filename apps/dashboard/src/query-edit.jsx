import React, { lazy, Suspense, useState } from "react";
import { Link, useNavigate, useOutletContext, useParams } from "react-router-dom";
import { InfoTip } from "./console-controls.jsx";
import { QueryError } from "./query-error.jsx";
import { request } from "./request.js";
import { useDetailName, useMounted, useResource } from "./resources.js";

const SqlEditor = lazy(() => import("./sql-editor.jsx"));

export function QueryEdit({ deleting = false }) {
  const { organizationId, base } = useOutletContext();
  const { queryId } = useParams();
  const path = `/api/v1/organizations/${organizationId}/queries/${queryId}`;
  const { items: query, error } = useResource(path);
  useDetailName(query?.name);
  return <>
    {error && <p role="alert">{error}</p>}
    {!query && !error && <p role="status">Loading query…</p>}
    {query && <EditForm key={path + deleting} query={query} path={path} base={base} deleting={deleting} />}
  </>;
}

export function EditForm({ query, path, base, deleting, onCancel, pendingRef }) {
  const navigate = useNavigate();
  const mounted = useMounted();
  const [name, setName] = useState(query.name);
  const [sql, setSql] = useState(query.sql);
  const [confirmation, setConfirmation] = useState("");
  const [pending, setPending] = useState(false);
  const [error, setError] = useState("");
  const available = ["running", "provisioning", "paused", "failed"].includes(query.state) && (deleting || query.operation === "run");
  const detail = base + "/queries/" + query.id;
  async function submit(event) {
    event.preventDefault();
    if (pending || !available || (deleting && confirmation !== query.name)) return;
    if (!deleting && (!sql.trim() || new TextEncoder().encode(sql).length > 65536)) {
      setError("Enter SQL within the 64 KiB limit."); return;
    }
    if (pendingRef) pendingRef.current = true;
    setPending(true); setError("");
    try {
      await request(path + (deleting ? "/actions" : "/rebuild"), deleting
        ? { action: "delete", generation: query.generation }
        : { name, sql, generation: query.generation });
      if (mounted.current) navigate(deleting ? base + "/queries" : detail);
    } catch (failure) { if (mounted.current) setError(failure); }
    finally {
      if (pendingRef) pendingRef.current = false;
      if (mounted.current) setPending(false);
    }
  }
  return <div className="form-page query-editor">
    <h1 id={onCancel ? "delete-query-title" : undefined}>{deleting ? "Delete query" : "Edit query"}</h1>
    <p className="muted">{query.connection_name} · Publication <code>{query.publication}</code></p>
    {!available ? <p role="status">Another query operation is pending. <Link to={detail}>Return to the query</Link>.</p> : <form onSubmit={submit}>
      {deleting ? <>
        <p>The worker will stop, then Pgderive will remove the query’s destination results, replication slots, and engine state. Source tables are preserved. This cannot be undone.</p>
        <label>Type <strong>{query.name}</strong> to confirm<input value={confirmation} onChange={(event) => setConfirmation(event.target.value)} autoComplete="off" disabled={pending} required /></label>
      </> : <>
        <p className="field-help inline-label">Saving rebuilds the query. <InfoTip label="About rebuilding">The worker stops and builds a new snapshot. The existing result remains until cutover. Changing columns replaces the destination table, so consumers must rediscover its schema and resnapshot. Dependencies may prevent cleanup.</InfoTip></p>
        <fieldset className="query-fields" disabled={pending}>
          <label>Query name<input value={name} onChange={(event) => setName(event.target.value)} maxLength={100} required /></label>
          <div className="sql-editor-field"><span className="field-label">SQL</span>
            <Suspense fallback={<p role="status">Loading SQL editor…</p>}><SqlEditor value={sql} onChange={(value) => { setSql(value); setError(""); }} disabled={pending} diagnostic={error?.diagnostic} describedBy={error ? "edit-help edit-error" : "edit-help"} /></Suspense>
            <span id="edit-help" className="field-help">PostgreSQL syntax · ⌘/Ctrl+Enter to save and rebuild · 64 KiB maximum</span>
          </div>
        </fieldset>
      </>}
      <QueryError error={error} sql={deleting ? undefined : sql} id="edit-error" connectionHref={base + "/connections/" + query.connection_id} />
      <div className="form-actions"><button className={deleting ? "danger-button" : undefined} disabled={pending || (deleting && confirmation !== query.name)}>{pending ? "Requesting…" : deleting ? "Delete query" : "Save and rebuild"}</button>{onCancel ? <button type="button" className="secondary" onClick={onCancel} disabled={pending}>Cancel</button> : <Link to={detail}>Cancel</Link>}</div>
    </form>}
  </div>;
}
