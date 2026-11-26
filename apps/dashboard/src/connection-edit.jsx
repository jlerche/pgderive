import React, { useState } from "react";
import { Link, useNavigate, useOutletContext, useParams } from "react-router-dom";
import { request } from "./request.js";
import { useDetailName, useMounted, useResource } from "./resources.js";

export function ConnectionEdit({ deleting = false }) {
  const { organizationId, base } = useOutletContext();
  const { connectionId } = useParams();
  const path = `/api/v1/organizations/${organizationId}/connections/${connectionId}`;
  const { items: connection, error } = useResource(path);
  useDetailName(connection?.name);
  return <>
    {error && <p role="alert">{error}</p>}
    {!connection && !error && <p role="status">Loading connection…</p>}
    {connection && <ConnectionForm key={path + deleting} connection={connection} path={path} base={base} deleting={deleting} />}
  </>;
}

function ConnectionForm({ connection, path, base, deleting }) {
  const navigate = useNavigate();
  const mounted = useMounted();
  const [name, setName] = useState(connection.name);
  const [replace, setReplace] = useState(false);
  const [dsn, setDsn] = useState("");
  const [confirmation, setConfirmation] = useState("");
  const [pending, setPending] = useState(false);
  const [error, setError] = useState("");
  const assigned = connection.query_count > 0;
  const detail = base + "/connections/" + connection.id;
  async function submit(event) {
    event.preventDefault();
    if (pending || (deleting && (assigned || confirmation !== connection.name))) return;
    setPending(true); setError("");
    try {
      await request(path + (deleting ? "/delete" : ""), deleting ? { revision: connection.revision }
        : { name, revision: connection.revision, ...(replace ? { dsn } : {}) });
      if (mounted.current) navigate(deleting ? base + "/connections" : detail);
    } catch (failure) { if (mounted.current) setError(failure.message); }
    finally { if (mounted.current) setPending(false); }
  }
  return <div className="form-page">
    <h1>{deleting ? "Delete connection" : "Edit connection"}</h1>
    <p className="muted">{connection.endpoint?.host}:{connection.endpoint?.port} / {connection.endpoint?.database}</p>
    {assigned && <p>This connection has {connection.query_count} assigned {connection.query_count === 1 ? "query" : "queries"}. Remove them before replacing its URL or deleting it. You can still rename the connection. <Link to={detail + "?view=queries"}>View queries</Link></p>}
    <form onSubmit={submit}>
      {deleting ? <>
        <p>Deleting removes the saved connection configuration. PostgreSQL source tables are preserved. This cannot be undone.</p>
        {!assigned && <label>Type <strong>{connection.name}</strong> to confirm<input value={confirmation} onChange={(event) => setConfirmation(event.target.value)} autoComplete="off" disabled={pending} required /></label>}
      </> : <fieldset disabled={pending} className="query-fields">
        <label>Connection name<input value={name} onChange={(event) => setName(event.target.value)} maxLength={100} required /></label>
        {!assigned && <>
          <label className="replacement-toggle"><input type="checkbox" checked={replace} onChange={(event) => { setReplace(event.target.checked); setDsn(""); }} />Replace PostgreSQL URL</label>
          {replace && <label>New PostgreSQL URL<input type="password" value={dsn} onChange={(event) => setDsn(event.target.value)} autoComplete="off" maxLength={2048} placeholder="postgresql://user:password@host:5432/database" required /><span className="field-help">The replacement is checked automatically before saving. The existing URL is never returned to your browser.</span></label>}
        </>}
      </fieldset>}
      {error && <p role="alert">{error}</p>}
      <div className="form-actions"><button className={deleting ? "danger-button" : undefined} disabled={pending || (deleting && (assigned || confirmation !== connection.name))}>{pending ? "Saving…" : deleting ? "Delete connection" : "Save connection"}</button><Link to={detail}>Cancel</Link></div>
    </form>
  </div>;
}
