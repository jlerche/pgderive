import React, { useState } from "react";
import { Link, useNavigate, useOutletContext, useParams } from "react-router-dom";
import { ConnectionInput } from "./connection-input.jsx";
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
  const [confirmation, setConfirmation] = useState("");
  const [pending, setPending] = useState(false);
  const [error, setError] = useState("");
  const assigned = connection.query_count > 0;
  const detail = base + "/connections/" + connection.id;
  async function submit(event) {
    event.preventDefault();
    if (pending || (deleting && (assigned || confirmation !== connection.name))) return;
    const dsn = new FormData(event.currentTarget).get("dsn");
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
    {assigned && <p>This connection has {connection.query_count} assigned {connection.query_count === 1 ? "query" : "queries"}. You can rename it or rotate its password. Remove assigned queries before changing its endpoint, role or transport, or deleting it. <Link to={detail + "?view=queries"}>View queries</Link></p>}
    <form onSubmit={submit}>
      {deleting ? <>
        <p>Deleting removes the saved connection configuration. PostgreSQL source tables are preserved. This cannot be undone.</p>
        {!assigned && <label>Type <strong>{connection.name}</strong> to confirm<input value={confirmation} onChange={(event) => setConfirmation(event.target.value)} autoComplete="off" disabled={pending} required /></label>}
      </> : <fieldset disabled={pending} className="query-fields">
        <label>Connection name<input value={name} onChange={(event) => setName(event.target.value)} maxLength={100} required /></label>
        {!assigned && <>
          <label className="replacement-toggle"><input type="checkbox" checked={replace} onChange={(event) => { setReplace(event.target.checked); }} />Replace connection settings</label>
          {replace && <ConnectionInput endpoint={connection.endpoint} />}
        </>}
      </fieldset>}
      {error && <p role="alert">{error}</p>}
      <div className="form-actions"><button className={deleting ? "danger-button" : undefined} disabled={pending || (deleting && (assigned || confirmation !== connection.name))}>{pending ? "Saving…" : deleting ? "Delete connection" : "Save connection"}</button><Link to={detail}>Cancel</Link></div>
    </form>
    {!deleting && <PasswordRotation connection={connection} path={path} detail={detail} />}
  </div>;
}

function PasswordRotation({ connection, path, detail }) {
  const navigate = useNavigate();
  const mounted = useMounted();
  const [password, setPassword] = useState("");
  const [pending, setPending] = useState(false);
  const [error, setError] = useState("");
  async function rotate(event) {
    event.preventDefault();
    if (pending) return;
    setPending(true); setError("");
    try {
      await request(path + "/credentials", { password, revision: connection.revision });
      setPassword("");
      if (mounted.current) navigate(detail);
    } catch (failure) { if (mounted.current) { setError(failure.message); setPassword(""); } }
    finally { if (mounted.current) setPending(false); }
  }
  return <section className="publication-setup"><h2>Rotate PostgreSQL password</h2>
    <p>Change the password for <strong>{connection.endpoint?.user}</strong> in PostgreSQL first, then save it here. Pgderive verifies the new password before saving it encrypted. The database, role and transport stay the same.</p>
    <p className="field-help">Running queries briefly restart and resume their durable progress. Paused queries stay paused; failed queries need Retry. No results or replication slots are rebuilt. You can repair credentials while a pause is pending. Wait for active restarts, rebuilds or deletions to finish.</p>
    <form onSubmit={rotate}><label>New PostgreSQL password<input type="password" value={password} onChange={(event) => setPassword(event.target.value)} autoComplete="off" required maxLength={1024} disabled={pending} /></label>
      {error && <p role="alert">{error}</p>}
      <button disabled={pending}>{pending ? "Saving password…" : "Save password and restart running queries"}</button>
    </form>
  </section>;
}
