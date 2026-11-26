import React, { useState } from "react";
import { Link, useNavigate, useOutletContext, useParams } from "react-router-dom";
import { Queries } from "./queries.jsx";
import { request } from "./request.js";
import { useMounted, useLiveResource } from "./resources.js";

export function Connections() {
  const { organizationId, base } = useOutletContext();
  const path = `/api/v1/organizations/${organizationId}/connections`;
  const { value: items, error } = useLiveResource(path);

  return (
    <>
      <div className="page-heading"><div><h1>Connections</h1></div>
        <Link className="button" to={base + "/connections/new"}>Add connection</Link>
      </div>
      {error && <p role="alert">{error}</p>}
      {!items && !error && <p role="status">Loading connections…</p>}
      {items?.length === 0 && <div className="empty-state"><h2>Connect your first database</h2><p>Add a PostgreSQL connection to get started.</p><Link to={base + "/connections/new"}>Add connection →</Link></div>}
      {items?.length > 0 && <div className="table-wrap"><table><thead><tr><th>Name</th><th>Type</th><th>Status</th></tr></thead>
        <tbody>{items.map((item) => <tr key={item.id}><td><Link to={base + "/connections/" + item.id}>{item.name}</Link></td><td className="muted">PostgreSQL</td>
          <td><ConnectionStatus status={item.status} /></td></tr>)}</tbody>
      </table></div>}
    </>
  );
}

export function NewConnection() {
  const { organizationId, base } = useOutletContext();
  const navigate = useNavigate();
  const mounted = useMounted();
  const [pending, setPending] = useState(false);
  const [error, setError] = useState("");

  async function create(event) {
    event.preventDefault();
    const body = Object.fromEntries(new FormData(event.currentTarget));
    setPending(true);
    setError("");
    try {
      await request(`/api/v1/organizations/${organizationId}/connections`, body);
      if (mounted.current) navigate(base + "/connections");
    } catch (failure) { if (mounted.current) setError(failure.message); }
    finally { if (mounted.current) setPending(false); }
  }

  return (
    <div className="form-page">
      <Link className="back-link" to={base + "/connections"}>← Connections</Link>
      <h1>Add a PostgreSQL connection</h1>
      <p className="muted">Connection credentials are stored on the server.</p>
      <form onSubmit={create}>
        <label>Connection name<input name="name" maxLength={100} placeholder="Production database" required /></label>
        <label>PostgreSQL URL<input name="dsn" type="password" autoComplete="off" maxLength={2048} placeholder="postgresql://user:password@host:5432/database" required />
          <span className="field-help">Use a database hostname reachable from the Pgderive server. This local version supports connections without TLS.</span></label>
        <div className="form-actions"><button disabled={pending}>{pending ? "Connecting…" : "Add connection"}</button><Link to={base + "/connections"}>Cancel</Link></div>
      </form>
      {error && <p role="alert">{error}</p>}
    </div>
  );
}

export function ConnectionDetail() {
  const { organizationId, base } = useOutletContext();
  const { connectionId } = useParams();
  const path = `/api/v1/organizations/${organizationId}/connections/${connectionId}`;
  const { value: connection, error } = useLiveResource(path);
  return <>
    <Link className="back-link" to={base + "/connections"}>← Connections</Link>
    {error && <p role="alert">{error}</p>}
    {!connection && !error && <p role="status">Loading connection…</p>}
    {connection && <>
      <div className="page-heading"><h1>{connection.name}</h1><ConnectionStatus status={connection.status} /></div>
      <Queries connectionId={connection.id} />
    </>}
  </>;
}

function ConnectionStatus({ status }) {
  const label = status === "ready" ? "Ready" : status === "unreachable" ? "Unreachable" : "Checking…";
  return <span title="Automatic PostgreSQL connectivity check" className={"status connection-status " + status}>{label}</span>;
}
