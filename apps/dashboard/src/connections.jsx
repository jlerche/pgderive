import React, { useState } from "react";
import { Link, useNavigate, useOutletContext } from "react-router-dom";
import { request } from "./request.js";
import { useMounted, useResource } from "./resources.js";

export function Connections() {
  const { organizationId, base } = useOutletContext();
  const path = `/api/v1/organizations/${organizationId}/connections`;
  const { items, error } = useResource(path);
  const [testing, setTesting] = useState(null);
  const [results, setResults] = useState({});

  async function test(item) {
    setTesting(item.id);
    try {
      const result = await request(`${path}/${item.id}/test`, {});
      setResults((values) => ({ ...values, [item.id]: result.reachable ? "Connected successfully" : "Connection failed" }));
    } catch (failure) {
      setResults((values) => ({ ...values, [item.id]: failure.message }));
    } finally { setTesting(null); }
  }

  return (
    <>
      <div className="page-heading"><div><h1>Connections</h1><p>PostgreSQL databases available to your organization.</p></div>
        <Link className="button" to={base + "/connections/new"}>Add connection</Link>
      </div>
      {error && <p role="alert">{error}</p>}
      {!items && !error && <p role="status">Loading connections…</p>}
      {items?.length === 0 && <div className="empty-state"><h2>Connect your first database</h2><p>Add a PostgreSQL connection to get started.</p><Link to={base + "/connections/new"}>Add connection →</Link></div>}
      {items?.length > 0 && <div className="table-wrap"><table><thead><tr><th>Name</th><th>Type</th><th>Connection test</th><th><span className="sr-only">Actions</span></th></tr></thead>
        <tbody>{items.map((item) => <tr key={item.id}><td>{item.name}</td><td className="muted">PostgreSQL</td>
          <td role="status">{results[item.id] || "Not tested in this session"}</td>
          <td><button className="secondary" disabled={testing !== null} onClick={() => test(item)}>{testing === item.id ? "Testing…" : "Test connection"}</button></td></tr>)}</tbody>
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
    } catch (failure) { setError(failure.message); }
    finally { setPending(false); }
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
        <div className="form-actions"><button disabled={pending}>{pending ? "Saving…" : "Save connection"}</button><Link to={base + "/connections"}>Cancel</Link></div>
      </form>
      {error && <p role="alert">{error}</p>}
    </div>
  );
}
