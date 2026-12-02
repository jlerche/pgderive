import { ChevronRight, Database, Ellipsis, Pencil, Plus, Trash2 } from "lucide-react";
import { Disclosure, RelativeTime } from "./console-controls.jsx";
import React, { useState } from "react";
import { TableLoading } from "./table-loading.jsx";
import { Link, useNavigate, useOutletContext, useParams, useSearchParams } from "react-router-dom";
import { SourceTables } from "./source-tables.jsx";
import { ConnectionInput } from "./connection-input.jsx";
import { ConnectionEndpoint, ConnectionOverview, ConnectionSlots } from "./connection-details.jsx";
import { StatusBadge } from "./status.jsx";
import { useDetailName } from "./resources.js";
import { Queries } from "./query-list.jsx";
import { request } from "./request.js";
import { useMounted, useLiveResource } from "./resources.js";

export function Connections() {
  const { organizationId, base } = useOutletContext();
  const path = `/api/v1/organizations/${organizationId}/connections`;
  const { value: items, error } = useLiveResource(path);

  return (
    <>
      <div className="page-heading"><div><h1>Connections</h1></div>
        <Link className="button" to={base + "/connections/new"}><Plus />Add connection</Link>
      </div>
      {error && <p role="alert">{error}</p>}
      {!items && !error && <TableLoading label="Loading connections" columns={5} />}
      {items?.length === 0 && <div className="empty-state"><Database className="empty-icon" /><h2>Connect your first database</h2><p>Add a PostgreSQL connection to get started.</p><Link to={base + "/connections/new"}>Add connection <ChevronRight /></Link></div>}
      {items?.length > 0 && <div className="table-wrap"><table className="connections-list-table linked-rows"><thead><tr><th scope="col">Name</th><th scope="col">Status</th><th scope="col" className="numeric">Queries</th><th scope="col">PostgreSQL version</th><th scope="col">Last checked</th></tr></thead>
        <tbody>{items.map((item) => <tr key={item.id}><td><Link className="row-link connection-link" to={base + "/connections/" + item.id}><Database /><span>{item.name}</span></Link><ConnectionEndpoint endpoint={item.endpoint} /></td>
          <td><StatusBadge state={item.status} /></td><td className="numeric">{item.query_count ?? "—"}</td><td><PostgresVersion version={item.diagnostics?.postgres_version} /></td><td><RelativeTime value={item.checked_at} /></td></tr>)}</tbody>
      </table></div>}
    </>
  );
}

function PostgresVersion({ version }) {
  if (!version) return "—";
  return <span title={version}>{version.split(/\s+/, 1)[0]}</span>;
}

export function NewConnection() {
  const { organizationId, base } = useOutletContext();
  const navigate = useNavigate();
  const mounted = useMounted();
  const [pending, setPending] = useState(false);
  const [error, setError] = useState("");

  async function create(event) {
    event.preventDefault();
    if (pending) return;
    const body = Object.fromEntries(new FormData(event.currentTarget));
    setPending(true);
    setError("");
    try {
      const connection = await request(`/api/v1/organizations/${organizationId}/connections`, body);
      if (mounted.current) navigate(base + "/connections/" + connection.id);
    } catch (failure) { if (mounted.current) setError(failure.message); }
    finally { if (mounted.current) setPending(false); }
  }

  return (
    <div className="form-page">
      <h1>Add a PostgreSQL connection</h1>
      <p className="muted">Connection credentials are stored on the server.</p>
      <form onSubmit={create}>
        <fieldset className="query-fields" disabled={pending}>
        <label>Connection name<input name="name" maxLength={100} placeholder="Production database" required /></label>
        <ConnectionInput />
        </fieldset>
        <div className="form-actions"><button disabled={pending}>{pending ? "Connecting…" : "Add connection"}</button><Link to={base + "/connections"}>Cancel</Link></div>
      </form>
      {error && <p role="alert">{error}</p>}
    </div>
  );
}

export function ConnectionDetail() {
  const { organizationId, base } = useOutletContext();
  const { connectionId } = useParams();
  const [search] = useSearchParams();
  const view = ["overview","queries","sources","replication"].includes(search.get("view")) ? search.get("view") : "overview";
  const path = `/api/v1/organizations/${organizationId}/connections/${connectionId}`;
  const { value: connection, error } = useLiveResource(path);
  useDetailName(connection?.name);
  return <>
    {error && <p role="alert">{error}</p>}
    {!connection && !error && <p role="status">Loading connection…</p>}
    {connection && <>
      <div className="page-heading"><h1>{connection.name}</h1><div className="query-header-actions"><StatusBadge state={connection.status} /><Link className="button secondary" to={base + "/connections/" + connection.id + "/edit"}><Pencil />Edit</Link><Disclosure icon={Ellipsis} label="More connection actions" iconOnly><Link className="button secondary destructive-action" to={base + "/connections/" + connection.id + "/delete"}><Trash2 />Delete connection</Link></Disclosure></div></div>
      <p className="field-help">Checked <RelativeTime value={connection.checked_at} /></p>
      <nav className="detail-tabs" aria-label="Connection sections">{["overview","queries","sources","replication"].map((item) => <Link key={item} to={"?view=" + item} aria-current={view === item ? "page" : undefined}>{item === "overview" ? "Overview" : item === "queries" ? "Queries" : item === "sources" ? "Sources" : "Replication"}</Link>)}</nav>
      {view === "overview" && <ConnectionOverview connection={connection} />}
      {view === "queries" && <Queries connectionId={connection.id} />}
      {view === "sources" && <SourceTables key={path} path={path + "/sources"} setup />}
      {view === "replication" && <ConnectionSlots key={path} path={path} base={base} />}
    </>}
  </>;
}
