import React, { useState } from "react";
import { Link, useNavigate, useOutletContext, useParams } from "react-router-dom";
import { request } from "./request.js";
import { useMounted, useResource } from "./resources.js";

export function Queries() {
  const { organizationId, base } = useOutletContext();
  const { items, error } = useResource(`/api/v1/organizations/${organizationId}/queries`);
  return (
    <>
      <div className="page-heading"><div><h1>Queries</h1><p>Manage SQL queries for your organization.</p></div>
        <Link className="button" to={base + "/queries/new"}>New query</Link>
      </div>
      {error && <p role="alert">{error}</p>}
      {!items && !error && <p role="status">Loading queries…</p>}
      {items?.length === 0 && <div className="empty-state"><h2>Create your first query</h2><p>Choose a connection and save your SQL as a draft.</p><Link to={base + "/queries/new"}>New query →</Link></div>}
      {items?.length > 0 && <div className="table-wrap"><table><thead><tr><th>Name</th><th>Status</th></tr></thead>
        <tbody>{items.map((query) => <tr key={query.id}><td><Link to={base + "/queries/" + query.id}>{query.name}</Link></td><td><span className="status">{query.state}</span></td></tr>)}</tbody>
      </table></div>}
    </>
  );
}

export function NewQuery() {
  const { organizationId, base } = useOutletContext();
  const { items: connections, error: loadError } = useResource(`/api/v1/organizations/${organizationId}/connections`);
  const navigate = useNavigate();
  const mounted = useMounted();
  const [pending, setPending] = useState(false);
  const [error, setError] = useState("");

  async function save(event) {
    event.preventDefault();
    const fields = Object.fromEntries(new FormData(event.currentTarget));
    setPending(true);
    setError("");
    try {
      const query = await request(`/api/v1/organizations/${organizationId}/queries`, {
        ...fields, connection_id: Number(fields.connection_id),
      }, { 400: "Enter a query name and SQL within the form limits.", 404: "The selected connection is unavailable." });
      if (mounted.current) navigate(base + "/queries/" + query.id);
    } catch (failure) { setError(failure.message); }
    finally { setPending(false); }
  }

  return (
    <div className="form-page query-editor">
      <Link className="back-link" to={base + "/queries"}>← Queries</Link>
      <h1>New query</h1>
      <p className="muted">Save a draft to review before validation and activation.</p>
      {loadError && <p role="alert">{loadError}</p>}
      {!connections && !loadError && <p role="status">Loading connections…</p>}
      {connections?.length === 0 && <div className="empty-state"><h2>Add a connection first</h2><p>A query needs a PostgreSQL connection.</p><Link className="button" to={base + "/connections/new"}>Add connection</Link></div>}
      {connections?.length > 0 && <form onSubmit={save}>
        <div className="form-columns">
          <label>Query name<input name="name" maxLength={100} placeholder="Product totals" required /></label>
          <label>Connection<select name="connection_id" required>{connections.map(({ id, name }) => <option key={id} value={id}>{name}</option>)}</select></label>
        </div>
        <label>SQL<textarea name="sql" rows={12} maxLength={65536} spellCheck={false} placeholder="SELECT …" required /></label>
        <div className="form-actions"><button disabled={pending}>{pending ? "Saving…" : "Save draft"}</button><Link to={base + "/queries"}>Cancel</Link></div>
      </form>}
      {error && <p role="alert">{error}</p>}
    </div>
  );
}

export function QueryDetail() {
  const { organizationId, base } = useOutletContext();
  const { queryId } = useParams();
  const { items, error } = useResource(`/api/v1/organizations/${organizationId}/queries`);
  const query = items?.find(({ id }) => String(id) === queryId);
  return (
    <>
      <Link className="back-link" to={base + "/queries"}>← Queries</Link>
      {error && <p role="alert">{error}</p>}
      {!items && !error && <p role="status">Loading query…</p>}
      {items && !query && <h1>Query unavailable</h1>}
      {query && <>
        <div className="page-heading"><h1>{query.name}</h1><span className="status">{query.state}</span></div>
        <p className="muted">Validate this draft against its source database before activation.</p>
        <h2>SQL</h2><pre className="sql-panel">{query.sql}</pre>
        <DraftValidation key={organizationId + ":" + queryId} organizationId={organizationId} queryId={queryId} />
      </>}
    </>
  );
}

function DraftValidation({ organizationId, queryId }) {
  const [pending, setPending] = useState(false);
  const [report, setReport] = useState(null);
  const [error, setError] = useState("");
  const mounted = useMounted();

  async function validate(event) {
    event.preventDefault();
    const publication = new FormData(event.currentTarget).get("publication").trim();
    setPending(true);
    setReport(null);
    setError("");
    try {
      const result = await request(
        `/api/v1/organizations/${organizationId}/queries/${queryId}/validate`,
        { publication },
        { 400: "Enter an existing publication name.", 404: "This query is unavailable." },
      );
      if (mounted.current) setReport(result);
    } catch (failure) {
      if (mounted.current) setError(failure.message);
    } finally {
      if (mounted.current) setPending(false);
    }
  }

  return (
    <section className="validation-panel">
      <h2>Source validation</h2>
      <p className="muted">Choose an existing publication containing the source tables for this query.</p>
      <form onSubmit={validate} className="validation-form">
        <label>Publication<input name="publication" placeholder="pgderive_demo" maxLength={63} required disabled={pending}
          onChange={() => { setReport(null); setError(""); }} /></label>
        <button disabled={pending}>{pending ? "Validating…" : "Validate draft"}</button>
      </form>
      {error && <p role="alert">{error}</p>}
      {report && <div role={report.valid ? "status" : "alert"}>
        <h3>{report.valid ? "Validation passed" : "Validation failed"}</h3>
        <p>{report.message}</p>
      </div>}
      {report?.valid && report.columns.length > 0 && <div className="table-wrap">
        <table><thead><tr><th>Result column</th><th>PostgreSQL type</th></tr></thead>
          <tbody>{report.columns.map((column, index) => <tr key={index}><td>{column.name}</td><td>{column.type}</td></tr>)}</tbody>
        </table>
      </div>}
    </section>
  );
}
