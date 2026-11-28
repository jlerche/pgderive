import React from "react";
import { TableLoading } from "./table-loading.jsx";
import { Link, useOutletContext, useSearchParams } from "react-router-dom";
import { useObservationClock, useLiveResource } from "./resources.js";
import { StatusBadge, queryStatuses } from "./status.jsx";
import { outputCount } from "./output-count.js";
import { timestamp } from "./operational.jsx";

export function Queries({ connectionId = null }) {
  const { organizationId, base } = useOutletContext();
  const now = useObservationClock();
  const { value, error, requestedAt } = useLiveResource(`/api/v1/organizations/${organizationId}/queries`);
  const [search, setSearch] = useSearchParams();
  const text = search.get("q") || "";
  const status = queryStatuses.some(({ value }) => value === search.get("status")) ? search.get("status") : "";
  const scoped = value?.filter((query) => connectionId == null || String(query.connection_id) === String(connectionId));
  const needle = text.trim().toLocaleLowerCase();
  const items = scoped?.filter((query) => (!status || query.state === status) && (!needle ||
    [query.name, query.connection_name, query.publication, query.connection_endpoint?.database, query.connection_endpoint?.host]
      .some((value) => value?.toLocaleLowerCase().includes(needle))));
  const filtered = Boolean(text || status);
  const create = base + "/queries/new" + (connectionId ? "?connection=" + connectionId : "");
  function update(key, value) {
    const next = new URLSearchParams(search);
    if (value) next.set(key, value); else next.delete(key);
    setSearch(next, { replace: true });
  }
  function clear() {
    const next = new URLSearchParams(search);
    next.delete("q"); next.delete("status");
    setSearch(next, { replace: true });
  }
  return <>
    <div className="page-heading"><div>{connectionId ? <h2>Queries</h2> : <h1>Queries</h1>}</div><Link className="button" to={create}>New query</Link></div>
    {error && <p role="alert">{error}</p>}
    {!scoped && !error && <TableLoading label="Loading queries" columns={connectionId ? 5 : 6} />}
    {scoped && <>
      {scoped.length === 0 ? <div className="empty-state"><h2>Create your first query</h2><p>Choose a connection and write the SQL you want pgderive to maintain.</p><Link to={create}>New query →</Link></div> : <>
        <div className="query-list-filters" role="search" aria-label="Filter queries">
          <label>Search<input type="search" value={text} onChange={(event) => update("q", event.target.value)} placeholder="Query, connection, database, or publication" /></label>
          <label>Status<select value={status} onChange={(event) => update("status", event.target.value)}>
            <option value="">All statuses ({scoped.length})</option>
            {queryStatuses.map(({ value, label }) => <option key={value} value={value}>{label} ({scoped.filter((query) => query.state === value).length})</option>)}
          </select></label>
          {filtered && <button className="secondary" onClick={clear}>Clear filters</button>}
        </div>
        <p className="field-help" role="status">{items.length} of {scoped.length} {scoped.length === 1 ? "query" : "queries"}{error ? " · Refresh failed; showing the last loaded list." : ""}</p>
        {items.length === 0 ? <div className="empty-state"><h2>No matching queries</h2><p>Try another search or status.</p><button className="secondary" onClick={clear}>Clear filters</button></div> : <div className="table-wrap"><table className="query-list-table linked-rows">
          <thead><tr><th scope="col">Name</th><th scope="col">Status</th>{!connectionId && <th scope="col">Connection</th>}<th scope="col" className="numeric">Rows</th><th scope="col">Last source commit</th><th scope="col">Created</th></tr></thead>
          <tbody>{items.map((query) => <tr key={query.id}>
            <td><Link className="row-link" to={base + "/queries/" + query.id}>{query.name}</Link><span className="query-list-secondary">Publication: {query.publication}</span></td>
            <td><StatusBadge state={query.state} /></td>
            {!connectionId && <td><Link to={base + "/connections/" + query.connection_id}>{query.connection_name}</Link><Endpoint endpoint={query.connection_endpoint} /></td>}
            <CountCell count={query.output_count} elapsedMs={Math.max(0, now - (requestedAt ?? now))} failed={Boolean(error)} />
            <td>{query.operational?.source_commit_at
              ? <time dateTime={query.operational.source_commit_at} title="Last published source commit">{timestamp(query.operational.source_commit_at)}</time>
              : <span className="muted">No source commit recorded</span>}
              <div className="query-list-secondary">Observed {query.operational?.source_observed_at ? <time dateTime={query.operational.source_observed_at}>{timestamp(query.operational.source_observed_at)}</time> : "never"}</div></td>
            <td><time dateTime={query.created_at}>{timestamp(query.created_at)}</time></td>
          </tr>)}</tbody>
        </table></div>}
      </>}
    </>}
  </>;
}

function Endpoint({ endpoint }) {
  if (!endpoint) return null;
  return <span className="query-list-secondary">{endpoint.database || "Unknown database"}{endpoint.host && <> · {endpoint.host}:{endpoint.port}</>}</span>;
}

function CountCell({ count, elapsedMs, failed }) {
  const value = outputCount(count, elapsedMs, failed);
  const age = value.age == null ? "" : value.age < 60 ? `${Math.floor(value.age)}s ago` : `${Math.floor(value.age / 60)}m ago`;
  return <td className="numeric" title={count?.ready ? `Measured ${timestamp(count.measured_at)} · source position ${count.end_lsn}` : undefined}>{value.text}<span className="query-list-secondary">{value.label}{count?.ready && <><br /><time dateTime={count.measured_at}>{age || timestamp(count.measured_at)}</time></>}</span></td>;
}
