import { ChevronRight, Plus, FileCode } from "lucide-react";
import { ChoiceField, RelativeTime } from "./console-controls.jsx";
import React from "react";
import { TableLoading } from "./table-loading.jsx";
import { Link, useOutletContext, useSearchParams } from "react-router-dom";
import { useObservationClock, useLiveResource } from "./resources.js";
import { StatusBadge, queryStatuses } from "./status.jsx";
import { observationHealth } from "./operational-values.js";
import { outputCount } from "./output-count.js";
import { timestamp } from "./operational.jsx";

export function Queries({ connectionId = null }) {
  const { organizationId, base } = useOutletContext();
  const observationNow = useObservationClock();
  const wallNow = Date.now();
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
    <div className="page-heading"><div>{connectionId ? <h2>Queries</h2> : <h1>Queries</h1>}</div><Link className="button" to={create}><Plus />New query</Link></div>
    {error && <p role="alert">{error}</p>}
    {!scoped && !error && <TableLoading label="Loading queries" columns={connectionId ? 5 : 6} />}
    {scoped && <>
      {scoped.length === 0 ? <div className="empty-state"><FileCode className="empty-icon" /><h2>Create your first query</h2><p>Choose a connection and write the SQL you want Pgderive to maintain.</p><Link to={create}>New query <ChevronRight /></Link></div> : <>
        <div className="query-list-filters" role="search" aria-label="Filter queries">
          <label>Search<input type="search" value={text} onChange={(event) => update("q", event.target.value)} placeholder="Query, connection, database, or publication" /></label>
          <ChoiceField label="Status" value={status} onChange={(value) => update("status", value)} options={[
            { value: "", label: `All statuses (${scoped.length})` },
            ...queryStatuses.map(({ value, label }) => ({ value, label: `${label} (${scoped.filter((query) => query.state === value).length})` })),
          ]} />
          {filtered && <button className="secondary" onClick={clear}>Clear filters</button>}
        </div>
        <p className="field-help" role="status">{items.length} of {scoped.length} {scoped.length === 1 ? "query" : "queries"}{error ? " · Refresh failed; showing the last loaded list." : ""}</p>
        {items.length === 0 ? <div className="empty-state"><FileCode className="empty-icon" /><h2>No matching queries</h2><p>Try another search or status.</p><button className="secondary" onClick={clear}>Clear filters</button></div> : <div className="table-wrap"><table className="query-list-table linked-rows">
          <thead><tr><th scope="col">Name</th><th scope="col">Status</th>{!connectionId && <th scope="col">Connection</th>}<th scope="col" className="numeric">Rows</th><th scope="col">Last source commit</th><th scope="col">Created</th></tr></thead>
          <tbody>{items.map((query) => <tr key={query.id}>
            <td><Link className="row-link" to={base + "/queries/" + query.id}>{query.name}</Link><span className="query-list-secondary">Publication: {query.publication}</span></td>
            <td><StatusBadge state={query.state} />{query.state === "running" && !observationHealth(query, observationNow, requestedAt, error).stale &&
              query.operational?.idle_wal_warning && <div className="field-help">Idle query retaining WAL</div>}</td>
            {!connectionId && <td><Link to={base + "/connections/" + query.connection_id}>{query.connection_name}</Link><Endpoint endpoint={query.connection_endpoint} /></td>}
            <CountCell count={query.output_count} elapsedMs={Math.max(0, observationNow - (requestedAt ?? observationNow))} failed={Boolean(error)} />
            <td>{query.operational?.source_commit_at
              ? <RelativeTime value={query.operational.source_commit_at} now={wallNow} />
              : <span className="muted">—</span>}
              <div className="query-list-secondary">Observed {query.operational?.source_observed_at ? <RelativeTime value={query.operational.source_observed_at} now={wallNow} /> : "never"}</div></td>
            <td><RelativeTime value={query.created_at} now={wallNow} /></td>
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
  return <td className="numeric" title={count?.ready ? `Measured ${timestamp(count.measured_at)} · source position ${count.end_lsn}` : undefined}>{value.text}<span className="query-list-secondary">{value.label}</span></td>;
}
