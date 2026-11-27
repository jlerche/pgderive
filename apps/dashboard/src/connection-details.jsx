import React from "react";
import { Link } from "react-router-dom";
import { useLiveResource } from "./resources.js";
import { timestamp } from "./operational.jsx";
import { resultValue } from "./result-values.js";

export function ConnectionOverview({ connection }) {
  const endpoint = connection.endpoint;
  const details = connection.diagnostics;
  const checks = [
    { name: "Logical replication", passed: details?.wal_level === "logical", known: Boolean(details?.wal_level), value: details?.wal_level, fix: "Enable wal_level=logical on this database before creating queries." },
    { name: "Replication role", passed: details?.direct_replication_role === true, known: details?.direct_replication_role === true, value: details?.direct_replication_role ? "REPLICATION or superuser" : "Not directly declared", fix: "Provider-managed grants may still permit replication. Query activation verifies streaming access." },
    { name: "Destination schema permission", passed: details?.can_create_schema === true, known: details?.can_create_schema != null, value: "CREATE on the database", fix: "Grant the connection role CREATE on this database so pgderive can create its owned destination schema." },
    { name: "Source identity access", passed: details?.can_inspect_identity === true, known: details?.can_inspect_identity != null, value: "Control-system and checkpoint functions", fix: "Grant EXECUTE on pg_control_system() and pg_control_checkpoint() to the connection role." },
    { name: "Publications", passed: details?.publications?.length > 0, known: Array.isArray(details?.publications), value: details?.publications ? `${details.publications.length} found` : null, fix: "Create a full-table publication for your source tables and configure REPLICA IDENTITY FULL. Query creation checks the selected publication." },
  ];
  return <>
    <section><h2>Database</h2><dl className="connection-properties">
      {[["Host",endpoint?.host],["Port",endpoint?.port],["Database",endpoint?.database],["User",endpoint?.user],["Transport",endpoint?.transport === "unencrypted" ? "Unencrypted" : endpoint?.transport === "TLS (verified)" ? "TLS (verified)" : "Not available"],["PostgreSQL version",details?.postgres_version]].map(([label,value]) => <div key={label}><dt>{label}</dt><dd>{value ?? "Not available"}</dd></div>)}
    </dl></section>
    <section><h2>Credentials</h2><p className="field-help">Encrypted at rest · last saved {timestamp(connection.credentials_updated_at)}. Rotate the PostgreSQL password in Edit; running queries restart from durable progress.</p></section>
    <section className="connection-checks"><h2>Replication setup</h2>
      <p className="muted">Ready confirms SQL connectivity. These setup observations help you prepare the database; every query verifies its publication, SQL, and streaming access when it starts.</p>
      <p className="field-help">Database details last observed {timestamp(connection.diagnostics_at)}. Credentials stay on the server.</p>
      {!details && <p role="status">Setup details are unavailable. The connection role may not have access to the required PostgreSQL catalogs.</p>}
      <ul className="setup-checks">{checks.map((check) => <li key={check.name}>
        <div className="setup-check-heading"><strong>{check.name}</strong><span className={"check-label " + (check.passed ? "passed" : "attention")}>{check.passed ? "Passed" : check.known ? "Needs setup" : "Review"}</span></div>
        <p>{check.value || "Not observed"}</p>{!check.passed && <p className="field-help">{check.fix}</p>}
      </li>)}</ul>
    </section>
    <section><h2>Publications</h2>{details?.publications?.length > 0 ? <ul className="publication-list">{details.publications.map((name) => <li key={name}><code>{name}</code></li>)}</ul> : <p className="muted">No publications observed.</p>}</section>
  </>;
}

export function ConnectionSlots({ path, base }) {
  const { value: result, error } = useLiveResource(path + "/slots", 10000);
  return <section><h2>Replication slots</h2>
    <p className="muted">Only slots assigned to this organization’s queries on this connection are shown. Retained WAL can consume source database storage even when a query is idle.</p>
    {error && <p role="alert">{error}</p>}
    {!result && !error && <p role="status">Loading slot observations…</p>}
    {result?.available === false && <p role="alert">Slot metrics are unavailable. Check source connectivity and the connection role’s catalog visibility.</p>}
    {result?.available && (result.slots.length === 0 ? <p>No pgderive slots have been assigned on this connection.</p> : <div className="table-wrap"><table>
      <thead><tr><th>Query / slot</th><th>Active at observation</th><th className="numeric">Retained WAL</th><th>WAL state</th><th>Observed</th></tr></thead>
      <tbody>{result.slots.map((slot) => <tr key={slot.name}><td><Link to={base + "/queries/" + slot.query_id}>{slot.query_name}</Link><div className="slot-name mono">{slot.name}</div></td>
        <td>{slot.exists ? slot.active ? "Yes" : "No" : "Missing"}</td><td className="numeric">{slot.retained_wal_bytes == null ? "Not available" : resultValue(slot.retained_wal_bytes,"numeric") + " bytes"}</td>
        <td>{slot.invalidation_reason || slot.wal_status || "Not available"}</td><td>{timestamp(slot.observed_at)}</td></tr>)}</tbody>
    </table></div>)}
  </section>;
}
