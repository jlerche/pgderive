import { CircleAlert, CircleCheck, CircleX, ShieldAlert } from "lucide-react";
import { byteSize, InfoTip, RelativeTime } from "./console-controls.jsx";
import React from "react";
import { Link } from "react-router-dom";
import { useLiveResource } from "./resources.js";

export function ConnectionEndpoint({ endpoint }) {
  if (!endpoint) return null;
  return <div className="connection-endpoint">{endpoint.database || "Unknown database"}{endpoint.host && <> · {endpoint.host}{endpoint.port != null && ":" + endpoint.port}</>}</div>;
}

export function ConnectionOverview({ connection }) {
  const endpoint = connection.endpoint;
  const details = connection.diagnostics;
  const checks = [
    { name: "Logical replication", passed: details?.wal_level === "logical", known: Boolean(details?.wal_level), value: details?.wal_level && (details.wal_level === "logical" ? "Enabled" : "Disabled"), fix: "Enable wal_level=logical on this database before creating queries." },
    { name: "Slot WAL retention limit", passed: details?.max_slot_wal_keep_size != null && !["-1", "0"].includes(details.max_slot_wal_keep_size), known: false, value: details?.max_slot_wal_keep_size === "-1" ? "Unlimited" : details?.max_slot_wal_keep_size, fix: "Choose max_slot_wal_keep_size for your disk budget and recovery window. Paused or failed slots can fill storage. Losing WAL requires a rebuild." },
    { name: "Replication role", passed: details?.direct_replication_role === true, known: details?.direct_replication_role === true, value: details?.direct_replication_role ? "REPLICATION or superuser" : "Not directly declared", fix: "Provider-managed grants may still permit replication. Query activation verifies streaming access." },
    { name: "Destination schema permission", passed: details?.can_create_schema === true, known: details?.can_create_schema != null, value: "CREATE on the database", fix: "Grant the connection role CREATE on this database so Pgderive can create its owned destination schema." },
    { name: "Source identity access", passed: details?.can_inspect_identity === true, known: details?.can_inspect_identity != null, value: "Control-system and checkpoint functions", fix: "Grant EXECUTE on pg_control_system() and pg_control_checkpoint() to the connection role." },
    { name: "Publications", passed: details?.publications?.length > 0, known: Array.isArray(details?.publications), value: details?.publications ? `${details.publications.length} found` : null, fix: "Create a full-table publication for your source tables and configure REPLICA IDENTITY FULL. Query creation checks the selected publication." },
  ];
  return <>
    <section><h2>Database</h2><dl className="connection-properties">
      {[["Host",endpoint?.host],["Port",endpoint?.port],["Database",endpoint?.database],["User",endpoint?.user],["Transport",endpoint?.transport === "unencrypted" ? <span className="status status-warning transport-warning"><ShieldAlert aria-hidden="true" />Unencrypted</span> : endpoint?.transport === "TLS (verified)" ? "TLS (verified)" : "Not available"],["PostgreSQL version",details?.postgres_version]].map(([label,value]) => <div key={label}><dt>{label}</dt><dd>{value ?? "Not available"}</dd></div>)}
    </dl></section>
    <section><h2>Credentials</h2><p className="field-help">Encrypted · Updated <RelativeTime value={connection.credentials_updated_at} /></p></section>
    <section className="connection-checks"><h2 className="inline-label">Replication setup <InfoTip label="About replication checks">Ready confirms SQL connectivity. Query activation verifies its publication, SQL, and streaming access.{connection.diagnostics_at && <> Setup observed <RelativeTime value={connection.diagnostics_at} />.</>}</InfoTip></h2>
      {!details && <p role="status">Setup details unavailable</p>}
      <ul className="setup-checks">{checks.map((check) => {
        const Icon = check.passed ? CircleCheck : check.known ? CircleX : CircleAlert;
        const status = check.passed ? "Passed" : check.known ? "Needs setup" : "Review";
        return <li key={check.name}>
        <div className="setup-check-heading"><strong>{check.name}</strong><span className={"check-label " + (check.passed ? "passed" : check.known ? "check-failed" : "attention")} title={status}><Icon /><span className="sr-only">{status}</span></span></div>
        <p className="inline-label">{check.value || "—"}{!check.passed && <InfoTip label={check.name + " guidance"}>{check.fix}</InfoTip>}</p>
      </li>; })}</ul>
    </section>
    <section><h2>Publications</h2>{details?.publications?.length > 0 ? <ul className="publication-list">{details.publications.map((name) => <li key={name}><code>{name}</code></li>)}</ul> : <p className="muted">No publications observed.</p>}</section>
  </>;
}

export function ConnectionSlots({ path, base }) {
  const { value: result, error } = useLiveResource(path + "/slots", 10000);
  return <section><h2 className="inline-label">Replication slots <InfoTip label="About replication slots">Only slots assigned to this organization are shown. A paused query still retains WAL. Headroom estimates how much more WAL can be written before slot loss. Rebuild invalidated slots.</InfoTip></h2>
    {error && <p role="alert">{error}</p>}
    {!result && !error && <p role="status">Loading slot observations…</p>}
    {result?.available === false && <p role="alert">Slot metrics are unavailable. Check source connectivity and the connection role’s catalog visibility.</p>}
    {result?.available && (result.slots.length === 0 ? <p>No Pgderive slots have been assigned on this connection.</p> : <div className="table-wrap"><table>
      <thead><tr><th>Query / slot</th><th>Active at observation</th><th className="numeric">Retained WAL</th><th>Slot headroom</th><th>WAL state</th><th>Observed</th></tr></thead>
      <tbody>{result.slots.map((slot) => <tr key={slot.name}><td><Link to={base + "/queries/" + slot.query_id}>{slot.query_name}</Link><div className="slot-name mono">{slot.name}</div></td>
        <td>{slot.exists ? slot.active ? "Yes" : "No" : "Missing"}</td><td className="numeric">{byteSize(slot.retained_wal_bytes)}</td>
        <td>{!slot.exists || slot.invalidation_reason ? "—" : slot.safe_wal_size == null ? "Unavailable" : Number(slot.safe_wal_size) <= 0 ? "Limit reached" : byteSize(slot.safe_wal_size)}</td>
        <td>{slot.invalidation_reason || slot.wal_status || "Not available"}</td><td><RelativeTime value={slot.observed_at} /></td></tr>)}</tbody>
    </table></div>)}
  </section>;
}
