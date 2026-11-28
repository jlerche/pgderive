import React, { useState } from "react";
import { useObservationClock, useLiveResource } from "./resources.js";
import { observationHealth } from "./operational-values.js";
import { outputCount } from "./output-count.js";
import { PublicationHistory } from "./publication-history.jsx";
import { resultValue } from "./result-values.js";

const phases = { ready: "Ready", publishing: "Publishing changes", maintenance: "Checkpointing", evaluation_blocked: "Evaluation blocked", capacity_blocked: "Waiting for capacity", failed: "Worker failed", stopped: "Worker stopped" };
const alerts = {
  slot_missing: "The replication slot is missing.", slot_invalidated: "PostgreSQL invalidated the replication slot.",
  slot_incompatible: "The replication slot does not match this query.", slot_wal_unsafe: "Required WAL may no longer be retained.",
  slot_ahead_of_durable_progress: "Slot acknowledgement is beyond durable query progress.",
  heartbeat_stale: "The engine heartbeat is stale.", worker_failed: "The engine reported a failure.",
  evaluation_blocked: "Query evaluation is blocked.", retry_budget_exhausted: "The engine exhausted its retry budget.",
  wal_backlog: "The source WAL distance exceeded the configured threshold.", wal_retention: "Retained WAL exceeded the configured threshold.",
};

export function timestamp(value) {
  if (!value) return "Not available";
  const date = new Date(value);
  return Number.isNaN(date.getTime()) ? "Not available" : date.toLocaleString();
}

export function OperationalOverview({ query, path, requestedAt, requestError, user }) {
  const { value: output, error: outputError, requestedAt: countRequestedAt } = useLiveResource(path + "/output", query.state === "running" ? 30000 : 2000);
  const now = useObservationClock();
  const count = outputCount(output, Math.max(0, now - (countRequestedAt ?? now)), Boolean(outputError));
  const observation = query.operational;
  const { age, healthy, stale, label: healthLabel } = observationHealth(query, now, requestedAt, requestError);
  return <>
    <div className="health-summary" role="status">
      <span className={"health-indicator " + (healthy ? "healthy" : "attention")} />
      <strong>{healthLabel}</strong>
      <span className="muted">{age == null ? "No observation yet" : `Observed ${Math.floor(age)}s ago`}</span>
    </div>
    <div className="metric-grid">
      <Metric label="Published source position" value={observation?.end_lsn || "Not published yet"} />
      <Metric label="Physical WAL distance" value={observation?.wal_distance_bytes == null ? "Not available" : `${resultValue(observation.wal_distance_bytes, "numeric")} bytes`} />
      <Metric label="Result rows" value={count.text} />
    </div>
    <p className="field-help">WAL distance includes unrelated database and pgderive writes. It measures bytes beyond the published source position, not query time lag.</p>
    <p className="field-help">{count.label}{output?.ready && <> · exact count measured {timestamp(output.measured_at)} · source position <code>{output.end_lsn}</code></>}. Counts are collected in the background with a three-second statement limit.</p>
    {observation?.alerts?.length > 0 && <div className="operational-alert" role="alert"><h2>Engine health needs attention</h2><ul>{observation.alerts.map((alert) => <li key={alert}>{alerts[alert] || "The engine reported an unexpected health alert. Contact support."}</li>)}</ul></div>}
    <PublicationHistory observation={observation} stale={stale} />
    <div className="operational-sections">
      <section><h2>Source progress</h2><dl className="details-grid">
        <Entry label="Engine phase" value={phases[observation?.phase] || "Not observed"} />
        <Entry label="Last published source commit time" value={timestamp(observation?.source_commit_at)} />
        <Entry label="Last published source commit LSN" value={observation?.commit_lsn} mono />
        <Entry label="Published end LSN" value={observation?.end_lsn} mono />
        <Entry label="Checkpoint LSN" value={observation?.checkpoint_lsn} mono />
        <Entry label="Logical time" value={observation?.logical_time} />
        <Entry label="Engine heartbeat" value={observation?.heartbeat_at ? timestamp(observation.heartbeat_at) : null} />
        <Entry label="Source observation" value={observation?.source_observed_at ? timestamp(observation.source_observed_at) : null} />
        <Entry label="Replication slot" value={observation?.slot_name} mono />
        <Entry label="Slot active at observation" value={observation?.slot_active == null ? null : observation.slot_active ? "Yes" : "No"} />
        <Entry label="Retained WAL" value={observation?.retained_wal_bytes == null ? null : `${resultValue(observation.retained_wal_bytes,"numeric")} bytes`} />
      </dl><p className="field-help">Positions are durable engine progress. Heartbeats and health are observations; an idle source does not need to advance its position.</p></section>
      <section><h2>Query context</h2><dl className="details-grid">
        <Entry label="Destination table"><CopyDestination table={query.destination_table} /></Entry>
        <Entry label="Publication" value={query.publication} mono />
        <Entry label="Created" value={timestamp(query.created_at)} />
        <Entry label="Created by" value={query.created_by === user?.id ? "You" : query.created_by} />
      </dl></section>
    </div>
  </>;
}

function Metric({ label, value }) {
  return <div className="metric"><span className="muted">{label}</span><strong>{value}</strong></div>;
}
function Entry({ label, value, mono, children }) {
  return <div><dt>{label}</dt><dd className={mono ? "mono" : undefined}>{children || value || "Not available"}</dd></div>;
}
function CopyDestination({ table }) {
  const [message, setMessage] = useState("");
  async function copy() {
    try { await navigator.clipboard.writeText(table); setMessage("Copied"); }
    catch { setMessage("Could not copy. Select the table name to copy it."); }
  }
  return <><div className="copy-value"><code>{table}</code><button className="secondary" onClick={copy} aria-label="Copy destination table">Copy</button></div>{message && <span className="field-help" role="status">{message}</span>}</>;
}
