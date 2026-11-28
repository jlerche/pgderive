import React from "react";
import { useObservationClock, useLiveResource } from "./resources.js";
import { observationHealth } from "./operational-values.js";
import { outputCount } from "./output-count.js";
import { PublicationHistory, publicationBuckets } from "./publication-history.jsx";
import { byteSize, CopyButton, InfoTip, RelativeTime } from "./console-controls.jsx";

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
  const buckets = publicationBuckets(observation);
  const latest = buckets?.at(-2);
  const rate = latest && Number.isFinite(Number(latest.changes)) ? new Intl.NumberFormat(undefined, { maximumFractionDigits: 2 }).format(Number(latest.changes) / 60) : null;
  const freshness = healthy ? (observation.wal_distance_bytes != null && Number(observation.wal_distance_bytes) === 0 ? "Up to date" : "Healthy") : healthLabel;
  return <>
    <div className="metric-grid">
      <Metric label="Freshness" value={freshness} note={age == null ? null : "Observed " + Math.floor(age) + "s ago"}>
        Health is based on the last engine observation. WAL distance includes writes unrelated to this query.
      </Metric>
      <Metric label="Result rows" value={count.text} note={count.label}>
        {output?.ready ? <>Exact count measured {timestamp(output.measured_at)} at {output.end_lsn}.</> : "Counts are collected in the background with a three-second statement limit."}
      </Metric>
      <Metric label="Throughput" value={rate == null ? "—" : rate + " changes/s"} note={rate == null ? null : stale ? "Last observed minute" : "Previous completed minute"}>
        Published source row changes per second over the previous completed minute. Blank minutes have no recorded publication.
      </Metric>
    </div>
    {observation?.alerts?.length > 0 && <div className="operational-alert" role="alert"><h2>Engine health needs attention</h2><ul>{observation.alerts.map((alert) => <li key={alert}>{alerts[alert] || "The engine reported an unexpected health alert. Contact support."}</li>)}</ul></div>}
    <div className="operational-sections">
      <section><h2 className="inline-label">Source progress <InfoTip label="About source progress">Positions are durable. Heartbeats and health are observations. An idle source need not advance its position.</InfoTip></h2><dl className="details-grid compact-details">
        <Entry label="Engine phase" value={phases[observation?.phase]} />
        <Entry label="Last published source commit time" value={observation?.source_commit_at && <RelativeTime value={observation.source_commit_at} now={now} />} />
        <Entry label="Last published source commit LSN" value={observation?.commit_lsn} mono />
        <Entry label="Published end LSN" value={observation?.end_lsn} mono />
        <Entry label="Checkpoint LSN" value={observation?.checkpoint_lsn} mono />
        <Entry label="Logical time" value={observation?.logical_time} />
        <Entry label="Engine heartbeat" value={observation?.heartbeat_at && <RelativeTime value={observation.heartbeat_at} now={now} />} />
        <Entry label="Source observation" value={observation?.source_observed_at && <RelativeTime value={observation.source_observed_at} now={now} />} />
        <Entry label="Replication slot" value={observation?.slot_name} mono />
        <Entry label="Slot active at observation" value={observation?.slot_active == null ? null : observation.slot_active ? "Yes" : "No"} />
        <Entry label="WAL distance" value={observation?.wal_distance_bytes != null ? byteSize(observation.wal_distance_bytes) : null} />
        <Entry label="Retained WAL" value={observation?.retained_wal_bytes != null ? byteSize(observation.retained_wal_bytes) : null} />
      </dl></section>
      <section><h2>Query context</h2><dl className="details-grid">
        <Entry label="Destination table">{query.destination_table && <div className="copy-value"><code>{query.destination_table}</code><CopyButton value={query.destination_table} label="Copy destination table" /></div>}</Entry>
        <Entry label="Publication" value={query.publication} mono />
        <Entry label="Created" value={query.created_at && <RelativeTime value={query.created_at} now={now} />} />
        <Entry label="Created by" value={query.created_by === user?.id ? "You" : query.created_by} />
      </dl></section>
    </div>
    <PublicationHistory buckets={buckets} stale={stale} />
  </>;
}

function Metric({ label, value, note, children }) {
  return <div className="metric"><span className="muted inline-label">{label}<InfoTip label={"About " + label.toLowerCase()}>{children}</InfoTip></span><strong>{value}</strong>{note && <span className="muted">{note}</span>}</div>;
}
function Entry({ label, value, mono, children }) {
  if (children == null && (value == null || value === "")) return null;
  return <div><dt>{label}</dt><dd className={mono ? "mono" : undefined}>{children ?? value}</dd></div>;
}
