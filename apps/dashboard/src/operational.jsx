import { Activity, ChevronDown, HardDrive, Rows3, Timer } from "lucide-react";
import React from "react";
import { useObservationClock, useLiveResource } from "./resources.js";
import { observationHealth, publicationLag } from "./operational-values.js";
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
  const observationNow = useObservationClock();
  const wallNow = Date.now();
  const count = outputCount(output, Math.max(0, observationNow - (countRequestedAt ?? observationNow)), Boolean(outputError));
  const observation = query.operational;
  const { age, healthy, stale, label: healthLabel } = observationHealth(query, observationNow, requestedAt, requestError);
  const buckets = publicationBuckets(observation);
  const latest = buckets?.at(-2);
  const rate = latest && Number.isFinite(Number(latest.changes)) ? new Intl.NumberFormat(undefined, { maximumFractionDigits: 2 }).format(Number(latest.changes) / 60) : null;
  const caughtUp = healthy && observation.wal_distance_bytes != null && Number(observation.wal_distance_bytes) === 0;
  const lag = publicationLag(observation);
  const noSourceChanges = lag == null && healthy && Boolean(observation.end_lsn) && !observation.commit_lsn;
  const lagText = lag == null ? (noSourceChanges ? "Idle" : "—")
    : lag < 1000 ? lag + " ms" : (lag / 1000).toFixed(1) + " s";
  const showRetainedMetric = rate == null && observation?.retained_wal_bytes != null;
  const lagNote = noSourceChanges ? "No source changes published"
    : healthy ? (lag == null ? "Awaiting first sample" : caughtUp ? "Up to date" : "Observed " + Math.floor(age) + "s ago")
    : (stale || query.state === "running" ? healthLabel : null);
  const slotNote = observation?.slot_active == null ? null
    : (stale ? "Slot last seen " : "Slot ") + (observation.slot_active ? "active" : "inactive");
  return <>
    <div className="metric-grid">
      <Metric icon={Timer} label="Last publication lag" value={lagText} note={lagNote}>
        Time from the latest published source commit to the progress write inside its publication transaction. Idle means no source changes have been published.
      </Metric>
      <Metric icon={Rows3} label="Result rows" value={count.text} note={count.label}>
        {output?.ready ? <>Exact count measured {timestamp(output.measured_at)} at {output.end_lsn}.</> : "Counts are collected in the background with a three-second statement limit."}
      </Metric>
      {rate != null && <Metric icon={Activity} label="Throughput" value={rate + " changes/s"} note={stale ? "Last observed minute" : "Previous completed minute"}>
        Published source row changes per second over the previous completed minute.
      </Metric>}
      {showRetainedMetric && <Metric icon={HardDrive} label="Retained WAL" value={byteSize(observation.retained_wal_bytes)} note={slotNote}>
        WAL PostgreSQL is keeping for this replication slot, including unrelated writes.
      </Metric>}
    </div>
    {!stale && query.state === "running" && observation?.idle_wal_warning && <div className="operational-alert" role="status">
      <strong>Idle query retaining WAL</strong>
      <p>The slot retains {byteSize(observation.retained_wal_bytes)} with no publication progress for at least 15 minutes. Check source storage and slot activity.</p>
    </div>}
    {observation?.alerts?.length > 0 && <div className="operational-alert" role="alert"><h2>Engine health needs attention</h2><ul>{observation.alerts.map((alert) => <li key={alert}>{alerts[alert] || "The engine reported an unexpected health alert. Contact support."}</li>)}</ul></div>}
    <div className="operational-sections">
      <section><h2 className="inline-label">Source progress <InfoTip label="About source progress">WAL distance measures bytes beyond the processed source position. Retained WAL measures bytes kept by the replication slot. Both can include unrelated writes.</InfoTip></h2><dl className="details-grid compact-details">
        <Entry label="Published end LSN" value={observation?.end_lsn} mono />
        <Entry label="Last published source commit time" value={observation?.end_lsn && (observation.source_commit_at ? <RelativeTime value={observation.source_commit_at} now={wallNow} /> : "None yet")} />
        <Entry label="Engine heartbeat" value={observation?.heartbeat_at && <RelativeTime value={observation.heartbeat_at} now={wallNow} />} />
        <Entry label="Slot active at observation" value={observation?.slot_active == null ? null : <span className="inline-label"><span className={"health-indicator " + (observation.slot_active ? "healthy" : "")} aria-hidden="true" />{observation.slot_active ? "Active" : "Inactive"}</span>} />
      </dl>
      {observation && <details className="source-progress-details">
        <summary className="chevron-summary"><ChevronDown />Details</summary>
        <dl className="details-grid compact-details">
          <Entry label="Engine phase" value={phases[observation?.phase]} />
          <Entry label="Last published source commit LSN" value={observation?.commit_lsn} mono />
          <Entry label="Checkpoint LSN" value={observation?.checkpoint_lsn} mono />
          <Entry label={<>Safe resume LSN <InfoTip label="About safe resume LSN">Where Pgderive can safely resume reading WAL. While the query is idle, this position can move ahead of the last publication.</InfoTip></>} value={observation?.resume_lsn} mono />
          <Entry label="Logical time" value={observation?.logical_time} />
          <Entry label="Source observation" value={observation?.source_observed_at && <RelativeTime value={observation.source_observed_at} now={wallNow} />} />
          <Entry label="Replication slot">{observation?.slot_name && <div className="slot-value"><code title={observation.slot_name}>{observation.slot_name}</code><CopyButton value={observation.slot_name} label="Copy replication slot name" /></div>}</Entry>
          <Entry label="WAL distance" value={observation?.wal_distance_bytes != null && observation.wal_distance_bytes !== observation.retained_wal_bytes ? byteSize(observation.wal_distance_bytes) : null} />
          {!showRetainedMetric && <Entry label="Retained WAL" value={observation?.retained_wal_bytes != null ? byteSize(observation.retained_wal_bytes) : null} />}
        </dl>
      </details>}
      </section>
      <section><h2>Query context</h2><dl className="details-grid">
        <Entry label="Destination table">{query.destination_table && <div className="copy-value"><code>{query.destination_table}</code><CopyButton value={query.destination_table} label="Copy destination table" /></div>}</Entry>
        <Entry label="Publication" value={query.publication && <code>{query.publication}</code>} />
        <Entry label="Created" value={query.created_at && <RelativeTime value={query.created_at} now={wallNow} />} />
        <Entry label="Created by" value={query.created_by === user?.id ? "You" : query.created_by} />
      </dl></section>
    </div>
    <PublicationHistory buckets={buckets} stale={stale} />
  </>;
}

function Metric({ icon: Icon, label, value, note, children }) {
  return <div className="metric"><span className="muted inline-label"><Icon aria-hidden="true" />{label}<InfoTip label={"About " + label.toLowerCase()}>{children}</InfoTip></span><strong>{value}</strong>{note && <span className="muted">{note}</span>}</div>;
}
function Entry({ label, value, mono, children }) {
  if (children == null && (value == null || value === "")) return null;
  return <div><dt className={typeof label === "string" ? undefined : "inline-label"}>{label}</dt><dd className={mono ? "mono" : undefined}>{children ?? value}</dd></div>;
}
