import React from "react";

const minuteMs = 60_000;
const windowMinutes = 60;
const countLabel = new Intl.NumberFormat();

export function PublicationHistory({ observation, stale }) {
  const observedAt = Date.parse(observation?.source_observed_at);
  if (!Number.isFinite(observedAt) || !Array.isArray(observation?.publication_history)) return null;
  const currentMinute = Math.floor(observedAt / minuteMs) * minuteMs;
  const recorded = new Map(observation.publication_history.map((entry) => [Date.parse(entry.minute), entry]));
  const buckets = Array.from({ length: windowMinutes }, (_, index) =>
    recorded.get(currentMinute - (windowMinutes - 1 - index) * minuteMs));
  const latest = buckets.at(-2);

  return <section className="publication-history">
    <h2>Publication throughput</h2>
    <p className="field-help">{stale ? "Last observed history · " : ""}Last 60 minutes through {new Date(observedAt).toLocaleTimeString([], { hour: "numeric", minute: "2-digit" })}.
      {" "}Blank minutes have no recorded publications. The current minute may be partial.</p>
    <div className="publication-charts">
      <HistoryChart label="Source transactions" field="transactions" buckets={buckets}
        rate={latest ? `${countLabel.format(BigInt(latest.transactions))} transactions/min` : null} />
      <HistoryChart label="Source row changes" field="changes" buckets={buckets}
        rate={latest ? `${countLabel.format(Number(latest.changes) / 60)} changes/s` : null} />
    </div>
  </section>;
}

function HistoryChart({ label, field, buckets, rate }) {
  const maximum = Math.max(1, ...buckets.map((entry) => entry ? Number(entry[field]) : 0));
  return <div className="metric">
    <span>{label}</span>
    <strong>{rate || "No publication recorded"}</strong>
    <span className="field-help">Previous completed minute</span>
    <div className="publication-sparkline" aria-hidden="true">
      {buckets.map((entry, index) => <span key={index} className={entry ? "recorded" : undefined}
        style={{ "--bucket-height": entry && Number(entry[field]) > 0 ? `${Math.max(3, 100 * Number(entry[field]) / maximum)}%` : "0%" }} />)}
    </div>
    <details className="field-help"><summary>Recorded minutes</summary>
      <ul>{buckets.filter(Boolean).reverse().map((entry) => <li key={entry.minute}>
        <time dateTime={entry.minute}>{new Date(entry.minute).toLocaleTimeString([], { hour: "numeric", minute: "2-digit" })}</time>
        {" · "}{countLabel.format(BigInt(entry[field]))}
      </li>)}</ul>
    </details>
  </div>;
}
