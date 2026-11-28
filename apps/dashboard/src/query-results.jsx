import React, { useEffect, useState } from "react";
import { TableLoading } from "./table-loading.jsx";
import { useLiveResource, useMounted, useObservationClock } from "./resources.js";
import { timestamp } from "./operational.jsx";
import { isNumeric, resultValue } from "./result-values.js";
import { sampleChanges, sampleCsv, sampleJson } from "./result-snapshots.js";

function SampleTools({ result, filename, stale }) {
  const [message, setMessage] = useState("");
  const [error, setError] = useState("");
  const [pending, setPending] = useState(false);
  const mounted = useMounted();
  useEffect(() => { setMessage(""); setError(""); }, [result]);
  async function copy() {
    if (pending) return;
    const snapshot = result;
    setPending(true); setMessage(""); setError("");
    try {
      await navigator.clipboard.writeText(sampleJson(snapshot));
      if (mounted.current) setMessage(`Copied ${snapshot.rows.length} sample rows as JSON.`);
    } catch {
      if (mounted.current) setError("Could not copy to clipboard. Download JSON instead.");
    } finally { if (mounted.current) setPending(false); }
  }
  function download(format) {
    setMessage(""); setError("");
    try {
      const content = format === "csv" ? sampleCsv(result) : sampleJson(result);
      const url = URL.createObjectURL(new Blob([content], { type: format === "csv" ? "text/csv;charset=utf-8" : "application/json" }));
      const link = document.createElement("a");
      link.href = url; link.download = filename + "." + format;
      link.click();
      setTimeout(() => URL.revokeObjectURL(url), 1000);
      setMessage(`Downloaded ${result.rows.length} sample rows as ${format.toUpperCase()}.`);
    } catch { setError("Could not download the sample. Try again."); }
  }
  return <>
    <div className="sample-tools" aria-label="Export displayed sample">
      <button className="secondary" disabled={pending || stale} onClick={copy}>{pending ? "Copying…" : "Copy JSON"}</button>
      <button className="secondary" disabled={stale} onClick={() => download("csv")}>Download CSV</button>
      <button className="secondary" disabled={stale} onClick={() => download("json")}>Download JSON</button>
    </div>
    <details className="field-help"><summary>Export formats</summary><p>JSON preserves exact values and NULLs. CSV leaves NULL cells blank and prefixes formula-like cells with an apostrophe for spreadsheet safety. Exports contain only this sample, up to 100 rows.</p></details>
    {message && <p role="status">{message}</p>}{error && <p role="alert">{error}</p>}
  </>;
}

export function QueryResults({ path, queryId }) {
  const { value: result, error, requestedAt, receivedAt } = useLiveResource(path);
  const now = useObservationClock();
  const checkedSeconds = Math.floor(Math.max(0, now - (receivedAt ?? now)) / 1000);
  const checked = checkedSeconds < 60 ? `${checkedSeconds}s` : `${Math.floor(checkedSeconds / 60)}m`;
  const stale = Boolean(error) || (result?.ready && (!Number.isFinite(requestedAt) || now - requestedAt >= 10000));
  const [comparison, setComparison] = useState({ result: null, changes: sampleChanges(null, null) });
  useEffect(() => {
    setComparison((previous) => ({ result, changes: sampleChanges(previous.result, result) }));
  }, [result]);
  const current = comparison.result === result ? comparison.changes : sampleChanges(null, result);
  const added = new Set(current.added);
  return <section className="query-results"><h2>Results</h2>
    <p className="muted">Sample of the latest committed result, refreshed automatically. Up to 100 rows.</p>
    {error && <p role="alert">{error}</p>}
    {stale && result?.ready && <p role="status">Showing the last successful sample. Exports are disabled until a fresh sample arrives.</p>}
    {!result && !error && <TableLoading label="Loading results" columns={4} />}
    {result && !result.ready && <p>No committed result is available yet.</p>}
    {result?.ready && <>
      {result.proven_key?.length > 0 && <p className="field-help">
        Proven result key {result.proven_key.map((name) => <code key={name}>{name}</code>).reduce((items, name) => [items, ", ", name])}
      </p>}
      <p className="field-help">{result.rows.length} sample rows · {stale ? "Last successful check" : "Checked"} {checked} ago · snapshot {timestamp(result.measured_at)} · source position <code>{result.end_lsn}</code></p>
      <SampleTools result={result} filename={`pgderive-query-${queryId}-sample`} stale={stale} />
      <p className="sample-change-status" role="status">{current.comparable && (added.size || current.removed) ? `${added.size} ${added.size === 1 ? "row" : "rows"} appeared · ${current.removed} ${current.removed === 1 ? "row" : "rows"} left the sample since the previous refresh.` : ""}</p>
      <p className="field-help">Highlights show new sample rows. Sample order and membership can change.</p>
      {result.rows.length === 0 ? <p>No result rows yet.</p> : <div className="table-wrap"><table>
        <thead><tr>{result.columns.map((column) => <th key={column.name} className={isNumeric(column.type) ? "numeric" : undefined}>{column.name}{result.proven_key?.includes(column.name) && <span className="result-key-marker" title="Part of the proven result key">Key</span>}<span className="result-column-type">{column.type}</span></th>)}</tr></thead>
        <tbody>{result.rows.map((row, index) => <tr key={index} className={added.has(index) ? "sample-row-added" : undefined} title={added.has(index) ? "New in this sample" : undefined}>{result.columns.map((column) => <td key={column.name} className={isNumeric(column.type) ? "numeric" : undefined}>{row[column.name] == null ? <span className="muted">NULL</span> : resultValue(row[column.name], column.type)}</td>)}</tr>)}</tbody>
      </table></div>}
      {result.has_more && <p className="muted">More rows exist. This view and its exports contain only 100 sample rows.</p>}
    </>}
  </section>;
}
