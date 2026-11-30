import { Copy, Download, KeyRound } from "lucide-react";
import { closeDisclosure, Disclosure, InfoTip } from "./console-controls.jsx";
import React, { useEffect, useState } from "react";
import { TableLoading } from "./table-loading.jsx";
import { useLiveResource, useMounted, useObservationClock } from "./resources.js";
import { timestamp } from "./operational.jsx";
import { isNumeric, resultValue } from "./result-values.js";
import { sampleChanges, sampleCsv, sampleJson } from "./result-snapshots.js";

function rowCount(rows) { return rows.length + (rows.length === 1 ? " row" : " rows"); }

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
      if (mounted.current) setMessage(`Copied ${rowCount(snapshot.rows)} as JSON.`);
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
      setMessage(`Downloaded ${rowCount(result.rows)} as ${format.toUpperCase()}.`);
    } catch { setError("Could not download the sample. Try again."); }
  }
  return <>
    {!stale && <Disclosure label="Export" icon={Download} className="sample-tools">
      <button type="button" className="secondary" disabled={pending} onClick={(event) => { closeDisclosure(event); void copy(); }}><Copy />Copy JSON</button>
      <button type="button" className="secondary" onClick={(event) => { closeDisclosure(event); download("csv"); }}><Download />Download CSV</button>
      <button type="button" className="secondary" onClick={(event) => { closeDisclosure(event); download("json"); }}><Download />Download JSON</button>
    </Disclosure>}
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
  return <section className="query-results">
    <div className="section-heading"><h2 className="inline-label">Results <InfoTip label="About result samples">
      Up to 100 committed rows, refreshed automatically. Highlights mark new sample rows; order and membership can change. JSON preserves exact values and NULLs. CSV leaves NULL cells blank and escapes formula-like values.
      {result?.ready && result.end_lsn && <> Snapshot {timestamp(result.measured_at)} · Source position <code>{result.end_lsn}</code>.</>}
    </InfoTip></h2>{result?.ready && <SampleTools result={result} filename={`pgderive-query-${queryId}-sample`} stale={stale} />}</div>
    {error && <p role="alert">{error}</p>}
    {stale && result?.ready && <p role="status">Last successful sample · Export unavailable</p>}
    {!result && !error && <TableLoading label="Loading results" columns={4} />}
    {result && !result.ready && <p>No committed result is available yet.</p>}
    {result?.ready && <>
      <p className="field-help">
        {rowCount(result.rows)}{result.has_more ? " (limited to 100)" : ""} · {stale ? "Last checked" : "Checked"} {checked} ago</p>
      <p className="sample-change-status" role="status">{current.comparable && (added.size || current.removed) ? `${added.size} ${added.size === 1 ? "row" : "rows"} appeared · ${current.removed} ${current.removed === 1 ? "row" : "rows"} left the sample since the previous refresh.` : ""}</p>
      {result.rows.length === 0 ? <p>No result rows yet.</p> : <div className="table-wrap results-table"><table>
        <thead><tr>{result.columns.map((column) => <th key={column.name} className={isNumeric(column.type) ? "numeric" : undefined}>{column.name}{result.proven_key?.includes(column.name) && <span className="result-key-marker" title="Part of the proven result key"><KeyRound aria-hidden="true" /><span className="sr-only"> (part of the proven result key)</span></span>}<span className="result-column-type">{column.type}</span></th>)}<th className="result-filler" aria-hidden="true" /></tr></thead>
        <tbody>{result.rows.map((row, index) => <tr key={index} className={added.has(index) ? "sample-row-added" : undefined} title={added.has(index) ? "New in this sample" : undefined}>{result.columns.map((column) => <td key={column.name} className={isNumeric(column.type) ? "numeric" : undefined}><span className="result-cell-value">{row[column.name] == null ? <span className="muted">NULL</span> : resultValue(row[column.name], column.type)}</span></td>)}<td className="result-filler" aria-hidden="true" /></tr>)}</tbody>
      </table></div>}
    </>}
  </section>;
}
