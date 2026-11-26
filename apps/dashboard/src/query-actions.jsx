import React, { useEffect, useState } from "react";
import { Link, useOutletContext } from "react-router-dom";
import { request } from "./request.js";
import { useMounted } from "./resources.js";

export function QueryActions({ query, path }) {
  const { base } = useOutletContext();
  const busy = ["pausing", "rebuilding", "deleting", "restarting"].includes(query.state);
  const [pending, setPending] = useState(false);
  const [accepted, setAccepted] = useState(false);
  const [error, setError] = useState("");
  const mounted = useMounted();
  useEffect(() => { setAccepted(false); setError(""); }, [query.state, query.generation]);
  const action = query.state === "paused" ? "resume" : query.state === "failed" ? "retry" : "pause";
  const label = action === "resume" ? "Resume query" : action === "retry" ? query.operation === "delete" ? "Retry deletion" : query.operation === "rebuild" ? "Retry rebuild" : "Retry query" : "Pause query";
  async function change(requestedAction) {
    if (pending || accepted || busy) return;
    setPending(true); setError("");
    try {
      await request(path + "/actions", { action: requestedAction, generation: query.generation });
      if (mounted.current) setAccepted(true);
    } catch (failure) { if (mounted.current) setError(failure.message); }
    finally { if (mounted.current) setPending(false); }
  }
  return <div className="query-actions">
    <button className="secondary" onClick={() => change(action)} disabled={pending || accepted || busy}>
      {busy ? query.state === "restarting" ? "Restarting…" : query.state === "rebuilding" ? "Rebuilding…" : query.state === "deleting" ? "Deleting…" : "Pausing…" : pending ? "Requesting…" : label}
    </button>
    {!busy && !pending && !accepted && <>
      {query.operation === "run" && <button className="secondary" onClick={() => change("restart")}>Restart query</button>}
      {query.operation === "run" && <Link className="button secondary" to={base + "/queries/" + query.id + "/edit"}>Edit and rebuild</Link>}
      <Link className="button secondary" to={base + "/queries/" + query.id + "/delete"}>Delete</Link>
    </>}
    {accepted && <span className="field-help" role="status">Request accepted. Waiting for the worker.</span>}
    {error && <span role="alert">{error}</span>}
  </div>;
}
