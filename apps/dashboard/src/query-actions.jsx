import React, { useEffect, useState } from "react";
import { request } from "./request.js";
import { useMounted } from "./resources.js";

export function QueryActions({ query, path }) {
  const [pending, setPending] = useState(false);
  const [accepted, setAccepted] = useState(false);
  const [error, setError] = useState("");
  const mounted = useMounted();
  useEffect(() => { setAccepted(false); setError(""); }, [query.state, query.generation]);
  const action = query.state === "paused" ? "resume" : query.state === "failed" ? "retry" : "pause";
  const label = action === "resume" ? "Resume query" : action === "retry" ? "Retry query" : "Pause query";
  async function change() {
    if (pending || accepted || query.state === "pausing") return;
    setPending(true); setError("");
    try {
      await request(path + "/actions", { action, generation: query.generation });
      if (mounted.current) setAccepted(true);
    } catch (failure) { if (mounted.current) setError(failure.message); }
    finally { if (mounted.current) setPending(false); }
  }
  return <div className="query-actions">
    <button className="secondary" onClick={change} disabled={pending || accepted || query.state === "pausing"}>
      {query.state === "pausing" ? "Pausing…" : pending ? "Requesting…" : label}
    </button>
    {accepted && <span className="field-help" role="status">Request accepted. Waiting for the worker.</span>}
    {error && <span role="alert">{error}</span>}
  </div>;
}
