import { Ellipsis, Pause, Pencil, Play, RotateCcw, Trash2 } from "lucide-react";
import { Disclosure, closeDisclosure } from "./console-controls.jsx";
import { EditForm } from "./query-edit.jsx";
import React, { useEffect, useRef, useState } from "react";
import { Link, useOutletContext } from "react-router-dom";
import { request } from "./request.js";
import { useMounted } from "./resources.js";

export function QueryActions({ query, path }) {
  const { base } = useOutletContext();
  const busy = ["pausing", "rebuilding", "deleting", "restarting"].includes(query.state);
  const dialog = useRef(null);
  const deletePending = useRef(false);
  const [deleteTarget, setDeleteTarget] = useState(null);
  const [pending, setPending] = useState(false);
  const [accepted, setAccepted] = useState(false);
  const [error, setError] = useState("");
  const mounted = useMounted();
  useEffect(() => { setAccepted(false); setError(""); }, [query.state, query.generation]);
  useEffect(() => {
    if (deleteTarget) dialog.current?.showModal();
  }, [deleteTarget]);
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
  const ActionIcon = action === "pause" ? Pause : action === "resume" ? Play : RotateCcw;
  function selectAction(event, requestedAction) {
    closeDisclosure(event);
    void change(requestedAction);
  }
  return <div className="query-actions">
    {!busy && !pending && !accepted && <>
      {query.operation === "run" && <Link className="button secondary" to={base + "/queries/" + query.id + "/edit"}><Pencil />Edit</Link>}
      <Disclosure label="More query actions" icon={Ellipsis} iconOnly>
        <button type="button" className="secondary" onClick={(event) => selectAction(event, action)}><ActionIcon />{label}</button>
        {query.operation === "run" && <button type="button" className="secondary" onClick={(event) => selectAction(event, "restart")}><RotateCcw />Restart query</button>}
        <button type="button" className="secondary destructive-action" onClick={(event) => { closeDisclosure(event); setDeleteTarget(query); }}><Trash2 />Delete query</button>
      </Disclosure>
    </>}
    {deleteTarget && <dialog ref={dialog} className="console-dialog" aria-labelledby="delete-query-title"
      onCancel={(event) => { if (deletePending.current) event.preventDefault(); }} onClose={() => setDeleteTarget(null)}>
      <EditForm query={deleteTarget} path={path} base={base} deleting onCancel={() => dialog.current?.close()} pendingRef={deletePending} />
    </dialog>}
    {(pending || accepted) && <span className="field-help" role="status">{pending ? "Requesting…" : "Request accepted"}</span>}
    {error && <span role="alert">{error}</span>}
  </div>;
}
