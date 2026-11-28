import React, { useState } from "react";
import { request } from "./request.js";
import { useMounted, useResource } from "./resources.js";
import { timestamp } from "./operational.jsx";

function scopeLabel(configId) { return configId === "organization-write" ? "Read and write" : "Read only"; }

export function ApiKeys({ organizationId }) {
  const [revision, setRevision] = useState(0);
  const [page, setPage] = useState(0);
  const [name, setName] = useState("");
  const [scope, setScope] = useState("default");
  const [created, setCreated] = useState(null);
  const [pending, setPending] = useState(false);
  const [error, setError] = useState("");
  const [copyMessage, setCopyMessage] = useState("");
  const mounted = useMounted();
  const refresh = () => setRevision((value) => value + 1);
  const { items: keys, error: loadError } = useResource(`/api/auth/api-key/list?organizationId=${encodeURIComponent(organizationId)}&limit=25&offset=${page * 25}&sortBy=createdAt&sortDirection=desc&refresh=${revision}`);
  async function create(event) {
    event.preventDefault();
    if (pending || created) return;
    setPending(true); setError(""); setCopyMessage("");
    try {
      const result = await request("/api/auth/api-key/create", { organizationId, configId: scope, name: name.trim() });
      if (mounted.current) { setCreated(result); setName(""); setPage(0); refresh(); }
    } catch (failure) { if (mounted.current) { setError(failure.message); refresh(); } }
    finally { if (mounted.current) setPending(false); }
  }
  async function copy() {
    try { await navigator.clipboard.writeText(created.key); setCopyMessage("Copied API key."); }
    catch { setCopyMessage("Could not copy. Select the key and copy it manually."); }
  }
  return <section><div className="source-heading"><h2>API keys</h2><button className="secondary" onClick={refresh}>Refresh keys</button></div>
    <p className="field-help">Keys access only this organization’s REST API. They belong to the organization and remain active when their creator leaves. Keys expire after 90 days and allow 120 requests per minute. They cannot manage organization settings or members.</p>
    {created ? <div className="created-api-key" role="region" aria-label="New API key"><h3>Save your API key</h3><p>This is the only time the full key is shown. Store it in your secret manager before closing this panel.</p>
      <p><strong>{created.name}</strong> · {scopeLabel(created.configId)} · expires {timestamp(created.expiresAt)}</p>
      <label>API key<input className="mono" readOnly value={created.key} autoComplete="off" spellCheck={false} /></label>
      <div className="form-actions"><button className="secondary" onClick={copy}>Copy API key</button><button onClick={() => { setCreated(null); setCopyMessage(""); }}>I’ve saved this key</button></div>{copyMessage && <p role="status">{copyMessage}</p>}
    </div> : <form className="invite-form" onSubmit={create}><fieldset className="query-fields" disabled={pending}>
      <label>Key name<input value={name} onChange={(event) => setName(event.target.value)} maxLength={100} required placeholder="Production reporting" /></label>
      <label>Access<select value={scope} onChange={(event) => setScope(event.target.value)}><option value="default">Read only</option><option value="organization-write">Read and write</option></select><span className="field-help">Read only can inspect connections, queries and results. Read and write can also create, edit and delete queries and connections, and rotate saved connection passwords.</span></label>
      <button disabled={pending}>{pending ? "Creating…" : "Create API key"}</button>
    </fieldset></form>}
    {error && <p role="alert">{error}</p>}
    <details className="api-key-example"><summary>Use an API key</summary><p className="field-help">Use a Bearer header from a server or CLI. Keep keys out of browser bundles, URLs and source control. Set PGDERIVE_API_KEY in your shell or secret manager.</p><pre className="sql-panel">{`curl -H "Authorization: Bearer $PGDERIVE_API_KEY" \\\n  '${window.location.origin}/api/v1/organizations/${organizationId}/queries'`}</pre><p className="field-help">To rotate a key, create a replacement, update your API client, then revoke the old key.</p></details>
    {loadError && <p role="alert">{loadError}</p>}{!keys && !loadError && <p role="status">Loading API keys…</p>}
    {keys && <>{keys.apiKeys.length ? <><div className="table-wrap"><table><thead><tr><th>Name / prefix</th><th>Access</th><th>Status</th><th>Created</th><th>Expires</th><th>Last used</th><th>Actions</th></tr></thead><tbody>{keys.apiKeys.map((key) => <ApiKey key={key.id} value={key} refresh={refresh} onRevoked={() => { if (created?.id === key.id) setCreated(null); }} />)}</tbody></table></div>
      <div className="member-pagination"><button className="secondary" disabled={page === 0} onClick={() => setPage(page - 1)}>Previous</button><span>{keys.total} {keys.total === 1 ? "key" : "keys"} · page {page + 1}</span><button className="secondary" disabled={(page + 1) * 25 >= keys.total} onClick={() => setPage(page + 1)}>Next</button></div>
    </> : <><p>{page === 0 ? "No API keys yet." : "No API keys on this page."}</p>{page > 0 && <button className="secondary" onClick={() => setPage(page - 1)}>Previous</button>}</>}</>}
  </section>;
}
function ApiKey({ value, refresh, onRevoked }) {
  const [confirm, setConfirm] = useState(false);
  const [pending, setPending] = useState(false);
  const [error, setError] = useState("");
  const mounted = useMounted();
  async function revoke() {
    if (pending) return;
    setPending(true); setError("");
    try {
      await request("/api/auth/api-key/delete", { keyId: value.id, configId: value.configId });
      if (mounted.current) { onRevoked(); refresh(); }
    } catch (failure) { if (mounted.current) setError(failure.message); }
    finally { if (mounted.current) setPending(false); }
  }
  const expired = new Date(value.expiresAt).getTime() <= Date.now();
  return <tr><td>{value.name}<div className="field-help mono">{value.start}…</div></td><td>{scopeLabel(value.configId)}</td><td><span className={"check-label " + (!expired && value.enabled ? "passed" : "attention")}>{expired ? "Expired" : value.enabled ? "Active" : "Disabled"}</span></td><td>{timestamp(value.createdAt)}</td><td>{expired ? "Expired" : timestamp(value.expiresAt)}</td><td>{value.lastRequest ? timestamp(value.lastRequest) : "Never"}</td><td>{confirm ? <div><p>Revoke {value.name}? Clients using it will lose access immediately.</p><button className="danger-button" disabled={pending} onClick={revoke}>{pending ? "Revoking…" : "Confirm revocation"}</button> <button className="secondary" disabled={pending} onClick={() => setConfirm(false)}>Cancel</button></div> : <button className="text-button" onClick={() => setConfirm(true)}>Revoke key</button>}{error && <p role="alert">{error}</p>}</td></tr>;
}
