import React, { useState } from "react";
import { connectionFields, connectionUrl } from "./connection-url.js";

export function ConnectionInput({ endpoint }) {
  const [mode, setMode] = useState("fields");
  const [fields, setFields] = useState({ host: endpoint?.host || "", port: String(endpoint?.port || 5432), database: endpoint?.database || "", user: endpoint?.user || "", password: "", tls: endpoint?.transport === "unencrypted" ? "disable" : "verify-full" });
  const [pasted, setPasted] = useState("");
  const [error, setError] = useState("");
  let dsn = "";
  try { dsn = mode === "paste" ? pasted : connectionUrl(fields); } catch { /* Incomplete fields are checked on submit. */ }
  function field(key, value) { setFields({ ...fields, [key]: value }); setError(""); }
  function switchMode(next) {
    try {
      if (next === "fields" && pasted) setFields(connectionFields(pasted));
      if (next === "paste") setPasted(dsn);
      setMode(next); setError("");
    } catch (failure) { setError(failure.message); }
  }
  return <div className="connection-input">
    {endpoint && <p className="field-help">Provide any required password again. Stored credentials are never loaded into this form.</p>}
    <div className="input-mode" role="group" aria-label="Connection input mode">
      <button type="button" className="secondary" aria-pressed={mode === "fields"} onClick={() => switchMode("fields")}>Connection fields</button>
      <button type="button" className="secondary" aria-pressed={mode === "paste"} onClick={() => switchMode("paste")}>Paste URL</button>
    </div>
    {mode === "paste" ? <label>PostgreSQL URL<input type="password" name="dsn" value={pasted} onChange={(event) => { setPasted(event.target.value); setError(""); }} autoComplete="off" maxLength={2048} required /><span className="field-help">Use sslmode=verify-full for verified TLS. URLs without an SSL mode are unencrypted.</span></label> : <>
      <div className="form-columns"><label>Host<input value={fields.host} onChange={(event) => field("host", event.target.value)} placeholder="database.example.com" required /></label><label>Port<input type="number" min="1" max="65535" value={fields.port} onChange={(event) => field("port", event.target.value)} required /></label></div>
      <label>Database<input value={fields.database} onChange={(event) => field("database", event.target.value)} required /></label>
      <div className="form-columns"><label>User<input value={fields.user} onChange={(event) => field("user", event.target.value)} autoComplete="off" required /></label><label>Password<input type="password" value={fields.password} onChange={(event) => field("password", event.target.value)} autoComplete="off" /></label></div>
      <label>Transport<select value={fields.tls} onChange={(event) => field("tls", event.target.value)}><option value="verify-full">TLS — verify certificate and hostname</option><option value="disable">Unencrypted</option></select><span className="field-help">TLS uses the server’s trusted certificate authorities. Private CA certificates must be configured by the deployment operator.</span></label>
      <input type="hidden" name="dsn" value={dsn} />
    </>}
    {error && <p role="alert">{error}</p>}
  </div>;
}
