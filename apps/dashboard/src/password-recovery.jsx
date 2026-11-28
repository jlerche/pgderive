import React, { useEffect, useState } from "react";
import { Link, useLocation, useNavigate } from "react-router-dom";
import { request } from "./request.js";
import { safeReturnPath } from "./auth-values.js";
import { useMounted } from "./resources.js";

export function ForgotPassword() {
  const [pending, setPending] = useState(false);
  const [sent, setSent] = useState(false);
  const [error, setError] = useState("");
  const mounted = useMounted();
  const location = useLocation();
  async function submit(event) {
    event.preventDefault();
    if (pending) return;
    const email = new FormData(event.currentTarget).get("email").trim();
    setPending(true); setError("");
    try {
      await request("/api/auth/request-password-reset", { email, redirectTo: window.location.origin + "/reset-password" });
      if (mounted.current) setSent(true);
    } catch (failure) { if (mounted.current) setError(failure.message); }
    finally { if (mounted.current) setPending(false); }
  }
  return <div className="auth-page"><Link className="wordmark" to="/">pgderive<span>.</span></Link><main className="auth-card"><h1>Reset your password</h1>
    {sent ? <><p role="status">If an account exists for that email, check your inbox and spam folder for a reset link. The link expires in one hour.</p><p className="field-help">If it does not arrive, wait a moment and try again.</p><button className="secondary" onClick={() => setSent(false)}>Try another request</button></> : <form onSubmit={submit}><fieldset className="query-fields" disabled={pending}><label>Email<input type="email" name="email" autoComplete="email" maxLength={254} required /></label><button disabled={pending}>{pending ? "Requesting…" : "Send reset link"}</button></fieldset></form>}
    {error && <p role="alert">{error}</p>}<p><Link to="/sign-in" state={{ from: safeReturnPath(location.state?.from) }}>Back to sign in</Link></p>
  </main></div>;
}
export function ResetPassword() {
  const location = useLocation();
  const navigate = useNavigate();
  const [token, setToken] = useState(() => new URLSearchParams(location.search).get("token"));
  const [invalid, setInvalid] = useState(() => Boolean(new URLSearchParams(location.search).get("error")));
  const [password, setPassword] = useState("");
  const [confirmation, setConfirmation] = useState("");
  const [pending, setPending] = useState(false);
  const [error, setError] = useState("");
  const mounted = useMounted();
  useEffect(() => {
    // Replace the landing URL; retain the token in this component, not browser storage.
    if (location.search) navigate("/reset-password", { replace: true });
  }, [location.search, navigate]);
  async function submit(event) {
    event.preventDefault();
    if (pending || !token) return;
    if (password !== confirmation) { setError("The passwords do not match."); return; }
    setPending(true); setError("");
    try {
      await request("/api/auth/reset-password", { token, newPassword: password });
      if (mounted.current) {
        setToken(null); setPassword(""); setConfirmation("");
        // Reload session state after server-side revocation; do not sign out an
        // unrelated account if this link was opened while another user was signed in.
        window.location.replace("/sign-in?reset=success");
      }
    } catch (failure) {
      if (mounted.current) {
        setError(failure.message); setPassword(""); setConfirmation("");
        if (["INVALID_TOKEN", "TOKEN_EXPIRED"].includes(failure.code)) { setInvalid(true); setToken(null); }
      }
    } finally { if (mounted.current) setPending(false); }
  }
  return <div className="auth-page"><Link className="wordmark" to="/">pgderive<span>.</span></Link><main className="auth-card"><h1>Choose a new password</h1>
    {!token || invalid ? <><p role="alert">This reset link is missing, invalid, expired, or already used. Request a new link to continue.</p><Link to="/forgot-password">Request a new reset link</Link></> : <><p className="field-help">Use 8–128 characters. Resetting signs out existing sessions for this account.</p><form onSubmit={submit}><fieldset className="query-fields" disabled={pending}><label>New password<input type="password" autoComplete="new-password" minLength={8} maxLength={128} required value={password} onChange={(event) => setPassword(event.target.value)} /></label><label>Confirm new password<input type="password" autoComplete="new-password" minLength={8} maxLength={128} required value={confirmation} onChange={(event) => setConfirmation(event.target.value)} /></label><button disabled={pending}>{pending ? "Updating…" : "Update password"}</button></fieldset></form></>}
    {error && <p role="alert">{error}</p>}
  </main></div>;
}
