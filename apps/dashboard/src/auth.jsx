import { Wordmark } from "./console-controls.jsx";
import { ThemeSelect } from "./theme.jsx";
import React, { useState } from "react";
import { Link, Navigate, useLocation } from "react-router-dom";
import { safeReturnPath } from "./auth-values.js";
import { useMounted } from "./resources.js";
import { request } from "./request.js";

function legalUrl(value) {
  try {
    const url = new URL(value);
    return url.protocol === "https:" && !url.username && !url.password ? url.href : null;
  } catch {
    return null;
  }
}

const termsUrl = legalUrl(import.meta.env.VITE_TERMS_URL);
const privacyUrl = legalUrl(import.meta.env.VITE_PRIVACY_URL);

export function AuthPage({ user, home, signup, onAuthenticated, loadError }) {
  const location = useLocation();
  const mounted = useMounted();
  const [pending, setPending] = useState(false);
  const [error, setError] = useState("");
  if (user && !home) return <div className="auth-card" role={loadError ? "alert" : "status"}>{loadError || "Loading organizations…"}</div>;
  if (user) return <Navigate to={safeReturnPath(location.state?.from, signup && !user.emailVerified ? "/verify-email" : home)} replace />;

  async function submit(event) {
    event.preventDefault();
    if (pending) return;
    const fields = Object.fromEntries(new FormData(event.currentTarget));
    if (signup) fields.callbackURL = window.location.origin + safeReturnPath(location.state?.from, "/verify-email");
    setPending(true);
    setError("");
    try {
      const result = await request(`/api/auth/${signup ? "sign-up/email" : "sign-in/email"}`, fields);
      if (mounted.current) onAuthenticated(result.user);
    } catch (failure) { if (mounted.current) setError(failure.message); }
    finally { if (mounted.current) setPending(false); }
  }

  return (
    <div className="auth-page">
      <header className="auth-header"><Wordmark /><ThemeSelect /></header>
      <main className="auth-card">
        <h1>{signup ? "Create your account" : "Sign in to Pgderive"}</h1>
        <p className="muted">Keep SQL query results in sync with PostgreSQL as your data changes.</p>
        {!signup && new URLSearchParams(location.search).get("reset") === "success" && <p role="status">Your password was updated. Sign in with your new password.</p>}
        <form key={signup} onSubmit={submit}><fieldset className="query-fields" disabled={pending}>
          {signup && <label>Name<input name="name" autoComplete="name" required /></label>}
          <label>Email<input name="email" type="email" autoComplete="email" required /></label>
          <label>Password<input name="password" type="password" minLength={signup ? 8 : undefined}
            autoComplete={signup ? "new-password" : "current-password"} maxLength={128} required /></label>
          <button disabled={pending}>{pending ? "Working…" : signup ? "Create account" : "Sign in"}</button>
        </fieldset></form>
        {error && <p role="alert">{error}</p>}
        {!signup && <p><Link to="/forgot-password" state={location.state}>Forgot password?</Link></p>}
        <p className="auth-switch"><Link to={signup ? "/sign-in" : "/sign-up"} state={location.state}>
          {signup ? "Already have an account? Sign in" : "New to Pgderive? Create an account"}
        </Link></p>
        {termsUrl && privacyUrl && <nav className="auth-legal" aria-label="Legal">
          <a href={termsUrl} target="_blank" rel="noopener noreferrer">Terms of Service</a>
          <a href={privacyUrl} target="_blank" rel="noopener noreferrer">Privacy Policy</a>
        </nav>}
      </main>
    </div>
  );
}
