import React, { useState } from "react";
import { Link, Navigate, useLocation } from "react-router-dom";
import { request } from "./request.js";

export function AuthPage({ user, home, signup, onAuthenticated, loadError }) {
  const location = useLocation();
  const [pending, setPending] = useState(false);
  const [error, setError] = useState("");
  if (user && !home) return <div className="auth-card" role={loadError ? "alert" : "status"}>{loadError || "Loading organizations…"}</div>;
  if (user) return <Navigate to={location.state?.from || home} replace />;

  async function submit(event) {
    event.preventDefault();
    const fields = Object.fromEntries(new FormData(event.currentTarget));
    setPending(true);
    setError("");
    try {
      const result = await request(`/api/auth/${signup ? "sign-up/email" : "sign-in/email"}`, fields);
      onAuthenticated(result.user);
    } catch (failure) { setError(failure.message); }
    finally { setPending(false); }
  }

  return (
    <div className="auth-page">
      <Link className="wordmark" to="/">pgderive<span>.</span></Link>
      <main className="auth-card">
        <h1>{signup ? "Create your account" : "Sign in to Pgderive"}</h1>
        <form key={signup} onSubmit={submit}>
          {signup && <label>Name<input name="name" autoComplete="name" required /></label>}
          <label>Email<input name="email" type="email" autoComplete="email" required /></label>
          <label>Password<input name="password" type="password" minLength={signup ? 8 : undefined}
            autoComplete={signup ? "new-password" : "current-password"} required /></label>
          <button disabled={pending}>{pending ? "Working…" : signup ? "Create account" : "Sign in"}</button>
        </form>
        {error && <p role="alert">{error}</p>}
        <p className="auth-switch"><Link to={signup ? "/sign-in" : "/sign-up"} state={location.state}>
          {signup ? "Already have an account? Sign in" : "New to Pgderive? Create an account"}
        </Link></p>
      </main>
    </div>
  );
}
