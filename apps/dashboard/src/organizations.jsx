import React, { useState } from "react";
import { Link, useNavigate } from "react-router-dom";
import { request } from "./request.js";
import { useMounted } from "./resources.js";

export function NewOrganization({ user, organizations, onCreated, onSignOut, loadError }) {
  const navigate = useNavigate();
  const mounted = useMounted();
  const [pending, setPending] = useState(false);
  const [error, setError] = useState("");
  const existing = organizations?.[0];

  async function create(event) {
    event.preventDefault();
    const name = new FormData(event.currentTarget).get("name").trim();
    if (!name) return;
    setPending(true);
    setError("");
    try {
      const organization = await request("/api/auth/organization/create", { name, slug: crypto.randomUUID() });
      if (mounted.current) {
        onCreated(organization);
        navigate(`/org/${organization.id}/connections`);
      }
    } catch (failure) { setError(failure.message); }
    finally { setPending(false); }
  }

  async function signOut() {
    try { await onSignOut(); } catch (failure) { setError(failure.message); }
  }

  return (
    <div className="auth-page">
      <Link className="wordmark" to="/">pgderive<span>.</span></Link>
      <main className="auth-card">
        {existing && <Link className="back-link" to={`/org/${existing.id}/queries`}>← Back to workspace</Link>}
        <h1>Create an organization</h1>
        <p className="muted">Your team’s connections and queries live here.</p>
        <form onSubmit={create}>
          <label>Organization name<input name="name" maxLength={100} required autoFocus /></label>
          <button disabled={pending || !organizations}>{pending ? "Creating…" : "Create organization"}</button>
        </form>
        {(error || loadError) && <p role="alert">{error || loadError}</p>}
        <div className="onboarding-account"><span>{user.email}</span><button className="text-button" onClick={signOut}>Sign out</button></div>
      </main>
    </div>
  );
}
