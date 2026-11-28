import { ChevronLeft } from "lucide-react";
import { Wordmark } from "./console-controls.jsx";
import React, { useState } from "react";
import { Link, useNavigate } from "react-router-dom";
import { request } from "./request.js";
import { organizationSlug, organizationUrl } from "./organization-values.js";
import { useMounted } from "./resources.js";

export function NewOrganization({ user, organizations, onCreated, onSignOut, loadError }) {
  const navigate = useNavigate();
  const mounted = useMounted();
  const [name, setName] = useState("");
  const [slug, setSlug] = useState("");
  const [customSlug, setCustomSlug] = useState(false);
  const [pending, setPending] = useState(false);
  const [error, setError] = useState("");
  const existing = organizations?.[0];

  async function create(event) {
    event.preventDefault();
    const trimmed = name.trim();
    if (!trimmed || pending) return;
    setPending(true);
    setError("");
    try {
      const organization = await request("/api/auth/organization/create", { name: trimmed, slug });
      if (mounted.current) {
        if (onCreated(organization) === false) return;
        navigate(organizationUrl(organization.slug) + "/connections");
      }
    } catch (failure) { setError(failure.message); }
    finally { setPending(false); }
  }

  async function signOut() {
    try { await onSignOut(); } catch (failure) { setError(failure.message); }
  }

  return (
    <div className="auth-page">
      <Wordmark />
      <main className="auth-card">
        {existing && <Link className="back-link" to={organizationUrl(existing.slug) + "/queries"}><ChevronLeft />Back to workspace</Link>}
        <h1>Create an organization</h1>
        <p className="muted">Your team’s connections and queries live here.</p>
        <form onSubmit={create}>
          <label>Organization name<input value={name} onChange={(event) => { setName(event.target.value); if (!customSlug) setSlug(organizationSlug(event.target.value)); }} maxLength={100} required autoFocus /></label>
          <label>Organization slug<input value={slug} onChange={(event) => { setCustomSlug(true); setSlug(event.target.value); }} pattern="[a-z0-9]+(-[a-z0-9]+)*" minLength={3} maxLength={63} required /><span className="field-help">Your workspace URL: /org/{slug || "your-team"}. Use lowercase letters, numbers and hyphens.</span></label>
          <button disabled={pending || !organizations}>{pending ? "Creating…" : "Create organization"}</button>
        </form>
        {(error || loadError) && <p role="alert">{error || loadError}</p>}
        {!user.emailVerified && <p><Link to="/verify-email">Verify your email</Link></p>}
        <p><Link to="/invitations">View your invitations</Link></p>
        <div className="onboarding-account"><span>{user.email}</span><button className="text-button" onClick={signOut}>Sign out</button></div>
      </main>
    </div>
  );
}
