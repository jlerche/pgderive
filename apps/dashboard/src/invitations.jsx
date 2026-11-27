import React, { useState } from "react";
import { Link, useLocation, useNavigate, useParams } from "react-router-dom";
import { useMounted, useResource } from "./resources.js";
import { request } from "./request.js";
import { organizationUrl } from "./organization-values.js";
import { timestamp } from "./operational.jsx";

function InvitationLayout({ user, onSignOut, children }) {
  const [error, setError] = useState("");
  const location = useLocation();
  const navigate = useNavigate();
  async function switchAccount() {
    try { await onSignOut(); navigate("/sign-in", { state: { from: location.pathname } }); }
    catch (failure) { setError(failure.message); }
  }
  return <div className="auth-page"><Link className="wordmark" to="/">pgderive<span>.</span></Link><main className="auth-card invitation-card">{children}
    <div className="onboarding-account"><span>Signed in as {user.email}</span><button className="text-button" onClick={switchAccount}>Switch account</button></div>{error && <p role="alert">{error}</p>}
    <Link to="/">Open dashboard</Link>
  </main></div>;
}
function VerifyEmail({ user }) {
  const [pending, setPending] = useState(false);
  const [message, setMessage] = useState("");
  const [error, setError] = useState("");
  const mounted = useMounted();
  async function send() {
    if (pending) return;
    setPending(true); setMessage(""); setError("");
    try {
      await request("/api/auth/send-verification-email", { email: user.email, callbackURL: window.location.origin + window.location.pathname });
      if (mounted.current) setMessage("Verification email sent. Open its link to continue here.");
    } catch (failure) { if (mounted.current) setError(failure.message); }
    finally { if (mounted.current) setPending(false); }
  }
  return <><p>Verify {user.email} before viewing or accepting invitations. Use the email address that received the invitation.</p><button disabled={pending} onClick={send}>{pending ? "Sending…" : "Send verification email"}</button>{message && <p role="status">{message}</p>}{error && <p role="alert">{error}</p>}</>;
}
export function InvitationInbox({ user, onSignOut }) {
  return <InvitationLayout user={user} onSignOut={onSignOut}><h1>Your invitations</h1>{!user.emailVerified ? <VerifyEmail user={user} /> : <Inbox />}</InvitationLayout>;
}
function Inbox() {
  const { items, error } = useResource("/api/auth/organization/list-user-invitations");
  const pending = items?.filter((item) => item.status === "pending" && new Date(item.expiresAt).getTime() > Date.now());
  return <>{error && <p role="alert">{error}</p>}{!items && !error && <p role="status">Loading invitations…</p>}{items && (pending.length ? <ul className="invitation-list">{pending.map((item) => <li key={item.id}><Link to={"/invitations/" + encodeURIComponent(item.id)}>{item.organizationName}</Link><span className="field-help">{item.role} · expires {timestamp(item.expiresAt)}</span></li>)}</ul> : <p>No pending invitations.</p>)}</>;
}
export function InvitationPage({ user, onJoined, onSignOut }) {
  const { invitationId } = useParams();
  return <InvitationLayout user={user} onSignOut={onSignOut}><h1>Organization invitation</h1>{!user.emailVerified ? <VerifyEmail user={user} /> : <InvitationDetail key={invitationId} id={invitationId} onJoined={onJoined} />}</InvitationLayout>;
}
function InvitationDetail({ id, onJoined }) {
  const { items: invitation, error: loadError } = useResource("/api/auth/organization/get-invitation?id=" + encodeURIComponent(id));
  const [pending, setPending] = useState(false);
  const [error, setError] = useState("");
  const [declined, setDeclined] = useState(false);
  const mounted = useMounted();
  const navigate = useNavigate();
  async function act(rejecting) {
    if (pending) return;
    setPending(true); setError("");
    try {
      await request("/api/auth/organization/" + (rejecting ? "reject-invitation" : "accept-invitation"), { invitationId: id });
      if (rejecting) { if (mounted.current) setDeclined(true); }
      else {
        const items = await onJoined();
        if (!items) return;
        const joined = items.find((item) => item.id === invitation.organizationId);
        if (mounted.current) navigate(joined ? organizationUrl(joined.slug) + "/queries" : "/", { replace: true });
      }
    } catch (failure) { if (mounted.current) setError(failure.message); }
    finally { if (mounted.current) setPending(false); }
  }
  if (declined) return <p role="status">Invitation declined.</p>;
  return <>{loadError && <p role="alert">This invitation is unavailable, expired, canceled, or belongs to a different email address. {loadError}</p>}{!invitation && !loadError && <p role="status">Loading invitation…</p>}
    {invitation && <><h2>Join {invitation.organizationName}</h2><p>{invitation.inviterEmail} invited you as a <strong>{invitation.role}</strong>.</p><p className="field-help">Expires {timestamp(invitation.expiresAt)}.</p><div className="form-actions"><button disabled={pending} onClick={() => act(false)}>{pending ? "Working…" : "Accept invitation"}</button><button className="secondary" disabled={pending} onClick={() => act(true)}>Decline</button></div></>}{error && <p role="alert">{error}</p>}
  </>;
}
