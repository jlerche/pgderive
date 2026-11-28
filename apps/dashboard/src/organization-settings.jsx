import React, { useState } from "react";
import { Link, useLocation, useNavigate, useOutletContext, useParams } from "react-router-dom";
import { request } from "./request.js";
import { useMounted, useResource } from "./resources.js";
import { timestamp } from "./operational.jsx";
import { ApiKeys } from "./api-keys.jsx";
import { canManage, organizationUrl } from "./organization-values.js";

export function OrganizationSettings() {
  const context = useOutletContext();
  const { settingsSection = "general" } = useParams();
  const [revision, setRevision] = useState(0);
  const refresh = () => setRevision((value) => value + 1);
  const { items: membership, error } = useResource(`/api/auth/organization/get-active-member-role?organizationId=${encodeURIComponent(context.organizationId)}&refresh=${revision}`);
  const managing = canManage(membership?.role);
  return <>
    <h1>Organization settings</h1>
    <nav className="detail-tabs" aria-label="Organization settings sections">
      {[["general", "General"], ["members", "Members"], ["invitations", "Invitations"], ["api-keys", "API keys"]].map(([key, label]) => <Link key={key} to={context.base + "/settings" + (key === "general" ? "" : "/" + key)} aria-current={settingsSection === key ? "page" : undefined}>{label}</Link>)}
    </nav>
    {error && <p role="alert">{error}</p>}
    {!membership && !error && <p role="status">Loading membership…</p>}
    {membership && (settingsSection === "general" ? <GeneralSettings context={context} managing={managing} />
      : settingsSection === "members" ? <Members context={context} managing={managing} revision={revision} refresh={refresh} />
      : settingsSection === "invitations" ? managing ? <Invitations organizationId={context.organizationId} revision={revision} refresh={refresh} /> : <p>Only organization owners and admins can manage invitations.</p>
      : settingsSection === "api-keys" ? managing ? <ApiKeys organizationId={context.organizationId} /> : <p>Only organization owners and admins can manage API keys.</p>
      : <p>Settings page not found.</p>)}
  </>;
}

function GeneralSettings({ context, managing }) {
  return <GeneralForm key={context.organization.id + context.organization.name + context.organization.slug} context={context} managing={managing} />;
}
function GeneralForm({ context: { organization, onUpdated }, managing }) {
  const [name, setName] = useState(organization.name);
  const [slug, setSlug] = useState(organization.slug);
  const [pending, setPending] = useState(false);
  const [error, setError] = useState("");
  const location = useLocation();
  const [saved, setSaved] = useState(Boolean(location.state?.organizationSaved));
  const mounted = useMounted();
  const navigate = useNavigate();
  const changed = name.trim() !== organization.name || slug !== organization.slug;
  async function save(event) {
    event.preventDefault();
    if (pending || !changed || !managing) return;
    setPending(true); setError(""); setSaved(false);
    try {
      const updated = await request("/api/auth/organization/update", { organizationId: organization.id, data: { name: name.trim(), slug } });
      if (mounted.current) { if (onUpdated(updated) === false) return; navigate(organizationUrl(updated.slug) + "/settings", { replace: true, state: { organizationSaved: true } }); setSaved(true); }
    } catch (failure) { if (mounted.current) setError(failure.message); }
    finally { if (mounted.current) setPending(false); }
  }
  return <section className="form-page"><h2>General</h2>
    {!managing && <p className="field-help">Only organization owners and admins can change these settings.</p>}
    <form onSubmit={save}><fieldset disabled={!managing || pending} className="query-fields">
      <label>Organization name<input value={name} onChange={(event) => setName(event.target.value)} maxLength={100} required /></label>
      <label>Organization slug<input value={slug} onChange={(event) => setSlug(event.target.value)} pattern="[a-z0-9]+(-[a-z0-9]+)*" minLength={3} maxLength={63} required /><span className="field-help">Workspace URL: /org/{slug}</span></label>
      {managing && <button className="fit-button" disabled={pending || !changed}>{pending ? "Saving…" : "Save organization"}</button>}
    </fieldset></form>
    {error && <p role="alert">{error}</p>}{saved && <p role="status">Organization saved.</p>}
  </section>;
}

function Members({ context, managing, revision, refresh }) {
  const [page, setPage] = useState(0);
  const { items: data, error } = useResource(`/api/auth/organization/list-members?organizationId=${encodeURIComponent(context.organizationId)}&limit=25&offset=${page * 25}&sortBy=createdAt&sortDirection=asc&refresh=${revision}`);
  return <section><div className="source-heading"><h2>Members</h2><button className="secondary" onClick={refresh}>Refresh members</button></div>
    <p className="field-help">Owners and admins manage settings, members and invitations. Members can work with connections and queries. The owner is fixed; ownership transfer is not available yet.</p>
    {error && <p role="alert">{error}</p>}{!data && !error && <p role="status">Loading members…</p>}
    {data && <><div className="table-wrap"><table><thead><tr><th>Name / email</th><th>Role</th><th>Joined</th><th>Actions</th></tr></thead><tbody>
      {data.members.map((member) => <Member key={member.id + member.role} member={member} managing={managing} context={context} refresh={refresh} />)}
    </tbody></table></div>
      <div className="member-pagination"><button className="secondary" disabled={page === 0} onClick={() => setPage(page - 1)}>Previous</button><span>{data.total} {data.total === 1 ? "member" : "members"} · page {page + 1}</span><button className="secondary" disabled={(page + 1) * 25 >= data.total} onClick={() => setPage(page + 1)}>Next</button></div>
    </>}
  </section>;
}
function Member({ member, managing, context: { organizationId, user, onMembershipChanged }, refresh }) {
  const [role, setRole] = useState(member.role);
  const [confirm, setConfirm] = useState(false);
  const [pending, setPending] = useState(false);
  const [error, setError] = useState("");
  const navigate = useNavigate();
  const mounted = useMounted();
  const self = member.userId === user.id;
  const owner = member.role === "owner";
  async function act(removing) {
    if (pending) return;
    setPending(true); setError("");
    try {
      await request("/api/auth/organization/" + (removing ? self ? "leave" : "remove-member" : "update-member-role"), { organizationId, ...(removing ? self ? {} : { memberIdOrEmail: member.id } : { memberId: member.id, role }) });
      if (removing && self) { const items = await onMembershipChanged(); if (items) navigate("/", { replace: true }); }
      else if (mounted.current) { setConfirm(false); refresh(); }
    } catch (failure) { if (mounted.current) setError(failure.message); }
    finally { if (mounted.current) setPending(false); }
  }
  return <tr><td>{member.user.name}{self && <span className="muted"> (you)</span>}<div className="field-help">{member.user.email}</div></td>
    <td>{managing && !owner ? <select aria-label={`Role for ${member.user.email}`} value={role} onChange={(event) => setRole(event.target.value)} disabled={pending}><option value="member">Member</option><option value="admin">Admin</option></select> : <span className="role-label">{member.role}</span>}</td>
    <td>{timestamp(member.createdAt)}</td><td><div className="member-actions">
      {managing && !owner && role !== member.role && <button className="secondary" disabled={pending} onClick={() => act(false)}>Save role</button>}
      {!owner && (managing || self) && (!confirm ? <button className="text-button" disabled={pending} onClick={() => setConfirm(true)}>{self ? "Leave organization" : "Remove member"}</button> : <div><p>{self ? "Leave this organization?" : `Remove ${member.user.email}?`} Access ends immediately; an invitation is required to rejoin.</p><button className="danger-button" disabled={pending} onClick={() => act(true)}>{pending ? "Removing…" : "Confirm removal"}</button> <button className="secondary" disabled={pending} onClick={() => setConfirm(false)}>Cancel</button></div>)}
      {owner && <span className="field-help">Owner</span>}{error && <p role="alert">{error}</p>}
    </div></td></tr>;
}

function Invitations({ organizationId, revision, refresh }) {
  const [email, setEmail] = useState("");
  const [role, setRole] = useState("member");
  const [pending, setPending] = useState(false);
  const [error, setError] = useState("");
  const [message, setMessage] = useState("");
  const mounted = useMounted();
  const { items: invitations, error: loadError } = useResource(`/api/auth/organization/list-invitations?organizationId=${encodeURIComponent(organizationId)}&refresh=${revision}`);
  async function send(event) {
    event.preventDefault();
    if (pending) return;
    setPending(true); setError(""); setMessage("");
    try {
      await request("/api/auth/organization/invite-member", { organizationId, email: email.trim(), role });
      if (mounted.current) { setEmail(""); setMessage("Invitation sent. The recipient must verify their email before joining."); }
    } catch (failure) { if (mounted.current) setError(failure.message); }
    finally { if (mounted.current) { setPending(false); refresh(); } }
  }
  return <section><div className="source-heading"><h2>Invitations</h2><button className="secondary" onClick={refresh}>Refresh invitations</button></div><form onSubmit={send} className="invite-form"><fieldset disabled={pending} className="query-fields"><label>Email<input type="email" value={email} onChange={(event) => setEmail(event.target.value)} maxLength={254} required /></label><label>Role<select value={role} onChange={(event) => setRole(event.target.value)}><option value="member">Member</option><option value="admin">Admin</option></select><span className="field-help">Admins manage settings and members. Members can work with connections and queries. Invitations expire in 48 hours.</span></label><button disabled={pending}>{pending ? "Sending…" : "Send invitation"}</button></fieldset></form>
    {error && <p role="alert">{error}</p>}{message && <p role="status">{message}</p>}{loadError && <p role="alert">{loadError}</p>}
    {!invitations && !loadError && <p role="status">Loading invitations…</p>}
    {invitations && (invitations.length ? <div className="table-wrap"><table><thead><tr><th>Email</th><th>Role</th><th>Status</th><th>Expires</th><th>Actions</th></tr></thead><tbody>{invitations.map((invitation) => <Invitation key={invitation.id + invitation.status} invitation={invitation} organizationId={organizationId} refresh={refresh} />)}</tbody></table></div> : <p>No invitations yet.</p>)}
  </section>;
}
function Invitation({ invitation, organizationId, refresh }) {
  const [pending, setPending] = useState(false);
  const [error, setError] = useState("");
  const [message, setMessage] = useState("");
  const mounted = useMounted();
  async function act(cancel) {
    if (pending) return;
    setPending(true); setError(""); setMessage("");
    try {
      await request("/api/auth/organization/" + (cancel ? "cancel-invitation" : "invite-member"), cancel ? { invitationId: invitation.id } : { organizationId, email: invitation.email, role: invitation.role, resend: true });
      if (mounted.current) { setMessage(cancel ? "Invitation canceled." : "Invitation sent."); refresh(); }
    } catch (failure) { if (mounted.current) setError(failure.message); }
    finally { if (mounted.current) setPending(false); }
  }
  const expired = invitation.status === "pending" && new Date(invitation.expiresAt).getTime() <= Date.now();
  return <tr><td>{invitation.email}</td><td className="role-label">{invitation.role}</td><td>{expired ? "Expired" : invitation.status}</td><td>{timestamp(invitation.expiresAt)}</td><td>{invitation.status === "pending" && <div className="member-actions"><button className="secondary" disabled={pending} onClick={() => act(false)}>Resend</button><button className="text-button" disabled={pending} onClick={() => act(true)}>Cancel invitation</button></div>}{error && <p role="alert">{error}</p>}{message && <p role="status">{message}</p>}</td></tr>;
}
