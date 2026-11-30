import { BookOpen, Check, ChevronsUpDown, Database, FileCode, Inbox, LogOut, MailCheck, Menu, Plus, Settings, X } from "lucide-react";
import { Wordmark } from "./console-controls.jsx";
import React, { lazy, Suspense, useEffect, useRef, useState } from "react";
import { createRoot } from "react-dom/client";
import {
  BrowserRouter, Link, Navigate, Outlet, Route, Routes,
  useLocation, useNavigate, useParams,
} from "react-router-dom";
import { request } from "./request.js";
import { ForgotPassword, ResetPassword } from "./password-recovery.jsx";
import { VerificationPage } from "./email-verification.jsx";
import { canonicalLocalUrl } from "./auth-values.js";
import { AuthPage } from "./auth.jsx";
import { OrganizationSettings } from "./organization-settings.jsx";
import { InvitationPage, InvitationInbox } from "./invitations.jsx";
import { organizationUrl, loadOrganizationList } from "./organization-values.js";
import { NewOrganization } from "./organizations.jsx";
import { Connections, NewConnection, ConnectionDetail } from "./connections.jsx";
import { ConnectionEdit } from "./connection-edit.jsx";
import { QueryEdit } from "./query-edit.jsx";
import { Queries } from "./query-list.jsx";
import { NewQuery, QueryDetail } from "./queries.jsx";
import "@fontsource-variable/geist";
import "@fontsource-variable/geist-mono";
import "./style.css";
import { ThemeSelect } from "./theme.jsx";

const SqlSupport = lazy(() => import("./sql-support.jsx"));

function App() {
  const session = useRef(null);
  const sessionKey = session.current;
  const [user, setUser] = useState(undefined);
  const [organizations, setOrganizations] = useState(null);
  const [error, setError] = useState("");
  function authenticated(value) {
    session.current = value ? Symbol("session") : null;
    setOrganizations(null);
    setUser(value);
  }
  const navigate = useNavigate();
  const location = useLocation();
  useEffect(() => {
    if (location.pathname.startsWith("/org/")) return;
    const title = location.pathname.startsWith("/support/sql") ? "SQL support" : location.pathname.startsWith("/invitations") ? "Invitations" : { "/sign-in": "Sign in", "/sign-up": "Create account", "/forgot-password": "Reset password", "/reset-password": "Choose a new password", "/verify-email": "Verify email", "/organizations/new": "Create organization", "/": "Dashboard" }[location.pathname] || "Page not found";
    document.title = title + " · Pgderive";
  }, [location.pathname]);

  useEffect(() => {
    request("/api/auth/get-session").then((loaded) => authenticated(loaded?.user ?? null))
      .catch(() => { setError("Could not load your session. Refresh to try again."); authenticated(null); });
  }, []);

  useEffect(() => {
    let active = true;
    setOrganizations(null);
    if (user) {
      loadOrganizationList(session, sessionKey, () => request("/api/auth/organization/list"), (items) => {
        if (active) setOrganizations(items);
      }).catch(() => {
        if (active && session.current === sessionKey) setError("Could not load your organizations. Refresh to try again.");
      });
    }
    return () => { active = false; };
  }, [user, sessionKey]);

  async function signOut() {
    await request("/api/auth/sign-out", {});
    authenticated(null);
    navigate("/sign-in");
  }

  async function refreshOrganizations() {
    return loadOrganizationList(session, sessionKey,
      () => request("/api/auth/organization/list"), setOrganizations);
  }
  function updateOrganization(org) {
    if (!sessionKey || session.current !== sessionKey) return false;
    setOrganizations((items) => items?.map((item) => item.id === org.id ? { ...item, ...org } : item) ?? null);
    return true;
  }
  function createdOrganization(org) {
    if (!sessionKey || session.current !== sessionKey) return false;
    setOrganizations((items) => [...(items ?? []), org]);
    return true;
  }

  const home = organizations === null ? null : organizations.length
    ? organizationUrl(organizations[0].slug) + "/queries" : "/organizations/new";

  if (user === undefined && !location.pathname.startsWith("/support/sql")) return <div className="loading" role="status">Loading Pgderive…</div>;

  return (
    <Routes>
      <Route path="/support/sql/:document?" element={<Suspense fallback={<p role="status">Loading SQL support…</p>}><SqlSupport /></Suspense>} />
      <Route path="/forgot-password" element={<ForgotPassword />} />
      <Route path="/reset-password" element={<ResetPassword />} />
      <Route path="/verify-email" element={<VerificationPage user={user} />} />
      <Route path="/sign-in" element={<AuthPage key="signin" onAuthenticated={authenticated} user={user} home={home} loadError={error} signup={false} />} />
      <Route path="/sign-up" element={<AuthPage key="signup" onAuthenticated={authenticated} user={user} home={home} loadError={error} signup />} />
      <Route element={user ? <Outlet /> : <RequireSignIn />}>
        <Route path="/organizations/new" element={
          <NewOrganization user={user} organizations={organizations} loadError={error} onCreated={createdOrganization} onSignOut={signOut} />
        } />
        <Route path="/invitations" element={<InvitationInbox user={user} onSignOut={signOut} />} />
        <Route path="/invitations/:invitationId" element={<InvitationPage user={user} onJoined={refreshOrganizations} onSignOut={signOut} />} />
        <Route path="/org/:organizationSlug" element={
          <Shell user={user} organizations={organizations} onSignOut={signOut} error={error} onUpdated={updateOrganization} onMembershipChanged={refreshOrganizations} />
        }>
          <Route path="settings" element={<OrganizationSettings />} />
          <Route path="settings/:settingsSection" element={<OrganizationSettings />} />
          <Route index element={<Navigate to="queries" replace />} />
          <Route path="connections" element={<Connections />} />
          <Route path="connections/:connectionId/edit" element={<ConnectionEdit />} />
          <Route path="connections/:connectionId/delete" element={<ConnectionEdit deleting />} />
          <Route path="connections/:connectionId" element={<ConnectionDetail />} />
          <Route path="connections/new" element={<NewConnection />} />
          <Route path="queries" element={<Queries />} />
          <Route path="queries/new" element={<NewQuery />} />
          <Route path="queries/:queryId/edit" element={<QueryEdit />} />
          <Route path="queries/:queryId/delete" element={<QueryEdit deleting />} />
          <Route path="queries/:queryId" element={<QueryDetail />} />
        </Route>
        <Route path="/" element={organizations ? <Navigate to={home} replace /> : <Loading error={error} />} />
      </Route>
      <Route path="*" element={<div className="auth-card"><h1>Page not found</h1><Link to="/">Open dashboard</Link></div>} />
    </Routes>
  );
}

function RequireSignIn() {
  const location = useLocation();
  return <Navigate to="/sign-in" replace state={{ from: location.pathname }} />;
}

function Loading({ error }) {
  return <p role={error ? "alert" : "status"}>{error || "Loading organizations…"}</p>;
}

function Shell({ user, organizations, onSignOut, error, onUpdated, onMembershipChanged }) {
  const { organizationSlug } = useParams();
  const location = useLocation();
  const [detail, setDetail] = useState(null);
  const [signOutError, setSignOutError] = useState("");
  const [navigationOpen, setNavigationOpen] = useState(false);
  const navigationToggle = useRef(null);
  const [pending, setPending] = useState(false);
  const organization = organizations?.find(({ slug }) => slug === organizationSlug);
  const organizationId = organization?.id;
  const base = organizationUrl(organizationSlug);
  const section = location.pathname.startsWith(base + "/settings") ? "settings" : location.pathname.startsWith(base + "/connections") ? "connections" : "queries";

  const sectionLabel = { queries: "Queries", connections: "Connections", settings: "Settings" }[section];
  const newPage = location.pathname === base + "/" + section + "/new";
  const detailName = newPage ? (section === "queries" ? "New query" : "Add connection")
    : detail?.pathname === location.pathname ? detail.name : null;
  useEffect(() => {
    document.title = [detailName, sectionLabel, "Pgderive"].filter(Boolean).join(" · ");
  }, [detailName, sectionLabel]);

  useEffect(() => { setNavigationOpen(false); }, [location.pathname]);

  async function leave() {
    if (pending) return;
    setSignOutError("");
    setPending(true);
    try { await onSignOut(); } catch (failure) { setSignOutError(failure.message); }
    finally { setPending(false); }
  }

  if (!organizations) return <div className="auth-card"><Loading error={error} /></div>;
  if (!organization) return <div className="auth-card"><h1>Organization unavailable</h1><Link to="/">Choose an organization</Link></div>;

  return (
    <div className="app-shell" onKeyDown={(event) => {
      if (event.key === "Escape" && navigationOpen && !event.defaultPrevented) {
        setNavigationOpen(false);
        navigationToggle.current?.focus();
      }
    }}>
      <header className="mobile-header">
        <Wordmark to={base + "/queries"} />
        <button type="button" className="secondary" ref={navigationToggle} aria-label="Workspace navigation"
          aria-expanded={navigationOpen} aria-controls="workspace-sidebar" onClick={() => setNavigationOpen((open) => !open)}>
          <span aria-hidden="true">{navigationOpen ? <X /> : <Menu />}</span>
        </button>
      </header>
      <aside id="workspace-sidebar" className="sidebar" data-mobile-open={navigationOpen}>
        <Wordmark to={base + "/queries"} />
        <div className="organization-switcher">
          <details onBlur={(event) => {
            if (!event.currentTarget.contains(event.relatedTarget)) event.currentTarget.open = false;
          }}>
            <summary aria-label="Switch organization"><span className="avatar">{organization.name.slice(0, 1).toUpperCase()}</span><span className="identity">{organization.name}</span><ChevronsUpDown /></summary>
            <div className="disclosure-options organization-options" onClick={(event) => {
              if (event.target.closest("a")) event.currentTarget.closest("details").open = false;
            }}>
              {organizations.map(({ id, name, slug }) => <Link key={id}
                to={organizationUrl(slug) + "/" + section} aria-current={id === organizationId ? "true" : undefined}><span className="avatar" aria-hidden="true">{Array.from(name)[0]?.toLocaleUpperCase()}</span><span className="identity">{name}</span>{id === organizationId && <Check />}</Link>)}
              <hr />
              <Link to="/organizations/new"><Plus /> Create organization</Link>
            </div>
          </details>
        </div>
        <nav aria-label="Workspace" onClick={(event) => {
          const link = event.target.closest("a");
          if (!navigationOpen || !link || link.target === "_blank" || event.metaKey || event.ctrlKey || event.shiftKey || event.altKey) return;
          setNavigationOpen(false);
          navigationToggle.current?.focus();
        }}>
          <Link to={base + "/queries"} aria-current={section === "queries" ? "page" : undefined}><FileCode />Queries</Link>
          <Link to={base + "/connections"} aria-current={section === "connections" ? "page" : undefined}><Database />Connections</Link>
          <Link to={base + "/settings"} aria-current={section === "settings" ? "page" : undefined}><Settings />Settings</Link>
        </nav>
        <details className="account" onBlur={(event) => {
          if (!event.currentTarget.contains(event.relatedTarget)) event.currentTarget.open = false;
        }} onKeyDown={(event) => {
          if (event.key !== "Escape" || !event.currentTarget.open) return;
          event.preventDefault();
          event.currentTarget.open = false;
          event.currentTarget.querySelector("summary")?.focus();
        }}>
          <summary aria-label="Account options"><span className="avatar" aria-hidden="true">{Array.from(user.name?.trim() || user.email)[0]?.toLocaleUpperCase()}</span><span className="identity"><strong>{user.name || user.email}</strong><small>{user.email}</small></span><ChevronsUpDown /></summary>
          <div className="disclosure-options account-options">
            {!user.emailVerified && <Link to="/verify-email"><MailCheck />Verify email</Link>}
            <Link to="/invitations"><Inbox />Your invitations</Link>
            <a href="/support/sql" target="_blank" rel="noopener"><BookOpen />SQL docs<span className="sr-only"> (opens in a new tab)</span></a>
            <hr />
            <button type="button" className="secondary" aria-disabled={pending} onClick={leave}><LogOut />{pending ? "Signing out…" : "Sign out"}</button>
            {signOutError && <p role="alert">{signOutError}</p>}
          </div>
        </details>
      </aside>
      <main className="workspace">
        <div className="workspace-bar"><nav className="breadcrumbs" aria-label="Breadcrumb">
          <Link to={base + "/queries"}>{organization.name}</Link><span aria-hidden="true">/</span>
          {detailName ? <><Link to={base + "/" + section}>{sectionLabel}</Link><span aria-hidden="true">/</span><span aria-current="page">{detailName}</span></> : <span aria-current="page">{sectionLabel}</span>}
        </nav><ThemeSelect /></div>
        <div className="page-content"><Outlet key={organizationId} context={{ organizationId, organization, base, setDetail, user, onUpdated, onMembershipChanged }} /></div>
      </main>
    </div>
  );
}

const canonical = canonicalLocalUrl(window.location.href);
if (canonical) window.location.replace(canonical);
else createRoot(document.getElementById("root")).render(<BrowserRouter><App /></BrowserRouter>);
