import { Wordmark } from "./console-controls.jsx";
import React, { useEffect, useState } from "react";
import { Link, useLocation } from "react-router-dom";
import { request } from "./request.js";
import { useMounted } from "./resources.js";

export function VerifyEmail({ user }) {
  const [pending, setPending] = useState(false);
  const [message, setMessage] = useState("");
  const [error, setError] = useState("");
  const [remaining, setRemaining] = useState(0);
  const mounted = useMounted();
  useEffect(() => {
    if (!remaining) return;
    const timer = setTimeout(() => setRemaining(remaining - 1), 1000);
    return () => clearTimeout(timer);
  }, [remaining]);
  async function send() {
    if (pending || remaining) return;
    setPending(true); setMessage(""); setError("");
    try {
      await request("/api/auth/send-verification-email", { email: user.email, callbackURL: window.location.origin + window.location.pathname });
      if (mounted.current) { setMessage("Verification email sent. Open its link to continue here. Check spam if it does not arrive."); setRemaining(60); }
    } catch (failure) { if (mounted.current) setError(failure.message); }
    finally { if (mounted.current) setPending(false); }
  }
  return <><p>Verify <strong>{user.email}</strong>. Invitations require a verified, matching email address; you can continue using your workspace while you verify.</p><button disabled={pending || remaining > 0} onClick={send}>{pending ? "Sending…" : remaining ? `Resend in ${remaining}s` : "Send verification email"}</button>{message && <p role="status">{message}</p>}{error && <p role="alert">{error} <a href={window.location.pathname}>Refresh status</a></p>}</>;
}
export function VerificationPage({ user }) {
  const location = useLocation();
  const failure = new URLSearchParams(location.search).get("error");
  return <div className="auth-page"><Wordmark /><main className="auth-card"><h1>{user?.emailVerified ? "Email verified" : "Verify your email"}</h1>
    {failure && !user?.emailVerified && <p role="alert">This verification link is invalid or expired. Sign in to request a new link, or use the button below if you are already signed in.</p>}
    {user?.emailVerified ? <><p>Your email address is verified.</p><Link to="/">Open dashboard</Link></> : user ? <><VerifyEmail user={user} /><p><Link to="/">Continue to dashboard</Link></p></> : <><p>Sign in to check your email verification status or request a new link.</p><Link to="/sign-in" state={{ from: "/verify-email" }}>Sign in</Link></>}
  </main></div>;
}
