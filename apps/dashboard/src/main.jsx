import React, { useEffect, useState } from "react";
import { createRoot } from "react-dom/client";
import "./style.css";

async function auth(path, body) {
  const response = await fetch(`/api/auth/${path}`, {
    cache: "no-store",
    ...(body && {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),
  });
  if (!response.ok) {
    const result = await response.json().catch(() => null);
    throw new Error(result?.message || "Could not complete the request. Try again.");
  }
  return response.json();
}

function App() {
  const [user, setUser] = useState(undefined);
  const [signup, setSignup] = useState(true);
  const [pending, setPending] = useState(false);
  const [error, setError] = useState("");

  useEffect(() => {
    auth("get-session")
      .then((session) => setUser(session?.user ?? null))
      .catch(() => {
        setError("Could not load your session.");
        setUser(null);
      });
  }, []);

  async function submit(event) {
    event.preventDefault();
    const fields = Object.fromEntries(new FormData(event.currentTarget));
    setPending(true);
    setError("");
    try {
      const result = await auth(signup ? "sign-up/email" : "sign-in/email", fields);
      setUser(result.user);
    } catch (failure) {
      setError(failure.message);
    } finally {
      setPending(false);
    }
  }

  async function signOut() {
    setPending(true);
    setError("");
    try {
      await auth("sign-out", {});
      setSignup(false);
      setUser(null);
    } catch (failure) {
      setError(failure.message);
    } finally {
      setPending(false);
    }
  }

  return (
    <>
      <header>pgderive<span>.</span></header>
      <main>
        {user === undefined ? (
          <p role="status">Loading your session…</p>
        ) : user ? (
          <>
            <h1>Welcome, {user.name}</h1>
            <p>Signed in as {user.email}</p>
            <button type="button" disabled={pending} onClick={signOut}>Sign out</button>
          </>
        ) : (
          <>
            <h1>{signup ? "Create your account" : "Sign in to Pgderive"}</h1>
            <form key={signup} onSubmit={submit}>
              {signup && <label>Name<input name="name" autoComplete="name" required /></label>}
              <label>Email<input name="email" type="email" autoComplete="email" required /></label>
              <label>
                Password
                <input name="password" type="password" minLength={signup ? 8 : undefined}
                  autoComplete={signup ? "new-password" : "current-password"} required />
              </label>
              <button type="submit" disabled={pending}>
                {pending ? "Working…" : signup ? "Create account" : "Sign in"}
              </button>
            </form>
            <button className="switch" type="button" disabled={pending}
              onClick={() => { setError(""); setSignup(!signup); }}>
              {signup ? "Already have an account? Sign in" : "New to Pgderive? Create an account"}
            </button>
          </>
        )}
        {error && <p role="alert">{error}</p>}
      </main>
    </>
  );
}

createRoot(document.getElementById("root")).render(<App />);
