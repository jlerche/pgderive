import React, { useEffect, useState } from "react";
import { request } from "./request.js";

export function Organizations() {
  const [organizations, setOrganizations] = useState([]);
  const [selected, setSelected] = useState("");
  const [error, setError] = useState("");
  const [creating, setCreating] = useState(true);

  useEffect(() => {
    let active = true;
    request("/api/auth/organization/list").then((items) => {
      if (active) {
        setOrganizations(items);
        setSelected(items[0]?.id ?? "");
      }
    }).catch((failure) => {
      if (active) setError(failure.message);
    }).finally(() => {
      if (active) setCreating(false);
    });
    return () => { active = false; };
  }, []);

  async function create(event) {
    event.preventDefault();
    const form = event.currentTarget;
    const name = new FormData(form).get("name").trim();
    if (!name) return;
    setCreating(true);
    setError("");
    try {
      const organization = await request("/api/auth/organization/create", {
        name, slug: crypto.randomUUID(),
      });
      setOrganizations((items) => [...items, organization]);
      setSelected(organization.id);
      form.reset();
    } catch (failure) {
      setError(failure.message);
    } finally {
      setCreating(false);
    }
  }

  return (
    <section>
      <h2>Organization</h2>
      {organizations.length > 0 && (
        <label>Current organization
          <select value={selected} onChange={(event) => setSelected(event.target.value)}>
            {organizations.map(({ id, name }) => <option key={id} value={id}>{name}</option>)}
          </select>
        </label>
      )}
      <form onSubmit={create}>
        <label>Organization name<input name="name" maxLength={100} required /></label>
        <button disabled={creating}>Create organization</button>
      </form>
      {error && <p role="alert">{error}</p>}
      {selected && <Connections key={selected} organizationId={selected} />}
    </section>
  );
}

function Connections({ organizationId }) {
  const path = `/api/v1/organizations/${encodeURIComponent(organizationId)}/connections`;
  const [connections, setConnections] = useState([]);
  const [status, setStatus] = useState(null);
  const [pending, setPending] = useState(true);

  useEffect(() => {
    let active = true;
    request(path).then((items) => {
      if (active) setConnections(items);
    }).catch((failure) => {
      if (active) setStatus(failure.message);
    }).finally(() => {
      if (active) setPending(false);
    });
    return () => { active = false; };
  }, [path]);

  async function register(event) {
    event.preventDefault();
    const form = event.currentTarget;
    const fields = Object.fromEntries(new FormData(form));
    setPending(true);
    setStatus(null);
    try {
      const connection = await request(path, fields);
      setConnections((items) => [...items, connection]);
      form.reset();
      setStatus(`${connection.name} registered.`);
    } catch (failure) {
      setStatus(failure.message);
    } finally {
      setPending(false);
    }
  }

  async function test({ id, name }) {
    setPending(true);
    setStatus(`Testing ${name}…`);
    try {
      const result = await request(`${path}/${id}/test`, {});
      setStatus(result.reachable ? `${name} is reachable.` : `Could not connect to ${name}.`);
    } catch (failure) {
      setStatus(failure.message);
    } finally {
      setPending(false);
    }
  }

  return (
    <section>
      <h2>PostgreSQL connections</h2>
      <ul className="connections">
        {connections.map((item) => (
          <li key={item.id}>
            <span>{item.name}</span>
            <button type="button" disabled={pending} onClick={() => test(item)}>Test</button>
          </li>
        ))}
      </ul>
      <form onSubmit={register}>
        <label>Connection name<input name="name" maxLength={100} required /></label>
        <label>PostgreSQL URL
          <input name="dsn" type="password" autoComplete="off" maxLength={2048} required />
        </label>
        <button disabled={pending}>Register connection</button>
      </form>
      {status && <p role="status">{status}</p>}
    </section>
  );
}
