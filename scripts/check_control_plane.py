#!/usr/bin/env python3
"""Exercise the real Better Auth, Envoy and Axum stack over HTTP."""

import http.cookiejar
import json
import os
import subprocess
import time
import urllib.error
import urllib.request
import uuid


def browser():
    return urllib.request.build_opener(
        urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar())
    )


def request(client, path, status=200, body=None, headers=None):
    base = f"http://localhost:{os.environ.get('PGDERIVE_HTTP_PORT', '8080')}"
    data = json.dumps(body).encode() if body is not None else None
    headers = {"Origin": base, "Content-Type": "application/json", **(headers or {})}
    query = urllib.request.Request(base + path, data=data, headers=headers)
    try:
        result = client.open(query, timeout=25)
    except urllib.error.HTTPError as error:
        result = error

    with result:
        payload = result.read()
        if result.code != status:
            raise RuntimeError(f"{path}: expected HTTP {status}, got {result.code}: {payload!r}")
        return json.loads(payload) if 200 <= status < 300 else None


def register(client, suffix):
    credentials = {
        "email": f"{suffix}@example.com",
        "password": f"local-smoke-{suffix}",
    }
    request(client, "/api/auth/sign-up/email", body={"name": suffix, **credentials})
    request(client, "/api/auth/sign-out", body={})
    return request(client, "/api/auth/sign-in/email", body=credentials)["user"]["id"]


def check_connections(owner, outsider, path, suffix, owner_headers):
    own = path + "/connections"
    other_org = request(
        outsider, "/api/auth/organization/create",
        body={"name": "Other organization", "slug": f"other-{suffix}"},
    )
    other = f"/api/v1/organizations/{other_org['id']}/connections"
    fixture = "postgresql://pgderive_fixture:local_fixture@control-db:5432/pgderive_fixture"
    item = {"name": "Local fixture", "dsn": fixture}
    request(owner, own, status=400, body={**item, "dsn": "file:///invalid"})
    request(owner, own, status=403, body=item, headers={"Origin": "https://example.com"})
    saved = request(owner, own, status=201, body=item)
    assert saved == {"id": saved["id"], "name": item["name"], "status": "ready"}
    assert request(owner, own) == [saved]
    assert request(owner, f"{own}/{saved['id']}") == saved
    request(outsider, f"{own}/{saved['id']}", status=403, headers=owner_headers)
    request(outsider, f"{other}/{saved['id']}", status=404)
    request(owner, own, status=422, body={**item, "dsn": fixture.replace("local_fixture", "wrong")})
    assert request(owner, own) == [saved], "Failed onboarding must not save a connection"

    check_queries(owner, outsider, path, other, owner_headers)
    request(outsider, own, status=403, headers=owner_headers)
    assert request(outsider, other) == []


def eventually(check, label):
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        value = check()
        if value:
            return value
        time.sleep(1)
    raise AssertionError(f"Timed out waiting for {label}")


def source_sql(sql):
    container = os.environ["PGDERIVE_TEST_SOURCE_CONTAINER"]
    return subprocess.check_output(["docker", "exec", container, "psql", "-U", "postgres",
                                   "-d", "pgderive_fixture", "-v", "ON_ERROR_STOP=1", "-Atc", sql], text=True)


def check_queries(owner, outsider, path, other, owner_headers):
    own = path + "/queries"
    foreign = other.removesuffix("/connections") + "/queries"
    fixture = "postgresql://pgderive_fixture:local_fixture@source-db:5432/pgderive_fixture"
    connection = request(owner, path + "/connections", status=201,
                         body={"name": "Maintained source", "dsn": fixture})
    publications = f"{path}/connections/{connection['id']}/publications"
    assert request(owner, publications) == ["pgderive_demo"]
    request(outsider, publications, status=403, headers=owner_headers)
    other_publications = f"{other}/{connection['id']}/publications"
    request(outsider, other_publications, status=404)
    query = {"connection_id": connection["id"], "name": "Product totals",
             "publication": "pgderive_demo",
             "sql": "SELECT product_id, sum(amount) AS total FROM public.orders GROUP BY product_id"}
    assert request(owner, own) == []
    request(owner, own, status=400, body={**query, "sql": " "})
    request(owner, own, status=400, body={**query, "publication": ""})
    request(owner, own, status=403, body=query, headers={"Origin": "https://example.com"})
    request(outsider, own, status=403, body=query, headers=owner_headers)
    request(outsider, foreign, status=404, body=query)
    for sql in ("SELECT missing FROM public.orders", "DELETE FROM public.orders",
                "SELECT id AS x, product_id AS x FROM public.orders",
                "SELECT * FROM public.orders FOR UPDATE"):
        request(owner, own, status=422, body={**query, "sql": sql})
    request(owner, own, status=422, body={**query, "publication": "missing_publication"})
    restricted = request(owner, path + "/connections", status=201, body={
        "name": "Restricted source", "dsn": fixture.replace("pgderive_fixture:local_fixture@", "pgderive_restricted:local_restricted@"),
    })
    request(owner, own, status=422, body={**query, "connection_id": restricted["id"]})
    assert request(owner, own) == [], "Invalid requests must not create queries"
    saved = request(owner, own, status=202, body=query)
    assert all(saved[key] == value for key, value in query.items()), saved
    assert saved["state"] == "provisioning" and saved["operational"] is None, saved
    assert saved["created_at"] and saved["created_by"] == owner_headers["x-pgderive-user-id"], saved
    assert saved["destination_table"] == f"pgderive_query_{saved['id']}.results", saved
    detail = f"{own}/{saved['id']}"
    results = detail + "/results"
    output = detail + "/output"
    assert request(owner, detail)["id"] == saved["id"]
    request(outsider, detail, status=403, headers=owner_headers)
    request(outsider, results, status=403, headers=owner_headers)
    request(outsider, output, status=403, headers=owner_headers)
    request(outsider, f"{foreign}/{saved['id']}", status=404)
    request(outsider, f"{foreign}/{saved['id']}/results", status=404)
    request(outsider, f"{foreign}/{saved['id']}/output", status=404)
    assert request(outsider, foreign) == []

    def running():
        state = request(owner, detail)
        assert state["state"] != "failed", state
        return state["state"] == "running"
    eventually(running, "worker bootstrap")
    def observation():
        state = request(owner, detail)
        return state["operational"] if state["operational"] and state["operational"]["ready_at_observation"] else None
    observed = eventually(observation, "engine readiness observation")
    assert observed["heartbeat_recent"] and observed["owner_live"] and observed["fence_current"], observed
    assert observed["slot_active"] and observed["retained_wal_bytes"] is not None, observed
    assert observed["wal_distance_bytes"] is not None and observed["source_observed_at"], observed
    assert "registration" not in observed and "diagnostics" not in observed, observed
    exact = request(owner, output)
    assert exact["ready"] and exact["row_count"] == "1" and exact["measured_at"], exact
    assert exact["end_lsn"] == source_sql(f"SELECT end_lsn::text FROM pgderive_query_{saved['id']}.pgderive_progress").strip(), exact
    initial_lsn = observed["end_lsn"]
    assert observed["commit_lsn"] is None, "Bootstrap boundary must not be labeled a source commit"
    sample = request(owner, results)
    assert sample["ready"] and not sample["has_more"], sample
    assert {"product_id": "1", "total": "100"} in sample["rows"], sample
    assert [c["name"] for c in sample["columns"]] == ["product_id", "total"]
    # Mutate only newly allocated fixture rows, preserving any preview data.
    product = int(uuid.uuid4().hex[:10], 16)
    source_sql(f"INSERT INTO public.orders VALUES ({product},{product},9007199254740993)")
    def total(expected):
        return {"product_id": str(product), "total": str(expected)} in request(owner, results)["rows"]
    eventually(lambda: total(9007199254740993), "incremental insert and exact bigint display")
    eventually(lambda: (request(owner, detail)["operational"] or {}).get("end_lsn") != initial_lsn, "durable LSN advancement")
    assert request(owner, output)["row_count"] == "2"
    eventually(lambda: (request(owner, detail)["operational"] or {}).get("commit_lsn"), "published source commit LSN")
    assert request(owner, results)["measured_at"]
    source_sql(f"UPDATE public.orders SET amount=220 WHERE id={product}")
    eventually(lambda: total(220), "incremental update")
    # Persisted desired state resumes through a real worker-container restart.
    worker = os.environ["PGDERIVE_TEST_WORKER_CONTAINER"]
    subprocess.check_call(["docker", "stop", worker], stdout=subprocess.DEVNULL)
    eventually(lambda: request(owner, detail)["state"] == "recovering", "lost worker heartbeat")
    stale = request(owner, detail)
    assert stale["observation_age_seconds"] >= 10, stale
    assert stale["operational"]["end_lsn"], "Last durable progress must remain available when observations are stale"
    subprocess.check_call(["docker", "start", worker], stdout=subprocess.DEVNULL)
    eventually(running, "worker restart")
    source_sql(f"UPDATE public.orders SET amount=250 WHERE id={product}")
    eventually(lambda: total(250), "CDC after worker restart")
    source_sql(f"DELETE FROM public.orders WHERE id={product}")
    eventually(lambda: all(r["product_id"] != str(product) for r in request(owner, results)["rows"]), "incremental delete")
    # Source access can pass compilation but lack destination-schema privileges.
    readonly = request(owner, path + "/connections", status=201, body={
        "name": "Read-only source", "dsn": fixture.replace("pgderive_fixture:local_fixture@", "pgderive_readonly:local_readonly@"),
    })
    failed = request(owner, own, status=202, body={**query, "connection_id": readonly["id"], "name": "Cannot provision"})
    eventually(lambda: request(owner, f"{own}/{failed['id']}")["state"] == "failed", "provisioning failure")
    unavailable = request(owner, f"{own}/{failed['id']}/results")
    assert not unavailable["ready"], unavailable
    assert not request(owner, f"{own}/{failed['id']}/output")["ready"]
    health = request(owner, path + "/connections", status=201, body={
        "name": "Health monitor", "dsn": fixture.replace("pgderive_fixture:local_fixture@", "pgderive_health:local_health@"),
    })
    source_sql("ALTER ROLE pgderive_health NOLOGIN")
    eventually(lambda: request(owner, f"{path}/connections/{health['id']}")["status"] == "unreachable", "connection health failure")
    source_sql("ALTER ROLE pgderive_health LOGIN")
    eventually(lambda: request(owner, f"{path}/connections/{health['id']}")["status"] == "ready", "connection health recovery")
    print("Verified automatic connection onboarding/status, query provisioning, live results, source changes, restart, failures, and org isolation.")


def main():
    base = f"http://localhost:{os.environ.get('PGDERIVE_HTTP_PORT', '8080')}"
    with urllib.request.urlopen(base + "/nope") as response:
        assert response.status == 200 and b'<div id="root"' in response.read(), "Unknown UI routes must reach the SPA"
    request(browser(), "/api/unknown", status=404)
    request(browser(), "/assets/missing.js", status=404)
    owner = browser()
    outsider = browser()
    suffix = uuid.uuid4().hex
    owner_id = register(owner, f"owner-{suffix}")
    outsider_id = register(outsider, f"outsider-{suffix}")
    org = request(
        owner, "/api/auth/organization/create", body={"name": "Smoke test", "slug": suffix}
    )
    path = f"/api/v1/organizations/{org['id']}"
    owner_headers = {"x-pgderive-user-id": owner_id, "x-pgderive-organization-id": org["id"]}

    request(browser(), path, status=401, headers=owner_headers)
    request(outsider, path, status=403, headers=owner_headers)
    request(browser(), "/internal/check" + path, status=404)
    result = request(owner, path, headers={"x-pgderive-user-id": outsider_id})
    expected = {"organization_id": org["id"], "user_id": owner_id}
    if result != expected:
        raise RuntimeError(f"Envoy returned unexpected identity: {result!r}")

    check_connections(owner, outsider, path, suffix, owner_headers)
    request(owner, "/api/auth/sign-out", body={})
    request(owner, path, status=401)
    print("Verified authentication, PostgreSQL connection testing, and organization isolation.")


if __name__ == "__main__":
    main()
