#!/usr/bin/env python3
"""Exercise the real Better Auth, Envoy and Axum stack over HTTP."""

import http.cookiejar
import json
import os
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
        result = client.open(query, timeout=10)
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
    assert saved == {"id": saved["id"], "name": item["name"]}
    assert request(owner, own) == [saved]
    assert request(owner, f"{own}/{saved['id']}/test", body={}) == {"reachable": True}
    bad = request(
        owner, own, status=201, body={**item, "dsn": fixture.replace("local_fixture", "wrong")}
    )
    assert request(owner, f"{own}/{bad['id']}/test", body={}) == {"reachable": False}

    check_queries(owner, outsider, path, other, saved["id"], owner_headers)
    request(outsider, own, status=403, headers=owner_headers)
    request(outsider, f"{own}/{saved['id']}/test", status=403, body={}, headers=owner_headers)
    assert request(outsider, other) == []
    request(outsider, f"{other}/{saved['id']}/test", status=404, body={})


def check_queries(owner, outsider, path, other, connection_id, owner_headers):
    own = path + "/queries"
    foreign = other.removesuffix("/connections") + "/queries"
    query = {"connection_id": connection_id, "name": "Product totals",
             "sql": "SELECT product_id, sum(amount) FROM orders GROUP BY product_id"}
    assert request(owner, own) == []
    request(owner, own, status=400, body={**query, "sql": " "})
    request(owner, own, status=403, body=query, headers={"Origin": "https://example.com"})
    saved = request(owner, own, status=201, body=query)
    assert saved == {**query, "id": saved["id"], "state": "draft"}
    assert request(owner, own) == [saved]
    request(outsider, own, status=403, headers=owner_headers)
    request(outsider, own, status=403, body=query, headers=owner_headers)
    assert request(outsider, foreign) == []
    request(outsider, foreign, status=404, body=query)
    assert request(outsider, foreign) == []
    check_validation(owner, outsider, path, foreign, owner_headers)


def check_validation(owner, outsider, path, foreign, owner_headers):
    fixture = "postgresql://pgderive_fixture:local_fixture@source-db:5432/pgderive_fixture"
    connection = request(owner, path + "/connections", status=201,
                         body={"name": "Validation source", "dsn": fixture})
    query = {"connection_id": connection["id"], "name": "Valid totals",
             "sql": "SELECT product_id, sum(amount) AS total FROM public.orders GROUP BY product_id"}
    draft = request(owner, path + "/queries", status=201, body=query)
    endpoint = f"{path}/queries/{draft['id']}/validate"
    body = {"publication": "pgderive_demo"}
    request(owner, endpoint, status=400, body={"publication": ""})
    request(owner, endpoint, status=403, body=body, headers={"Origin": "https://example.com"})
    request(outsider, endpoint, status=403, body=body, headers=owner_headers)
    request(outsider, f"{foreign}/{draft['id']}/validate", status=404, body=body)
    report = request(owner, endpoint, body=body)
    assert report["valid"], report
    assert [column["name"] for column in report["columns"]] == ["product_id", "total"]
    report = request(owner, endpoint, body={"publication": "missing_publication"})
    assert not report["valid"], report
    for sql in ("SELECT missing FROM public.orders", "DELETE FROM public.orders",
                "SELECT id AS x, product_id AS x FROM public.orders",
                "SELECT * FROM public.orders FOR UPDATE"):
        invalid = request(owner, path + "/queries", status=201, body={**query, "sql": sql})
        report = request(owner, f"{path}/queries/{invalid['id']}/validate", body=body)
        assert not report["valid"], report
    restricted = request(owner, path + "/connections", status=201, body={
        "name": "Restricted source",
        "dsn": fixture.replace("pgderive_fixture:local_fixture@", "pgderive_restricted:local_restricted@"),
    })
    invalid = request(owner, path + "/queries", status=201,
                      body={**query, "connection_id": restricted["id"]})
    report = request(owner, f"{path}/queries/{invalid['id']}/validate", body=body)
    assert not report["valid"] and "SELECT" in report["message"], report


def main():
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
