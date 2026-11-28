"""Shared HTTP/session client for the local-stack integration harness."""
import http.cookiejar
import json
import os
import time
import urllib.error
import urllib.request

def browser():
    return urllib.request.build_opener(
        urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar())
    )


def request(client, path, status=200, body=None, headers=None, origin=True):
    base = f"http://localhost:{os.environ.get('PGDERIVE_HTTP_PORT', '8080')}"
    data = json.dumps(body).encode() if body is not None else None
    headers = {**({"Origin": base} if origin else {}), "Content-Type": "application/json", **(headers or {})}
    query = urllib.request.Request(base + path, data=data, headers=headers)
    try:
        result = client.open(query, timeout=25)
    except urllib.error.HTTPError as error:
        result = error

    with result:
        payload = result.read()
        if result.code != status:
            raise RuntimeError(f"{path}: expected HTTP {status}, got {result.code}: {payload!r}")
        return json.loads(payload) if payload and (200 <= status < 300 or result.headers.get_content_type() == "application/json") else None


def register(client, suffix):
    credentials = {
        "email": f"{suffix}@example.com",
        "password": f"local-smoke-{suffix}",
    }
    request(client, "/api/auth/sign-up/email", body={"name": suffix, **credentials})
    request(client, "/api/auth/sign-out", body={})
    return request(client, "/api/auth/sign-in/email", body=credentials)["user"]["id"]


def eventually(check, label):
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        value = check()
        if value:
            return value
        time.sleep(0.25)
    raise AssertionError(f"Timed out waiting for {label}")
