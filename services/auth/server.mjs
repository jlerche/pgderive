import { createServer } from "node:http";
import { fromNodeHeaders, toNodeHandler } from "better-auth/node";
import { auth } from "./auth.mjs";
import { keyAccess } from "./api-key-policy.mjs";

const authHandler = toNodeHandler(auth);
const organizationCheck = /^\/internal\/check\/api\/v1\/organizations\/([a-zA-Z0-9_-]+)(?:\/(?:connections(?:\/[0-9]+(?:\/(?:publications|slots|delete|sources|credentials))?)?|queries(?:\/[0-9]+(?:\/(?:results|output|actions|rebuild))?)?))?$/;

async function checkKey(request, response, organizationId) {
  // Explicit credentials always win, including invalid credentials. No cookie fallback.
  const authorization = request.headers.authorization;
  const match = typeof authorization === "string" && authorization.match(/^Bearer ([A-Za-z0-9_-]{32,128})$/i);
  if (!match) { response.writeHead(401).end(); return; }
  if (request.headers.origin !== undefined) { response.writeHead(403).end(); return; }
  const result = await auth.api.verifyApiKey({ body: { key: match[1], permissions: { api: ["read"] } } });
  if (!result.valid || !result.key) {
    const limited = result.error?.code === "RATE_LIMITED";
    response.writeHead(limited ? 429 : 401, limited ? { "retry-after": "60" } : {}).end();
    return;
  }
  if (!keyAccess(result.key, organizationId, request.method)) { response.writeHead(403).end(); return; }
  response.writeHead(200, {
    "x-pgderive-user-id": `api-key:${result.key.id}`,
    "x-pgderive-organization-id": organizationId,
    "x-pgderive-auth-method": "api-key",
  }).end();
}

async function checkOrganization(request, response, organizationId) {
  if (request.headers.authorization !== undefined) return checkKey(request, response, organizationId);
  const headers = fromNodeHeaders(request.headers);
  const identity = await auth.api.getSession({ headers });
  if (!identity) {
    response.writeHead(401).end();
    return;
  }

  const organizations = await auth.api.listOrganizations({ headers });
  if (!organizations.some(({ id }) => id === organizationId)) {
    response.writeHead(403).end();
    return;
  }

  response.writeHead(200, {
    "x-pgderive-user-id": identity.user.id,
    "x-pgderive-auth-method": "session",
    "x-pgderive-organization-id": organizationId,
  }).end();
}

async function handle(request, response) {
  const path = request.url?.split("?", 1)[0];
  if (path?.startsWith("/api/auth/")) {
    if (request.headers.authorization !== undefined) { response.writeHead(401).end(); return; }
    if (path.startsWith("/api/auth/api-key/")) {
      response.setHeader("Cache-Control", "no-store");
      response.setHeader("Pragma", "no-cache");
    }
    await authHandler(request, response);
    return;
  }

  const match = path?.match(organizationCheck);
  if (match && (request.method === "GET" || request.method === "POST")) {
    await checkOrganization(request, response, match[1]);
    return;
  }

  response.writeHead(404).end();
}

createServer((request, response) => {
  handle(request, response).catch((error) => {
    console.error("Auth request failed", error);
    if (response.headersSent) {
      response.destroy();
    } else {
      response.writeHead(500).end();
    }
  });
}).listen(3000, "0.0.0.0");
