import { requestError } from "./auth-values.js";

export async function request(path, body, messages = {}) {
  let response;
  try {
    response = await fetch(path, {
      cache: "no-store",
      ...(body && { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) }),
    });
  } catch {
    throw Object.assign(new Error(requestError(path, 0, null, messages)), { status: 0 });
  }
  if (!response.ok) {
    const result = await response.json().catch(() => null);
    throw Object.assign(new Error(requestError(path, response.status, result, messages)), {
      diagnostic: result?.diagnostic && typeof result.diagnostic === "object" ? result.diagnostic : null,
      status: response.status, code: typeof result?.code === "string" ? result.code : null,
    });
  }
  return response.json();
}
