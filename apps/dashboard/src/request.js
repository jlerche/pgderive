import { requestError } from "./auth-values.js";

export async function request(path, body) {
  let response;
  try {
    response = await fetch(path, {
      cache: "no-store",
      ...(body && { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) }),
    });
  } catch {
    throw Object.assign(new Error(requestError(path, 0, null)), { status: 0 });
  }
  if (!response.ok) {
    const result = await response.json().catch(() => null);
    throw Object.assign(new Error(requestError(path, response.status, result)), {
      diagnostic: result?.diagnostic && typeof result.diagnostic === "object" ? result.diagnostic : null,
      status: response.status, code: typeof result?.code === "string" ? result.code : null,
    });
  }
  return response.json();
}
