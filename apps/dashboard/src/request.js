export async function request(path, body, messages = {}) {
  const response = await fetch(path, {
    cache: "no-store",
    ...(body && {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),
  });
  if (!response.ok) {
    const result = await response.json().catch(() => null);
    throw new Error(result?.message || messages[response.status] || ({
      400: "Check the connection name and PostgreSQL URL.",
      403: "You do not have access to this organization.",
      404: "Connection not found.",
    })[response.status] || "Could not complete the request. Try again.");
  }
  return response.json();
}
