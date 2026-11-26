export function connectionUrl(fields) {
  const host = fields.host.trim();
  const port = Number(fields.port);
  if (!host || /[\s/@?#]/.test(host) || !Number.isInteger(port) || port < 1 || port > 65535 || !fields.database.trim() || !fields.user.trim()) throw new Error("Enter a hostname, port, database, and user.");
  const address = host.includes(":") && !host.startsWith("[") ? `[${host}]` : host;
  const url = new URL(`postgresql://${address}:${port}`);
  url.username = encodeURIComponent(fields.user);
  url.password = encodeURIComponent(fields.password);
  url.pathname = "/" + encodeURIComponent(fields.database);
  url.searchParams.set("sslmode", fields.tls);
  return url.toString();
}

export function connectionFields(value) {
  const url = new URL(value);
  if (url.protocol !== "postgresql:" || url.hash || !url.hostname || !url.pathname.slice(1) || !url.username) throw new Error("Enter a PostgreSQL URL with a host, database, and user.");
  const tls = url.searchParams.get("sslmode") || "disable";
  if (!["disable", "verify-full"].includes(tls) || url.searchParams.getAll("sslmode").length > 1) throw new Error("Use sslmode=verify-full for verified TLS or sslmode=disable for unencrypted connections.");
  if ([...url.searchParams.keys()].some((key) => !["sslmode", "application_name"].includes(key))) throw new Error("Unsupported connection string option.");
  return { host: url.hostname, port: url.port || "5432", database: decodeURIComponent(url.pathname.slice(1)), user: decodeURIComponent(url.username), password: decodeURIComponent(url.password), tls };
}
