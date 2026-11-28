import { ExternalLink } from "lucide-react";
import React from "react";
import { queryErrorCategories, sqlLocation } from "./query-errors.js";

export function QueryError({ error, sql, id, connectionHref }) {
  if (!error) return null;
  const diagnostic = error.diagnostic;
  const location = diagnostic && typeof sql === "string" ? sqlLocation(sql, diagnostic.position, diagnostic.end_position) : null;
  return <div className="query-error" role="alert" id={id}>
    {diagnostic && <strong>{Object.hasOwn(queryErrorCategories, diagnostic.category) ? queryErrorCategories[diagnostic.category] : "Query error"}</strong>}
    <p>{typeof error === "string" ? error : error.message}</p>
    {location && <p className="field-help">Line {location.line}, column {location.column}</p>}
    {diagnostic?.guidance && <p>{diagnostic.guidance}</p>}
    {diagnostic && <p className="field-help">Code: <code>{diagnostic.code}</code>{diagnostic.sqlstate && <> · PostgreSQL <code>{diagnostic.sqlstate}</code></>}</p>}
    {connectionHref && ["source_setup", "connection", "permissions", "timeout"].includes(diagnostic?.category) && <p><a href={connectionHref} target="_blank" rel="noopener noreferrer">Open connection details <ExternalLink /></a></p>}
    {diagnostic?.documentation === "/support/sql" && <a href="/support/sql" target="_blank" rel="noopener noreferrer">Supported SQL and source requirements <ExternalLink /></a>}
  </div>;
}
