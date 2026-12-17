use crate::connection_diagnostics;
use anyhow::Context as _;
use axum::{
    Json,
    extract::{Path, State},
    http::{HeaderMap, StatusCode, header::ORIGIN},
};
use pgderive::SqlConnection as Client;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::time::Duration;
use tokio_postgres::Row;

use crate::{AppState, organization_user};

const SCHEMA: &str = "
    CREATE TABLE IF NOT EXISTS connections (
        id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
        organization_id text NOT NULL,
        name text NOT NULL,
        credential bytea NOT NULL,
        endpoint jsonb NOT NULL,
        status text NOT NULL DEFAULT 'checking',
        diagnostics jsonb,
        checked_at timestamptz,
        diagnostics_at timestamptz,
        revision bigint NOT NULL DEFAULT 1 CHECK(revision>0),
        credentials_updated_at timestamptz NOT NULL DEFAULT clock_timestamp()
    );
    CREATE INDEX IF NOT EXISTS connections_organization ON connections(organization_id, id);";

pub async fn initialize(dsn: &str) -> anyhow::Result<Client> {
    let client = crate::execution::connect(dsn).await?;
    let plaintext: bool = client.query_one("SELECT EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema=current_schema() AND table_name='connections' AND column_name='dsn')", &[]).await?.get(0);
    anyhow::ensure!(
        !plaintext,
        "Plaintext connection schema detected. Stop the API and workers and seal existing credentials before starting this version; see README."
    );
    client.batch_execute(SCHEMA).await?;
    client.query("SELECT status,diagnostics,checked_at,diagnostics_at,revision,credentials_updated_at FROM connections LIMIT 0", &[])
        .await.context("incompatible connections schema; recreate the development control database")?;
    for row in client.query("SELECT credential,organization_id AS credential_org,id AS credential_id FROM connections", &[]).await? {
        crate::credentials::source(&row)?;
    }
    Ok(client)
}

#[derive(Deserialize)]
pub struct NewConnection {
    name: String,
    dsn: String,
}

#[derive(Serialize)]
pub struct Connection {
    id: i64,
    name: String,
    revision: i64,
    query_count: i64,
    status: String,
    endpoint: Value,
    diagnostics: Option<Value>,
    checked_at: Option<String>,
    diagnostics_at: Option<String>,
    credentials_updated_at: String,
}

pub const SELECT: &str = "SELECT *, (SELECT count(*) FROM maintained_queries q WHERE q.connection_id=connections.id AND q.organization_id=connections.organization_id) AS query_count,CASE WHEN checked_at IS NULL THEN 'checking' WHEN checked_at<clock_timestamp()-interval '90 seconds' THEN 'stale' ELSE status END AS observed_status,
    to_jsonb(credentials_updated_at)#>>'{}' AS credentials_updated_at_text,to_jsonb(checked_at)#>>'{}' AS checked_at_text,to_jsonb(diagnostics_at)#>>'{}' AS diagnostics_at_text FROM connections WHERE organization_id=$1";

pub fn connection(row: &Row) -> Connection {
    Connection {
        id: row.get("id"),
        name: row.get("name"),
        revision: row.get("revision"),
        query_count: row.get("query_count"),
        status: row.get("observed_status"),
        endpoint: row.get("endpoint"),
        diagnostics: row.get("diagnostics"),
        checked_at: row.get("checked_at_text"),
        diagnostics_at: row.get("diagnostics_at_text"),
        credentials_updated_at: row.get("credentials_updated_at_text"),
    }
}

pub async fn list(
    State(state): State<AppState>,
    Path(org): Path<String>,
    headers: HeaderMap,
) -> Result<Json<Vec<Connection>>, StatusCode> {
    organization_user(&org, &headers)?;
    let rows = state
        .database
        .query(&format!("{SELECT} ORDER BY id"), &[&org])
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    Ok(Json(rows.iter().map(connection).collect()))
}

pub fn check_origin(state: &AppState, headers: &HeaderMap) -> Result<(), StatusCode> {
    if headers
        .get("x-pgderive-auth-method")
        .and_then(|value| value.to_str().ok())
        == Some("api-key")
    {
        // Envoy removes client-supplied identity headers and authenticates this marker.
        // Browser sessions retain the exact-origin check; API keys reject browser origins.
        return if headers.contains_key(ORIGIN) {
            Err(StatusCode::FORBIDDEN)
        } else {
            Ok(())
        };
    }
    if headers.get(ORIGIN).and_then(|value| value.to_str().ok()) == Some(&state.origin) {
        Ok(())
    } else {
        Err(StatusCode::FORBIDDEN)
    }
}

pub fn parse_dsn(dsn: &str) -> anyhow::Result<pgderive::Postgres> {
    anyhow::ensure!(dsn.len() <= 2048, "PostgreSQL URL exceeds the form limit");
    crate::execution::settings(dsn)
}

pub async fn create(
    State(state): State<AppState>,
    Path(org): Path<String>,
    headers: HeaderMap,
    Json(input): Json<NewConnection>,
) -> Result<(StatusCode, Json<Connection>), crate::queries::ApiError> {
    crate::connection_edit::authorize(&state, &org, &headers)?;
    let name = input.name.trim();
    let invalid = || {
        crate::queries::error(
            StatusCode::BAD_REQUEST,
            "Enter a connection name and PostgreSQL URL. SSL mode must be verify-full or disable.",
        )
    };
    if name.is_empty() || name.chars().count() > 100 {
        return Err(invalid());
    }
    let postgres = parse_dsn(&input.dsn).map_err(|_| invalid())?;
    let probe = connection_diagnostics::probe(&postgres).await;
    if !probe.reachable {
        return Err(crate::queries::error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "Cannot connect to PostgreSQL. Check the credentials, hostname, and network access.",
        ));
    }
    let id: i64 = state
        .database
        .query_one(
            "SELECT nextval(pg_get_serial_sequence('connections','id'))",
            &[],
        )
        .await
        .map_err(|_| {
            crate::queries::error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Could not allocate connection.",
            )
        })?
        .get(0);
    let credential = crate::credentials::vault()
        .and_then(|vault| vault.seal(&org, id, &input.dsn))
        .map_err(|_| {
            crate::queries::error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Could not encrypt credentials.",
            )
        })?;
    let endpoint = postgres.endpoint();
    let row = state
        .database
        .query_one(
            "INSERT INTO connections (organization_id, name, credential, status,diagnostics,checked_at,diagnostics_at,id,endpoint) OVERRIDING SYSTEM VALUE VALUES ($1, $2, $3, 'ready',$4,clock_timestamp(),CASE WHEN $4::jsonb IS NOT NULL THEN clock_timestamp() END,$5,$6) RETURNING *,0::bigint AS query_count,status AS observed_status,to_jsonb(credentials_updated_at)#>>'{}' AS credentials_updated_at_text,to_jsonb(checked_at)#>>'{}' AS checked_at_text,to_jsonb(diagnostics_at)#>>'{}' AS diagnostics_at_text",
            &[&org, &name, &credential,&probe.diagnostics,&id,&endpoint],
        )
        .await
        .map_err(|_| crate::queries::error(StatusCode::INTERNAL_SERVER_ERROR,"Could not save the connection."))?;
    Ok((StatusCode::CREATED, Json(connection(&row))))
}

pub async fn monitor(database: std::sync::Arc<Client>, interval: Duration) {
    loop {
        let rows = database.query(crate::observations::MONITOR, &[]).await;
        if let Ok(rows) = rows {
            for row in rows {
                let id: i64 = row.get(0);
                let Ok(dsn) = crate::credentials::source(&row) else {
                    eprintln!("Cannot authenticate encrypted credential for connection {id}");
                    continue;
                };
                let revision: i64 = row.get(2);
                let queries: Vec<Value> = row.get("observations");
                let (probe, ()) = tokio::join!(
                    connection_diagnostics::probe_saved(&dsn),
                    crate::observations::report(id, &queries, &dsn)
                );
                let status = if probe.reachable {
                    "ready"
                } else {
                    "unreachable"
                };
                if let Err(error) = database
                    .execute(
                        "UPDATE connections SET status=$2,checked_at=clock_timestamp(),diagnostics=COALESCE($3,diagnostics),diagnostics_at=CASE WHEN $3::jsonb IS NULL THEN diagnostics_at ELSE clock_timestamp() END WHERE id=$1 AND revision=$4 AND id IN (SELECT id FROM connections WHERE id=$1 FOR UPDATE SKIP LOCKED)",
                        &[&id, &status,&probe.diagnostics,&revision],
                    )
                    .await
                {
                    eprintln!("Could not update connection status: {error}");
                }
            }
        } else {
            eprintln!(r#"{{"event":"pgderive_alert","alerts":["monitor_unavailable"]}}"#);
        }
        tokio::time::sleep(interval).await;
    }
}

pub async fn detail(
    State(state): State<AppState>,
    Path((org, id)): Path<(String, i64)>,
    headers: HeaderMap,
) -> Result<Json<Connection>, StatusCode> {
    organization_user(&org, &headers)?;
    let row = state
        .database
        .query_opt(&format!("{SELECT} AND id=$2"), &[&org, &id])
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
        .ok_or(StatusCode::NOT_FOUND)?;
    Ok(Json(connection(&row)))
}

#[cfg(test)]
mod tests {
    use super::parse_dsn;
    #[test]
    fn endpoint_never_exposes_passwords_or_extra_url_options() -> anyhow::Result<()> {
        let safe = parse_dsn(
            "postgresql://reader:private-secret@db:5433/data?application_name=another-secret",
        )?
        .endpoint();
        assert_eq!(safe["host"], "db");
        assert_eq!(safe["port"], 5433);
        assert_eq!(safe["database"], "data");
        assert_eq!(safe["user"], "reader");
        assert!(!safe.to_string().contains("secret"));
        assert!(parse_dsn("invalid").is_err());
        Ok(())
    }
}
