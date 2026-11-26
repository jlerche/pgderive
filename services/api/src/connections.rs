use crate::connection_diagnostics;
use axum::{
    Json,
    extract::{Path, State},
    http::{HeaderMap, StatusCode, header::ORIGIN},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::time::Duration;
use tokio_postgres::{Client, Config, NoTls, Row, config::Host};

use crate::{AppState, organization_user};

const SCHEMA: &str = "
    CREATE TABLE IF NOT EXISTS connections (
        id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
        organization_id text NOT NULL,
        name text NOT NULL,
        dsn text NOT NULL
    );
    ALTER TABLE connections ADD COLUMN IF NOT EXISTS status text NOT NULL DEFAULT 'checking';
    ALTER TABLE connections ADD COLUMN IF NOT EXISTS diagnostics jsonb;
    ALTER TABLE connections ADD COLUMN IF NOT EXISTS checked_at timestamptz;
    ALTER TABLE connections ADD COLUMN IF NOT EXISTS diagnostics_at timestamptz;
    ALTER TABLE connections ADD COLUMN IF NOT EXISTS revision bigint NOT NULL DEFAULT 1 CHECK(revision>0);
    CREATE INDEX IF NOT EXISTS connections_organization ON connections(organization_id, id);";

async fn open(dsn: &str) -> Result<Client, tokio_postgres::Error> {
    let (client, driver) = tokio_postgres::connect(dsn, NoTls).await?;
    tokio::spawn(async move {
        let _ = driver.await;
    });
    Ok(client)
}

pub async fn initialize(dsn: &str) -> Result<Client, tokio_postgres::Error> {
    let client = open(dsn).await?;
    client.batch_execute(SCHEMA).await?;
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
}

pub const SELECT: &str = "SELECT *, (SELECT count(*) FROM maintained_queries q WHERE q.connection_id=connections.id AND q.organization_id=connections.organization_id) AS query_count,CASE WHEN checked_at IS NULL THEN 'checking' WHEN checked_at<clock_timestamp()-interval '90 seconds' THEN 'stale' ELSE status END AS observed_status,
    to_jsonb(checked_at)#>>'{}' AS checked_at_text,to_jsonb(diagnostics_at)#>>'{}' AS diagnostics_at_text FROM connections WHERE organization_id=$1";

pub fn connection(row: &Row) -> Connection {
    let dsn: String = row.get("dsn");
    Connection {
        id: row.get("id"),
        name: row.get("name"),
        revision: row.get("revision"),
        query_count: row.get("query_count"),
        status: row.get("observed_status"),
        endpoint: endpoint(&dsn),
        diagnostics: row.get("diagnostics"),
        checked_at: row.get("checked_at_text"),
        diagnostics_at: row.get("diagnostics_at_text"),
    }
}

pub fn endpoint(dsn: &str) -> Value {
    // URLs were validated before storage. Never return the URL, password, or options.
    dsn.parse::<Config>().map_or(Value::Null,|config| {
        let host=match config.get_hosts().first() {Some(Host::Tcp(host)) => Some(host.as_str()), _ => None};
        json!({"host":host,"port":config.get_ports().first().copied().unwrap_or(5432),"database":config.get_dbname(),"user":config.get_user(),"transport":"unencrypted"})
    })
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
    if headers.get(ORIGIN).and_then(|value| value.to_str().ok()) == Some(&state.origin) {
        Ok(())
    } else {
        Err(StatusCode::FORBIDDEN)
    }
}

pub fn valid_dsn(dsn: &str) -> bool {
    if dsn.len() > 2048 || !dsn.starts_with("postgresql://") {
        return false;
    }
    dsn.parse::<Config>().is_ok_and(|config| {
        matches!(config.get_hosts(), [Host::Tcp(host)] if !host.is_empty())
            && config.get_hostaddrs().is_empty()
            && config.get_user().is_some()
            && config.get_dbname().is_some()
    })
}

pub async fn create(
    State(state): State<AppState>,
    Path(org): Path<String>,
    headers: HeaderMap,
    Json(input): Json<NewConnection>,
) -> Result<(StatusCode, Json<Connection>), crate::queries::ApiError> {
    organization_user(&org, &headers)
        .map_err(|s| crate::queries::error(s, "Organization access denied."))?;
    check_origin(&state, &headers)
        .map_err(|s| crate::queries::error(s, "Request origin denied."))?;
    let name = input.name.trim();
    if name.is_empty() || name.chars().count() > 100 || !valid_dsn(&input.dsn) {
        return Err(crate::queries::error(
            StatusCode::BAD_REQUEST,
            "Enter a connection name and a valid PostgreSQL URL.",
        ));
    }
    let probe = connection_diagnostics::probe(&input.dsn).await;
    if !probe.reachable {
        return Err(crate::queries::error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "Cannot connect to PostgreSQL. Check the credentials, hostname, and network access.",
        ));
    }
    let row = state
        .database
        .query_one(
            "INSERT INTO connections (organization_id, name, dsn, status,diagnostics,checked_at,diagnostics_at) VALUES ($1, $2, $3, 'ready',$4,clock_timestamp(),CASE WHEN $4::jsonb IS NOT NULL THEN clock_timestamp() END) RETURNING *,0::bigint AS query_count,status AS observed_status,to_jsonb(checked_at)#>>'{}' AS checked_at_text,to_jsonb(diagnostics_at)#>>'{}' AS diagnostics_at_text",
            &[&org, &name, &input.dsn,&probe.diagnostics],
        )
        .await
        .map_err(|_| crate::queries::error(StatusCode::INTERNAL_SERVER_ERROR,"Could not save the connection."))?;
    Ok((StatusCode::CREATED, Json(connection(&row))))
}

pub async fn monitor(database: std::sync::Arc<Client>) {
    loop {
        if let Ok(rows) = database
            .query("SELECT id,dsn,revision FROM connections ORDER BY id", &[])
            .await
        {
            for row in rows {
                let id: i64 = row.get(0);
                let dsn: String = row.get(1);
                let revision: i64 = row.get(2);
                let probe = connection_diagnostics::probe(&dsn).await;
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
        }
        tokio::time::sleep(Duration::from_secs(30)).await;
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
    use super::endpoint;
    #[test]
    fn endpoint_never_exposes_passwords_or_extra_url_options() {
        let safe = endpoint(
            "postgresql://reader:private-secret@db:5433/data?application_name=another-secret",
        );
        assert_eq!(safe["host"], "db");
        assert_eq!(safe["port"], 5433);
        assert_eq!(safe["database"], "data");
        assert_eq!(safe["user"], "reader");
        assert!(!safe.to_string().contains("secret"));
        assert!(endpoint("invalid").is_null());
    }
}
