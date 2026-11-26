use std::time::Duration;

use axum::{
    Json,
    extract::{Path, State},
    http::{HeaderMap, StatusCode, header::ORIGIN},
};
use serde::{Deserialize, Serialize};
use tokio_postgres::{Client, Config, NoTls, config::Host};

use crate::{AppState, organization_user};

const SCHEMA: &str = "
    CREATE TABLE IF NOT EXISTS connections (
        id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
        organization_id text NOT NULL,
        name text NOT NULL,
        dsn text NOT NULL
    );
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
}

#[derive(Serialize)]
pub struct TestResult {
    reachable: bool,
}

pub async fn list(
    State(state): State<AppState>,
    Path(org): Path<String>,
    headers: HeaderMap,
) -> Result<Json<Vec<Connection>>, StatusCode> {
    organization_user(&org, &headers)?;
    let rows = state
        .database
        .query(
            "SELECT id, name FROM connections WHERE organization_id = $1 ORDER BY id",
            &[&org],
        )
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    Ok(Json(
        rows.into_iter()
            .map(|row| Connection {
                id: row.get(0),
                name: row.get(1),
            })
            .collect(),
    ))
}

pub fn check_origin(state: &AppState, headers: &HeaderMap) -> Result<(), StatusCode> {
    if headers.get(ORIGIN).and_then(|value| value.to_str().ok()) == Some(&state.origin) {
        Ok(())
    } else {
        Err(StatusCode::FORBIDDEN)
    }
}

fn valid_dsn(dsn: &str) -> bool {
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
) -> Result<(StatusCode, Json<Connection>), StatusCode> {
    organization_user(&org, &headers)?;
    check_origin(&state, &headers)?;
    let name = input.name.trim();
    if name.is_empty() || name.chars().count() > 100 || !valid_dsn(&input.dsn) {
        return Err(StatusCode::BAD_REQUEST);
    }
    let row = state
        .database
        .query_one(
            "INSERT INTO connections (organization_id, name, dsn) VALUES ($1, $2, $3) RETURNING id",
            &[&org, &name, &input.dsn],
        )
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    Ok((
        StatusCode::CREATED,
        Json(Connection {
            id: row.get(0),
            name: name.to_owned(),
        }),
    ))
}

pub async fn test(
    State(state): State<AppState>,
    Path((org, id)): Path<(String, i64)>,
    headers: HeaderMap,
) -> Result<Json<TestResult>, StatusCode> {
    organization_user(&org, &headers)?;
    check_origin(&state, &headers)?;
    let row = state
        .database
        .query_opt(
            "SELECT dsn FROM connections WHERE organization_id = $1 AND id = $2",
            &[&org, &id],
        )
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
        .ok_or(StatusCode::NOT_FOUND)?;
    let dsn: String = row.get(0);
    let reachable = tokio::time::timeout(Duration::from_secs(4), async {
        let (client, driver) = tokio_postgres::connect(&dsn, NoTls).await?;
        tokio::select! {
            result = client.simple_query("SELECT 1") => result.map(|_| true),
            result = driver => result.map(|()| false),
        }
    })
    .await
    .is_ok_and(|result| matches!(result, Ok(true)));
    Ok(Json(TestResult { reachable }))
}
