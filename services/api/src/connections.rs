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
    ALTER TABLE connections ADD COLUMN IF NOT EXISTS status text NOT NULL DEFAULT 'checking';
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
    status: String,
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
            "SELECT id, name, status FROM connections WHERE organization_id = $1 ORDER BY id",
            &[&org],
        )
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    Ok(Json(
        rows.into_iter()
            .map(|row| Connection {
                id: row.get(0),
                name: row.get(1),
                status: row.get(2),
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
    if !probe(&input.dsn).await {
        return Err(crate::queries::error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "Cannot connect to PostgreSQL. Check the credentials, hostname, and network access.",
        ));
    }
    let row = state
        .database
        .query_one(
            "INSERT INTO connections (organization_id, name, dsn, status) VALUES ($1, $2, $3, 'ready') RETURNING id",
            &[&org, &name, &input.dsn],
        )
        .await
        .map_err(|_| crate::queries::error(StatusCode::INTERNAL_SERVER_ERROR,"Could not save the connection."))?;
    Ok((
        StatusCode::CREATED,
        Json(Connection {
            id: row.get(0),
            name: name.to_owned(),
            status: "ready".into(),
        }),
    ))
}

async fn probe(dsn: &str) -> bool {
    tokio::time::timeout(Duration::from_secs(4), async {
        let (client, driver) = tokio_postgres::connect(dsn, NoTls).await?;
        tokio::select! {
            result = client.simple_query("SELECT 1") => result.map(|_| true),
            result = driver => result.map(|()| false),
        }
    })
    .await
    .is_ok_and(|result| matches!(result, Ok(true)))
}

pub async fn monitor(database: std::sync::Arc<Client>) {
    loop {
        if let Ok(rows) = database
            .query("SELECT id,dsn FROM connections ORDER BY id", &[])
            .await
        {
            for row in rows {
                let id: i64 = row.get(0);
                let dsn: String = row.get(1);
                let status = if probe(&dsn).await {
                    "ready"
                } else {
                    "unreachable"
                };
                if let Err(error) = database
                    .execute(
                        "UPDATE connections SET status=$2 WHERE id=$1",
                        &[&id, &status],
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
        .query_opt(
            "SELECT id,name,status FROM connections WHERE organization_id=$1 AND id=$2",
            &[&org, &id],
        )
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
        .ok_or(StatusCode::NOT_FOUND)?;
    Ok(Json(Connection {
        id: row.get(0),
        name: row.get(1),
        status: row.get(2),
    }))
}
