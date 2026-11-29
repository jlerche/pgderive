//! Pgderive control plane HTTP API.
mod cadence;
mod connection_diagnostics;
mod connection_edit;
mod connection_slots;
mod connections;
mod credential_rotation;
mod credentials;
mod execution;
mod jobs;
mod lifecycle;
mod observations;
mod output_counts;
mod queries;
mod query_edit;
mod query_errors;
mod results;
mod sources;
#[cfg(test)]
mod test_postgres;

use std::sync::Arc;

use axum::{
    Json, Router,
    extract::Path,
    http::{HeaderMap, StatusCode},
    routing::{get, post},
};
use serde::Serialize;

#[derive(Serialize)]
struct OrganizationContext {
    organization_id: String,
    user_id: String,
}

#[derive(Clone)]
struct AppState {
    database: Arc<pgderive::SqlConnection>,
    origin: String,
    database_url: String,
}

fn organization_user<'a>(
    organization_id: &str,
    headers: &'a HeaderMap,
) -> Result<&'a str, StatusCode> {
    let user_id = headers
        .get("x-pgderive-user-id")
        .and_then(|value| value.to_str().ok())
        .filter(|value| !value.is_empty())
        .ok_or(StatusCode::UNAUTHORIZED)?;
    if headers
        .get("x-pgderive-organization-id")
        .and_then(|value| value.to_str().ok())
        != Some(organization_id)
    {
        return Err(StatusCode::FORBIDDEN);
    }

    Ok(user_id)
}

async fn organization_context(
    Path(organization_id): Path<String>,
    headers: HeaderMap,
) -> Result<Json<OrganizationContext>, StatusCode> {
    let user_id = organization_user(&organization_id, &headers)?.to_owned();
    Ok(Json(OrganizationContext {
        organization_id,
        user_id,
    }))
}

fn start_monitors(
    database: Arc<pgderive::SqlConnection>,
    dsn: String,
) -> Result<(), Box<dyn std::error::Error>> {
    let monitor_interval_ms = cadence::milliseconds("PGDERIVE_MONITOR_INTERVAL_MS", 30_000)?;
    let monitor_interval = std::time::Duration::from_millis(u64::from(monitor_interval_ms));
    tokio::spawn(connections::monitor(database, monitor_interval));
    tokio::spawn(output_counts::monitor(dsn, monitor_interval_ms));
    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mode = std::env::args().nth(1);
    if mode.as_deref() == Some("initialize-local-key") {
        return credentials::initialize_local_key().map_err(Into::into);
    }
    credentials::initialize()?;
    let dsn = std::env::var("PGDERIVE_DATABASE_URL")?;
    if mode.as_deref() == Some("worker") {
        return jobs::supervise(&dsn).await.map_err(Into::into);
    }
    if mode.as_deref() == Some("query") {
        let query_number = std::env::args()
            .nth(2)
            .ok_or("query ID is required")?
            .parse()?;
        let generation = std::env::args()
            .nth(3)
            .ok_or("query generation is required")?
            .parse()?;
        return jobs::run(&dsn, query_number, generation)
            .await
            .map_err(Into::into);
    }
    let origin = std::env::var("PGDERIVE_ORIGIN")?;
    let database = Arc::new(connections::initialize(&dsn).await?);
    database.batch_execute(queries::SCHEMA).await?;
    start_monitors(database.clone(), dsn.clone())?;
    let app = Router::new()
        .route(
            "/api/v1/organizations/{organization_id}",
            get(organization_context),
        )
        .route(
            "/api/v1/organizations/{organization_id}/connections",
            get(connections::list).post(connections::create),
        )
        .route(
            "/api/v1/organizations/{organization_id}/connections/{id}",
            get(connections::detail).post(connection_edit::update),
        )
        .route(
            "/api/v1/organizations/{organization_id}/connections/{id}/credentials",
            post(credential_rotation::rotate),
        )
        .route(
            "/api/v1/organizations/{organization_id}/connections/{id}/delete",
            post(connection_edit::delete),
        )
        .route(
            "/api/v1/organizations/{organization_id}/connections/{id}/sources",
            get(sources::get),
        )
        .route(
            "/api/v1/organizations/{organization_id}/connections/{id}/slots",
            get(connection_slots::get),
        )
        .route(
            "/api/v1/organizations/{organization_id}/connections/{id}/publications",
            get(queries::publications),
        )
        .route(
            "/api/v1/organizations/{organization_id}/queries",
            get(queries::list).post(queries::create),
        )
        .route(
            "/api/v1/organizations/{organization_id}/queries/{id}",
            get(queries::detail),
        )
        .route(
            "/api/v1/organizations/{organization_id}/queries/{id}/rebuild",
            post(query_edit::rebuild),
        )
        .route(
            "/api/v1/organizations/{organization_id}/queries/{id}/actions",
            post(lifecycle::change),
        )
        .route(
            "/api/v1/organizations/{organization_id}/queries/{id}/output",
            get(results::output),
        )
        .route(
            "/api/v1/organizations/{organization_id}/queries/{id}/results",
            get(results::get),
        )
        .with_state(AppState {
            database,
            origin,
            database_url: dsn,
        });
    let listener = tokio::net::TcpListener::bind("0.0.0.0:3001").await?;
    axum::serve(listener, app)
        .with_graceful_shutdown(async {
            if let Err(error) = tokio::signal::ctrl_c().await {
                eprintln!("could not install shutdown handler: {error}");
            }
        })
        .await?;
    Ok(())
}
