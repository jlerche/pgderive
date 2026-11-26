//! Pgderive control plane HTTP API.
mod connections;
mod queries;
mod validation;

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
    database: Arc<tokio_postgres::Client>,
    origin: String,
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

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dsn = std::env::var("PGDERIVE_DATABASE_URL")?;
    let origin = std::env::var("PGDERIVE_ORIGIN")?;
    let database = Arc::new(connections::initialize(&dsn).await?);
    database.batch_execute(queries::SCHEMA).await?;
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
            "/api/v1/organizations/{organization_id}/connections/{id}/test",
            post(connections::test),
        )
        .route(
            "/api/v1/organizations/{organization_id}/queries",
            get(queries::list).post(queries::create),
        )
        .route(
            "/api/v1/organizations/{organization_id}/queries/{id}/validate",
            post(validation::validate),
        )
        .with_state(AppState { database, origin });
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
