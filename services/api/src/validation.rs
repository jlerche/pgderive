use std::time::Duration;

use axum::{
    Json,
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio_postgres::NoTls;

use crate::{AppState, connections::check_origin, organization_user};

#[derive(Deserialize)]
pub struct ValidationRequest {
    publication: String,
}

#[derive(Serialize)]
pub struct Validation {
    valid: bool,
    message: String,
    columns: Vec<Value>,
}

pub async fn validate(
    State(state): State<AppState>,
    Path((org, id)): Path<(String, i64)>,
    headers: HeaderMap,
    Json(input): Json<ValidationRequest>,
) -> Result<Json<Validation>, StatusCode> {
    organization_user(&org, &headers)?;
    check_origin(&state, &headers)?;
    if input.publication.is_empty() || input.publication.len() > 63 {
        return Err(StatusCode::BAD_REQUEST);
    }
    let row = state
        .database
        .query_opt(
            "SELECT c.dsn, q.sql_text FROM query_drafts q
         JOIN connections c ON c.id = q.connection_id AND c.organization_id = q.organization_id
         WHERE q.organization_id = $1 AND q.id = $2",
            &[&org, &id],
        )
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
        .ok_or(StatusCode::NOT_FOUND)?;
    let dsn: String = row.get(0);
    let sql: String = row.get(1);
    let result = tokio::time::timeout(
        Duration::from_secs(15),
        inspect(&dsn, &sql, &input.publication),
    )
    .await;
    let report = match result {
        Ok(Ok(columns)) => Validation {
            valid: true,
            message: "Validation passed for this publication and database snapshot.".into(),
            columns,
        },
        Ok(Err(error)) => Validation {
            valid: false,
            message: format!("{error:#}"),
            columns: Vec::new(),
        },
        Err(_) => Validation {
            valid: false,
            message: "Validation timed out. Check database connectivity and locks.".into(),
            columns: Vec::new(),
        },
    };
    Ok(Json(report))
}

async fn inspect(dsn: &str, sql: &str, publication: &str) -> anyhow::Result<Vec<Value>> {
    let (mut client, driver) = tokio_postgres::connect(dsn, NoTls).await?;
    tokio::select! {
        result = pgderive::worker::validate_draft(&mut client, sql, publication) => result,
        result = driver => {
            result?;
            anyhow::bail!("Database connection closed during validation");
        }
    }
}
