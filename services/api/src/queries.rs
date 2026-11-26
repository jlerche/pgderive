use axum::{
    Json,
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
};
use serde::{Deserialize, Serialize};
use tokio_postgres::Row;

use crate::{AppState, connections::check_origin, organization_user};

pub const SCHEMA: &str = "
    CREATE TABLE IF NOT EXISTS query_drafts (
        id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
        organization_id text NOT NULL,
        connection_id bigint NOT NULL REFERENCES connections(id),
        name text NOT NULL,
        sql_text text NOT NULL
    );
    CREATE INDEX IF NOT EXISTS query_drafts_organization ON query_drafts(organization_id, id);";

#[derive(Deserialize)]
pub struct NewDraft {
    connection_id: i64,
    name: String,
    sql: String,
}

#[derive(Serialize)]
pub struct Draft {
    id: i64,
    connection_id: i64,
    name: String,
    sql: String,
    state: &'static str,
}

fn draft(row: &Row) -> Draft {
    Draft {
        id: row.get(0),
        connection_id: row.get(1),
        name: row.get(2),
        sql: row.get(3),
        state: "draft",
    }
}

pub async fn list(
    State(state): State<AppState>,
    Path(org): Path<String>,
    headers: HeaderMap,
) -> Result<Json<Vec<Draft>>, StatusCode> {
    organization_user(&org, &headers)?;
    let rows = state.database.query(
        "SELECT id, connection_id, name, sql_text FROM query_drafts WHERE organization_id = $1 ORDER BY id",
        &[&org],
    ).await.map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    Ok(Json(rows.iter().map(draft).collect()))
}

pub async fn create(
    State(state): State<AppState>,
    Path(org): Path<String>,
    headers: HeaderMap,
    Json(input): Json<NewDraft>,
) -> Result<(StatusCode, Json<Draft>), StatusCode> {
    organization_user(&org, &headers)?;
    check_origin(&state, &headers)?;
    let name = input.name.trim();
    if name.is_empty()
        || name.chars().count() > 100
        || input.sql.trim().is_empty()
        || input.sql.len() > 65536
    {
        return Err(StatusCode::BAD_REQUEST);
    }
    let row = state
        .database
        .query_opt(
            "INSERT INTO query_drafts (organization_id, connection_id, name, sql_text)
         SELECT $1, id, $3, $4 FROM connections WHERE organization_id = $1 AND id = $2
         RETURNING id, connection_id, name, sql_text",
            &[&org, &input.connection_id, &name, &input.sql],
        )
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
        .ok_or(StatusCode::NOT_FOUND)?;
    Ok((StatusCode::CREATED, Json(draft(&row))))
}
