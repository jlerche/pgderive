//! Tenant-scoped desired-state transitions. Workers confirm actual pause completion.
use crate::{
    AppState,
    connections::check_origin,
    organization_user,
    queries::{ApiError, error},
};
use axum::{
    Json,
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
};
use serde::Deserialize;
use serde_json::{Value, json};

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Action {
    Pause,
    Resume,
    Retry,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Request {
    action: Action,
    generation: i64,
}

pub async fn change(
    State(state): State<AppState>,
    Path((org, id)): Path<(String, i64)>,
    headers: HeaderMap,
    Json(input): Json<Request>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    organization_user(&org, &headers).map_err(|s| error(s, "Organization access denied."))?;
    check_origin(&state, &headers).map_err(|s| error(s, "Request origin denied."))?;
    let (desired, observed, allowed, advance) = match input.action {
        Action::Pause => ("paused", "pausing", "desired_state='running'", false),
        Action::Resume => (
            "running",
            "provisioning",
            "desired_state='paused' AND state='paused'",
            true,
        ),
        Action::Retry => (
            "running",
            "provisioning",
            "desired_state='running' AND state='failed'",
            true,
        ),
    };
    let row=state.database.query_opt(&format!("UPDATE maintained_queries SET desired_state=$3,state=$4,error=NULL,generation=generation+$6::bigint WHERE organization_id=$1 AND id=$2 AND generation=$5 AND {allowed} RETURNING generation"),&[&org,&id,&desired,&observed,&input.generation,&i64::from(advance)]).await
        .map_err(|_| error(StatusCode::INTERNAL_SERVER_ERROR,"Could not update query state."))?;
    if let Some(row) = row {
        return Ok((
            StatusCode::ACCEPTED,
            Json(json!({"state":observed,"generation":row.get::<_,i64>(0)})),
        ));
    }
    let exists = state
        .database
        .query_opt(
            "SELECT id FROM maintained_queries WHERE organization_id=$1 AND id=$2",
            &[&org, &id],
        )
        .await
        .map_err(|_| error(StatusCode::INTERNAL_SERVER_ERROR, "Could not load query."))?
        .is_some();
    Err(if exists {
        error(
            StatusCode::CONFLICT,
            "The query changed or this action is unavailable. Refresh and try again.",
        )
    } else {
        error(StatusCode::NOT_FOUND, "Query not found.")
    })
}
