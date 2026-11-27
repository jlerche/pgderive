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

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Action {
    Pause,
    Resume,
    Retry,
    Restart,
    Delete,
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
        Action::Pause => (
            "paused",
            "pausing",
            "desired_state='running' AND operation='run'",
            false,
        ),
        Action::Resume => (
            "running",
            "provisioning",
            "desired_state='paused' AND state='paused' AND operation='run'",
            true,
        ),
        Action::Restart => (
            "running",
            "restarting",
            "operation='run' AND state IN ('running','provisioning','paused','failed')",
            true,
        ),
        Action::Retry => ("running", "provisioning", "state='failed'", true),
        Action::Delete => (
            "paused",
            "deleting",
            "state IN ('running','provisioning','paused','failed')",
            true,
        ),
    };
    let operation = if matches!(input.action, Action::Delete) {
        "delete"
    } else {
        ""
    };
    let row=state.database.query_opt(&format!("UPDATE maintained_queries SET desired_state=$3,state=CASE WHEN $4='provisioning' AND operation<>'run' THEN CASE WHEN operation='delete' THEN 'deleting' ELSE 'rebuilding' END ELSE $4 END,error=NULL,error_diagnostic=NULL,generation=generation+$6::bigint,operation=CASE WHEN $7='' THEN operation ELSE $7 END WHERE organization_id=$1 AND id=$2 AND generation=$5 AND {allowed} RETURNING generation,state"),&[&org,&id,&desired,&observed,&input.generation,&i64::from(advance),&operation]).await
        .map_err(|_| error(StatusCode::INTERNAL_SERVER_ERROR,"Could not update query state."))?;
    if let Some(row) = row {
        return Ok((
            StatusCode::ACCEPTED,
            Json(json!({"state":row.get::<_,&str>(1),"generation":row.get::<_,i64>(0)})),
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
