//! Validate replacement SQL before recording a durable engine rebuild request.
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
use std::time::Duration;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Replacement {
    name: String,
    sql: String,
    generation: i64,
}

pub async fn rebuild(
    State(state): State<AppState>,
    Path((org, id)): Path<(String, i64)>,
    headers: HeaderMap,
    Json(input): Json<Replacement>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    organization_user(&org, &headers).map_err(|s| error(s, "Organization access denied."))?;
    check_origin(&state, &headers).map_err(|s| error(s, "Request origin denied."))?;
    let name = input.name.trim();
    if name.is_empty()
        || name.chars().count() > 100
        || input.sql.trim().is_empty()
        || input.sql.len() > 65536
    {
        return Err(error(
            StatusCode::BAD_REQUEST,
            "Enter a name and SQL within the form limits.",
        ));
    }
    let row = state.database.query_opt("SELECT c.credential,c.organization_id AS credential_org,c.id AS credential_id,q.publication,q.generation,q.operation,q.state FROM maintained_queries q JOIN connections c ON c.id=q.connection_id AND c.organization_id=q.organization_id WHERE q.organization_id=$1 AND q.id=$2", &[&org,&id]).await
        .map_err(|_| error(StatusCode::INTERNAL_SERVER_ERROR,"Could not load query."))?
        .ok_or_else(|| error(StatusCode::NOT_FOUND,"Query not found."))?;
    if row.get::<_, i64>("generation") != input.generation
        || row.get::<_, String>("operation") != "run"
        || !matches!(
            row.get::<_, &str>("state"),
            "running" | "provisioning" | "paused" | "failed"
        )
    {
        return Err(error(
            StatusCode::CONFLICT,
            "The query changed or another operation is pending. Refresh and try again.",
        ));
    }
    let dsn = crate::credentials::source(&row).map_err(|_| {
        error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Stored credentials are unavailable.",
        )
    })?;
    let publication: String = row.get("publication");
    match tokio::time::timeout(
        Duration::from_secs(15),
        crate::queries::inspect(&dsn, &input.sql, &publication),
    )
    .await
    {
        Ok(Ok(())) => {}
        Ok(Err(message)) => return Err(error(StatusCode::UNPROCESSABLE_ENTITY, &message)),
        Err(_) => {
            return Err(error(
                StatusCode::UNPROCESSABLE_ENTITY,
                "The source did not respond in time.",
            ));
        }
    }
    let definition = json!({"name":name,"sql":input.sql});
    let row=state.database.query_opt("UPDATE maintained_queries SET pending_definition=$4,operation='rebuild',state='rebuilding',desired_state='running',generation=generation+1,error=NULL WHERE organization_id=$1 AND id=$2 AND generation=$3 AND operation='run' AND state IN ('running','provisioning','paused','failed') RETURNING generation", &[&org,&id,&input.generation,&definition]).await
        .map_err(|_| error(StatusCode::INTERNAL_SERVER_ERROR,"Could not request rebuild."))?
        .ok_or_else(|| error(StatusCode::CONFLICT,"The query changed while checking SQL. Refresh and try again."))?;
    Ok((
        StatusCode::ACCEPTED,
        Json(json!({"state":"rebuilding","generation":row.get::<_,i64>(0)})),
    ))
}
