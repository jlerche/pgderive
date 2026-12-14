//! Password-only rotation preserves the source role, endpoint and durable query state.
use crate::{
    AppState,
    connection_edit::{authorize, database, failure, locked},
    connections, credentials,
    queries::{ApiError, error},
};
use axum::{
    Json,
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
};
use serde::Deserialize;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Rotation {
    password: String,
    revision: i64,
}

pub async fn rotate(
    State(state): State<AppState>,
    Path((org, id)): Path<(String, i64)>,
    headers: HeaderMap,
    Json(input): Json<Rotation>,
) -> Result<Json<connections::Connection>, ApiError> {
    authorize(&state, &org, &headers)?;
    if input.password.is_empty() || input.password.len() > 1024 || input.password.contains('\0') {
        return Err(error(
            StatusCode::BAD_REQUEST,
            "Enter the new PostgreSQL password (up to 1024 bytes).",
        ));
    }
    let mut db = database(&state).await?;
    let tx = db.transaction().await.map_err(failure)?;
    let connection = locked(&tx, &org, id, input.revision).await?;
    // Lock all assigned queries before preflight. Lifecycle mutations serialize
    // here; query creation takes a shared connection lock and cannot slip past us.
    let queries = tx.query("SELECT operation,state FROM maintained_queries WHERE organization_id=$1 AND connection_id=$2 ORDER BY id FOR UPDATE", &[&org,&id]).await.map_err(failure)?;
    if queries.iter().any(|row| {
        row.get::<_, &str>("state") == "restarting"
            || (row.get::<_, &str>("operation") != "run" && row.get::<_, &str>("state") != "failed")
    }) {
        return Err(error(
            StatusCode::CONFLICT,
            "Wait for pending query operations to finish before rotating credentials.",
        ));
    }
    let dsn = credentials::source(&connection)
        .and_then(|dsn| credentials::password(&dsn, &input.password))
        .map_err(|_| {
            error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Stored credentials are unavailable.",
            )
        })?;
    let probe = crate::connection_diagnostics::probe_saved(&dsn).await;
    if !probe.reachable {
        return Err(error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "Cannot connect with the new password. Saved credentials and query state were preserved.",
        ));
    }
    let credential = credentials::vault()
        .and_then(|vault| vault.seal(&org, id, &dsn))
        .map_err(|_| {
            error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Could not encrypt credentials.",
            )
        })?;
    tx.execute("UPDATE connections SET credential=$3,revision=revision+1,status='ready',checked_at=clock_timestamp(),diagnostics=$4,diagnostics_at=CASE WHEN $4::jsonb IS NULL THEN NULL ELSE clock_timestamp() END,credentials_updated_at=clock_timestamp() WHERE organization_id=$1 AND id=$2", &[&org,&id,&credential,&probe.diagnostics]).await.map_err(failure)?;
    // Existing supervisor generation fencing drains each old process before
    // launching its replacement. No bootstrap, slot deletion or rebuild occurs.
    tx.execute("UPDATE maintained_queries SET generation=generation+1,state='restarting',error=NULL,error_diagnostic=NULL WHERE organization_id=$1 AND connection_id=$2 AND desired_state='running' AND state<>'failed'", &[&org,&id]).await.map_err(failure)?;
    let row = tx
        .query_one(&format!("{} AND id=$2", connections::SELECT), &[&org, &id])
        .await
        .map_err(failure)?;
    let result = connections::connection(&row);
    tx.commit().await.map_err(|_| {
        error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Rotation could not be confirmed. Refresh before retrying.",
        )
    })?;
    Ok(Json(result))
}
