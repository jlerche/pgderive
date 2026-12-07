//! Connection mutations serialize with query creation using the source row lock.
use crate::{
    AppState, connections, execution, organization_user,
    queries::{ApiError, error},
};
use axum::{
    Json,
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
};
use pgderive::SqlConnection as Client;
use serde::Deserialize;
use serde_json::{Value, json};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Edit {
    name: String,
    dsn: Option<String>,
    revision: i64,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Delete {
    revision: i64,
}

pub fn authorize<'a>(
    state: &AppState,
    org: &str,
    headers: &'a HeaderMap,
) -> Result<&'a str, ApiError> {
    let user =
        organization_user(org, headers).map_err(|s| error(s, "Organization access denied."))?;
    connections::check_origin(state, headers).map_err(|s| error(s, "Request origin denied."))?;
    Ok(user)
}
pub async fn database(state: &AppState) -> Result<Client, ApiError> {
    execution::connect(&state.database_url).await.map_err(|_| {
        error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Could not open metadata connection.",
        )
    })
}
pub fn failure(_: tokio_postgres::Error) -> ApiError {
    error(
        StatusCode::CONFLICT,
        "The connection is busy or changed. Refresh and try again.",
    )
}
pub async fn locked(
    tx: &tokio_postgres::Transaction<'_>,
    org: &str,
    id: i64,
    revision: i64,
) -> Result<tokio_postgres::Row, ApiError> {
    tx.batch_execute("SET LOCAL lock_timeout='2s'")
        .await
        .map_err(failure)?;
    let row = tx
        .query_opt(
            "SELECT *,organization_id AS credential_org,id AS credential_id FROM connections WHERE organization_id=$1 AND id=$2 FOR UPDATE",
            &[&org, &id],
        )
        .await
        .map_err(failure)?
        .ok_or_else(|| error(StatusCode::NOT_FOUND, "Connection not found."))?;
    if row.get::<_, i64>("revision") != revision {
        return Err(error(
            StatusCode::CONFLICT,
            "The connection changed. Refresh and try again.",
        ));
    }
    Ok(row)
}
async fn require_unused(
    tx: &tokio_postgres::Transaction<'_>,
    org: &str,
    id: i64,
) -> Result<(), ApiError> {
    let used:bool=tx.query_one("SELECT EXISTS(SELECT 1 FROM maintained_queries WHERE organization_id=$1 AND connection_id=$2)",&[&org,&id]).await.map_err(failure)?.get(0);
    if used {
        return Err(error(
            StatusCode::CONFLICT,
            "Remove the assigned queries before replacing this connection URL or deleting the connection. Paused and failed queries still own durable source state.",
        ));
    }
    Ok(())
}

pub async fn update(
    State(state): State<AppState>,
    Path((org, id)): Path<(String, i64)>,
    headers: HeaderMap,
    Json(input): Json<Edit>,
) -> Result<Json<connections::Connection>, ApiError> {
    authorize(&state, &org, &headers)?;
    let name = input.name.trim();
    let invalid = || {
        error(
            StatusCode::BAD_REQUEST,
            "Enter a connection name and a valid replacement PostgreSQL URL.",
        )
    };
    if name.is_empty() || name.chars().count() > 100 {
        return Err(invalid());
    }
    let replacement = input
        .dsn
        .map(|dsn| connections::parse_dsn(&dsn).map(|pg| (dsn, pg)))
        .transpose()
        .map_err(|_| invalid())?;
    let mut db = database(&state).await?;
    let tx = db.transaction().await.map_err(failure)?;
    locked(&tx, &org, id, input.revision).await?;
    if let Some((dsn, postgres)) = replacement {
        require_unused(&tx, &org, id).await?;
        let probe = crate::connection_diagnostics::probe(&postgres).await;
        if !probe.reachable {
            return Err(error(
                StatusCode::UNPROCESSABLE_ENTITY,
                "Cannot connect with the replacement URL. The existing connection was preserved.",
            ));
        }
        let credential = crate::credentials::vault()
            .and_then(|vault| vault.seal(&org, id, &dsn))
            .map_err(|_| {
                error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "Could not encrypt credentials.",
                )
            })?;
        let endpoint = postgres.endpoint();
        tx.execute("UPDATE connections SET name=$3,credential=$4,endpoint=$6,revision=revision+1,status='ready',checked_at=clock_timestamp(),credentials_updated_at=clock_timestamp(),diagnostics=$5,diagnostics_at=CASE WHEN $5::jsonb IS NULL THEN NULL ELSE clock_timestamp() END WHERE organization_id=$1 AND id=$2",&[&org,&id,&name,&credential,&probe.diagnostics,&endpoint]).await.map_err(failure)?;
    } else {
        tx.execute(
            "UPDATE connections SET name=$3,revision=revision+1 WHERE organization_id=$1 AND id=$2",
            &[&org, &id, &name],
        )
        .await
        .map_err(failure)?;
    }
    let row = tx
        .query_one(&format!("{} AND id=$2", connections::SELECT), &[&org, &id])
        .await
        .map_err(failure)?;
    let result = connections::connection(&row);
    tx.commit().await.map_err(|_| {
        error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "The save could not be confirmed. Refresh before retrying.",
        )
    })?;
    Ok(Json(result))
}

pub async fn delete(
    State(state): State<AppState>,
    Path((org, id)): Path<(String, i64)>,
    headers: HeaderMap,
    Json(input): Json<Delete>,
) -> Result<Json<Value>, ApiError> {
    authorize(&state, &org, &headers)?;
    let mut db = database(&state).await?;
    let tx = db.transaction().await.map_err(failure)?;
    locked(&tx, &org, id, input.revision).await?;
    require_unused(&tx, &org, id).await?;
    tx.execute(
        "DELETE FROM connections WHERE organization_id=$1 AND id=$2",
        &[&org, &id],
    )
    .await
    .map_err(failure)?;
    tx.commit().await.map_err(|_| {
        error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Deletion could not be confirmed. Refresh before retrying.",
        )
    })?;
    Ok(Json(json!({"deleted":true})))
}
