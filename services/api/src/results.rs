//! Read published result snapshots; customer SQL is never executed for previews.
use crate::{
    AppState, execution, organization_user,
    queries::{ApiError, error},
};
use axum::{
    Json,
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
};
use serde_json::{Value, json};
use std::time::Duration;
use tokio_postgres::Client;

#[derive(Clone, Copy)]
enum View {
    Sample,
    Count,
}

pub async fn get(
    State(state): State<AppState>,
    Path((org, id)): Path<(String, i64)>,
    headers: HeaderMap,
) -> Result<Json<Value>, ApiError> {
    respond(&state, &org, id, &headers, View::Sample).await
}

pub async fn output(
    State(state): State<AppState>,
    Path((org, id)): Path<(String, i64)>,
    headers: HeaderMap,
) -> Result<Json<Value>, ApiError> {
    organization_user(&org, &headers).map_err(|s| error(s, "Organization access denied."))?;
    let row = state.database.query_opt(&format!("SELECT output_count,generation,{} FROM maintained_queries WHERE organization_id=$1 AND id=$2", crate::output_counts::AGE), &[&org,&id]).await
        .map_err(|_| error(StatusCode::INTERNAL_SERVER_ERROR,"Could not load output count."))?
        .ok_or_else(|| error(StatusCode::NOT_FOUND,"Query not found."))?;
    Ok(Json(crate::output_counts::summary(&row)))
}

async fn respond(
    state: &AppState,
    org: &str,
    id: i64,
    headers: &HeaderMap,
    view: View,
) -> Result<Json<Value>, ApiError> {
    organization_user(org, headers).map_err(|s| error(s, "Organization access denied."))?;
    let row=state.database.query_opt("SELECT c.credential,c.organization_id AS credential_org,c.id AS credential_id,q.state,q.operational->>'end_lsn' AS end_lsn FROM maintained_queries q JOIN connections c ON c.id=q.connection_id AND c.organization_id=q.organization_id WHERE q.organization_id=$1 AND q.id=$2", &[&org,&id]).await
        .map_err(|_| error(StatusCode::INTERNAL_SERVER_ERROR,"Could not load query."))?.ok_or_else(|| error(StatusCode::NOT_FOUND,"Query not found."))?;
    let status: String = row.get("state");
    if status != "running" && row.get::<_, Option<String>>("end_lsn").is_none() {
        return Ok(Json(
            json!({"ready":false,"rows":[],"columns":[],"has_more":false,"row_count":null,"measured_at":null,"end_lsn":null}),
        ));
    }
    let dsn = crate::credentials::source(&row).map_err(|_| {
        error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Stored credentials are unavailable.",
        )
    })?;
    match tokio::time::timeout(Duration::from_secs(5), read(&dsn, id, view)).await {
        Ok(Ok(value)) => Ok(Json(value)),
        _ => Err(error(
            StatusCode::BAD_GATEWAY,
            "This result snapshot is temporarily unavailable. The last committed result remains in PostgreSQL.",
        )),
    }
}

pub async fn count_snapshot(dsn: &str, id: i64) -> anyhow::Result<Value> {
    tokio::time::timeout(Duration::from_secs(5), read(dsn, id, View::Count)).await?
}

async fn read(dsn: &str, id: i64, view: View) -> anyhow::Result<Value> {
    let client = crate::execution::connect(dsn).await?;
    let operation = async {
        client.batch_execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY; SET LOCAL statement_timeout='3s'; SET LOCAL lock_timeout='1s'").await?;
        let schema = execution::catalog(id);
        let table = format!("{schema}.results");
        let mut result = match view {
            View::Sample => sample(&client, &table).await?,
            View::Count => {
                let count: String = client
                    .query_one(&format!("SELECT count(*)::text FROM {table}"), &[])
                    .await?
                    .try_get(0)?;
                json!({"ready":true,"row_count":count})
            }
        };
        // Count/sample and source position share one MVCC snapshot. This position
        // is independent of the worker's asynchronously copied health observation.
        let row=client.query_one(&format!("SELECT (to_jsonb(transaction_timestamp())#>>'{{}}'),end_lsn::text,to_jsonb(p)->'output_key' FROM {schema}.pgderive_progress p WHERE sink_table='results'"),&[]).await?;
        result["measured_at"] = json!(row.try_get::<_, String>(0)?);
        result["end_lsn"] = json!(row.try_get::<_, String>(1)?);
        if matches!(view, View::Sample) {
            result["proven_key"] = row.try_get::<_, Option<Value>>(2)?.unwrap_or(Value::Null);
        }
        client.batch_execute("COMMIT").await?;
        Ok(result)
    };
    operation.await
}

async fn sample(client: &Client, table: &str) -> anyhow::Result<Value> {
    let columns = client
        .prepare(&format!("SELECT * FROM {table} LIMIT 0"))
        .await?
        .columns()
        .iter()
        .map(|c| json!({"name":c.name(),"type":c.type_().name()}))
        .collect::<Vec<_>>();
    let mut rows=client.query(&format!("SELECT (SELECT jsonb_object_agg(key, value #>> '{{}}') FROM jsonb_each(to_jsonb(r))) FROM (SELECT * FROM {table} LIMIT 101) r"),&[]).await?.iter()
        .map(|r| r.try_get::<_,Value>(0)).collect::<Result<Vec<_>,_>>()?;
    let has_more = rows.len() > 100;
    rows.truncate(100);
    Ok(json!({"ready":true,"columns":columns,"rows":rows,"has_more":has_more}))
}
