//! Read only the engine's published result table, never execute user SQL here.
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
use tokio_postgres::NoTls;

pub async fn get(
    State(state): State<AppState>,
    Path((org, id)): Path<(String, i64)>,
    headers: HeaderMap,
) -> Result<Json<Value>, ApiError> {
    organization_user(&org, &headers).map_err(|s| error(s, "Organization access denied."))?;
    let row=state.database.query_opt("SELECT c.dsn,q.state FROM maintained_queries q JOIN connections c ON c.id=q.connection_id AND c.organization_id=q.organization_id WHERE q.organization_id=$1 AND q.id=$2", &[&org,&id]).await
        .map_err(|_| error(StatusCode::INTERNAL_SERVER_ERROR,"Could not load query."))?.ok_or_else(|| error(StatusCode::NOT_FOUND,"Query not found."))?;
    let status: String = row.get(1);
    if status != "running" {
        return Ok(Json(
            json!({"ready":false,"rows":[],"columns":[],"has_more":false}),
        ));
    }
    let dsn: String = row.get(0);
    let result = tokio::time::timeout(Duration::from_secs(5), read(&dsn, id)).await;
    match result {
        Ok(Ok(value)) => Ok(Json(value)),
        _ => Err(error(
            StatusCode::BAD_GATEWAY,
            "Results are temporarily unavailable. The last committed result remains in PostgreSQL.",
        )),
    }
}
async fn read(dsn: &str, id: i64) -> anyhow::Result<Value> {
    let (client, driver) = tokio_postgres::connect(dsn, NoTls).await?;
    let operation = async {
        client
            .batch_execute(
                "BEGIN READ ONLY; SET LOCAL statement_timeout='3s'; SET LOCAL lock_timeout='1s'",
            )
            .await?;
        let table = format!("{}.results", execution::catalog(id));
        let columns = client
            .prepare(&format!("SELECT * FROM {table} LIMIT 0"))
            .await?
            .columns()
            .iter()
            .map(|c| json!({"name":c.name(),"type":c.type_().name()}))
            .collect::<Vec<_>>();
        let mut rows = client
            .query(
                &format!("SELECT (SELECT jsonb_object_agg(key, value #>> '{{}}') FROM jsonb_each(to_jsonb(r))) FROM (SELECT * FROM {table} LIMIT 101) r"),
                &[],
            )
            .await?
            .iter()
            .map(|r| r.try_get::<_, Value>(0))
            .collect::<Result<Vec<_>, _>>()?;
        let has_more = rows.len() > 100;
        rows.truncate(100);
        client.batch_execute("COMMIT").await?;
        Ok(json!({"ready":true,"columns":columns,"rows":rows,"has_more":has_more}))
    };
    tokio::select! {
        result=operation => result,
        result=driver => {result?; anyhow::bail!("Source connection closed");}
    }
}
