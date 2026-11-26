//! Observe only slots assigned to this organization and connection.
use crate::{AppState, organization_user};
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
) -> Result<Json<Value>, StatusCode> {
    organization_user(&org, &headers)?;
    let row = state
        .database
        .query_opt(
            "SELECT dsn FROM connections WHERE organization_id=$1 AND id=$2",
            &[&org, &id],
        )
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
        .ok_or(StatusCode::NOT_FOUND)?;
    let dsn: String = row.get(0);
    let assigned=state.database.query("SELECT id,name,operational->>'slot_name' FROM maintained_queries WHERE organization_id=$1 AND connection_id=$2 AND operational->>'slot_name' IS NOT NULL ORDER BY id",&[&org,&id]).await.map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let names = assigned
        .iter()
        .map(|row| row.get::<_, String>(2))
        .collect::<Vec<_>>();
    if names.is_empty() {
        return Ok(Json(json!({"available":true,"slots":[]})));
    }
    match tokio::time::timeout(Duration::from_secs(4), observe(&dsn, &names)).await {
        Ok(Ok(mut slots)) => {
            for slot in &mut slots {
                if let Some(query) = assigned
                    .iter()
                    .find(|row| slot["name"].as_str() == Some(row.get::<_, &str>(2)))
                {
                    slot["query_id"] = json!(query.get::<_, i64>(0));
                    slot["query_name"] = json!(query.get::<_, String>(1));
                }
            }
            Ok(Json(json!({"available":true,"slots":slots})))
        }
        _ => Ok(Json(json!({"available":false,"slots":[]}))),
    }
}

async fn observe(dsn: &str, names: &[String]) -> anyhow::Result<Vec<Value>> {
    let (client, driver) = tokio_postgres::connect(dsn, NoTls).await?;
    let operation = async {
        client
            .batch_execute(
                "BEGIN READ ONLY; SET LOCAL statement_timeout='2s'; SET LOCAL lock_timeout='500ms'",
            )
            .await?;
        let rows=client.query("SELECT jsonb_build_object('name',wanted.name,'exists',s.slot_name IS NOT NULL,'active',s.active,'restart_lsn',s.restart_lsn::text,'confirmed_flush_lsn',s.confirmed_flush_lsn::text,'wal_status',s.wal_status,'invalidation_reason',s.invalidation_reason,'retained_wal_bytes',pg_wal_lsn_diff(pg_current_wal_lsn(),s.restart_lsn)::text,'observed_at',clock_timestamp()) FROM unnest($1::text[]) AS wanted(name) LEFT JOIN pg_catalog.pg_replication_slots s ON s.slot_name=wanted.name AND s.database=current_database() ORDER BY wanted.name",&[&names]).await?;
        let values = rows
            .iter()
            .map(|row| row.try_get(0))
            .collect::<Result<Vec<Value>, _>>()?;
        client.batch_execute("COMMIT").await?;
        Ok::<_, anyhow::Error>(values)
    };
    tokio::select! {
        result=operation => result,
        result=driver => {result?;anyhow::bail!("Source connection closed");}
    }
}
