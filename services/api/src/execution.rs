//! Translate control-plane records into the engine's existing worker contract.
use anyhow::{Context, Result};
use serde_json::{Value, json};

pub fn settings(dsn: &str) -> Result<pgderive::Postgres> {
    pgderive::Postgres::from_url(dsn, std::env::var_os("PGDERIVE_PG_CA_FILE").map(Into::into))
}
pub async fn connect(dsn: &str) -> Result<pgderive::SqlConnection> {
    settings(dsn)?.connect().await
}
fn postgres(dsn: &str) -> Result<Value> {
    Ok(serde_json::to_value(settings(dsn)?)?)
}

pub fn catalog(id: i64) -> String {
    format!("pgderive_query_{id}")
}

pub fn config(row: &tokio_postgres::Row, metadata_dsn: &str) -> Result<pgderive::Config> {
    let id: i64 = row.get("id");
    let connection: i64 = row.get("connection_id");
    let dsn = crate::credentials::source(row)?;
    let org: String = row.get("organization_id");
    let sql: String = if row.get::<_, &str>("operation") == "rebuild" {
        row.get::<_, Option<Value>>("pending_definition")
            .context("missing rebuild definition")?["sql"]
            .as_str()
            .context("missing replacement SQL")?
            .to_owned()
    } else {
        row.get("sql_text")
    };
    let publication: String = row.get("publication");
    Ok(serde_json::from_value(json!({
        "postgres":postgres(&dsn)?,
        "replication":{"slot":format!("pgderive_q_{id}"),"publication":publication},
        "tenant_storage":{"postgres":postgres(metadata_dsn)?,"schema":format!("pgderive_storage_{connection}"),"object_prefix":format!("connection_{connection}")},
        "object_store":{"endpoint":std::env::var("PGDERIVE_OBJECT_ENDPOINT")?,
            "bucket":std::env::var("PGDERIVE_OBJECT_BUCKET")?,
            "credentials_file":std::env::var("PGDERIVE_OBJECT_CREDENTIALS")?},
        "worker":{"tenant_id":org,"catalog_schema":catalog(id),"query_id":format!("query_{id}"),
            "sink_table":"results","object_prefix":format!("query_{id}"),"block_rows":4096,
            "maintenance_ticks":0,"retry_attempts":4,"retry_delay_ms":250,"max_transactions":0,
            "health":{"retained_wal_alert_bytes":crate::observations::WAL_WARNING_BYTES,"backlog_alert_bytes":crate::observations::WAL_WARNING_BYTES},"query":{"sql":sql}}
    }))?)
}

pub const LOAD: &str = "SELECT q.*, c.credential,c.organization_id AS credential_org,c.id AS credential_id FROM maintained_queries q JOIN connections c
    ON c.id=q.connection_id AND c.organization_id=q.organization_id WHERE q.id=$1";
