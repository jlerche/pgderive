//! Translate control-plane records into the engine's existing worker contract.
use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use tokio_postgres::{NoTls, config::Host};

pub async fn connect(dsn: &str) -> Result<tokio_postgres::Client> {
    let mut config: tokio_postgres::Config = dsn.parse()?;
    config.connect_timeout(std::time::Duration::from_secs(5));
    let (client, driver) = config.connect(NoTls).await?;
    tokio::spawn(async move {
        let _ = driver.await;
    });
    Ok(client)
}

fn postgres(dsn: &str) -> Result<Value> {
    let config: tokio_postgres::Config = dsn.parse()?;
    let [Host::Tcp(host)] = config.get_hosts() else {
        anyhow::bail!("A TCP PostgreSQL connection is required");
    };
    ensure!(
        config.get_ssl_mode() != tokio_postgres::config::SslMode::Require,
        "TLS connections are not supported by the local worker yet"
    );
    Ok(
        json!({"host":host, "port":config.get_ports().first().copied().unwrap_or(5432),
        "database":config.get_dbname().context("Database is required")?,
        "user":config.get_user().context("User is required")?,
        "password":std::str::from_utf8(config.get_password().unwrap_or_default())?, "tls":"disable"}),
    )
}

pub fn catalog(id: i64) -> String {
    format!("pgderive_query_{id}")
}

pub fn config(row: &tokio_postgres::Row, metadata_dsn: &str) -> Result<pgderive::Config> {
    let id: i64 = row.get("id");
    let connection: i64 = row.get("connection_id");
    let dsn: String = row.get("dsn");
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
            "checkpoint_interval_ms":1000,"query":{"sql":sql}}
    }))?)
}

pub const LOAD: &str = "SELECT q.*, c.dsn FROM maintained_queries q JOIN connections c
    ON c.id=q.connection_id AND c.organization_id=q.organization_id WHERE q.id=$1";
