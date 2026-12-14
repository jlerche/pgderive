//! Bounded, read-only setup observations. Query activation remains authoritative.
use serde_json::{Value, json};
use std::time::Duration;
use tokio_postgres::Client;

pub struct Probe {
    pub reachable: bool,
    pub diagnostics: Option<Value>,
}

pub async fn probe_saved(dsn: &str) -> Probe {
    match crate::execution::settings(dsn) {
        Ok(postgres) => probe(&postgres).await,
        Err(_) => Probe {
            reachable: false,
            diagnostics: None,
        },
    }
}

pub async fn probe(postgres: &pgderive::Postgres) -> Probe {
    // A later metadata failure or cancellation must not undo a successful SELECT 1.
    let mut reachable = false;
    let diagnostics = tokio::time::timeout(Duration::from_secs(6), async {
        let client = postgres.connect().await?;
        let operation = async {
            client.simple_query("SELECT 1").await?;
            reachable = true;
            let details = tokio::time::timeout(Duration::from_secs(2), inspect(&client))
                .await
                .ok()
                .and_then(Result::ok);
            Ok::<_, anyhow::Error>(details)
        };
        operation.await
    })
    .await
    .ok()
    .and_then(Result::ok)
    .flatten();
    Probe {
        reachable,
        diagnostics,
    }
}

async fn inspect(client: &Client) -> Result<Value, tokio_postgres::Error> {
    client
        .batch_execute(
            "BEGIN READ ONLY; SET LOCAL statement_timeout='1s'; SET LOCAL lock_timeout='500ms'",
        )
        .await?;
    let row=client.query_one("SELECT jsonb_build_object('postgres_version',current_setting('server_version'),'wal_level',current_setting('wal_level'),'max_slot_wal_keep_size',current_setting('max_slot_wal_keep_size'),'direct_replication_role',(SELECT rolreplication OR rolsuper FROM pg_roles WHERE rolname=current_user),'can_create_schema',has_database_privilege(current_database(),'CREATE'),'can_inspect_identity',COALESCE(has_function_privilege(to_regprocedure('pg_catalog.pg_control_system()'),'EXECUTE'),false) AND COALESCE(has_function_privilege(to_regprocedure('pg_catalog.pg_control_checkpoint()'),'EXECUTE'),false))",&[]).await?;
    let mut value: Value = row.try_get(0)?;
    value["publications"] = json!(publications(client).await?);
    client.batch_execute("COMMIT").await?;
    Ok(value)
}

pub async fn publications(client: &Client) -> Result<Vec<String>, tokio_postgres::Error> {
    Ok(client
        .query(
            "SELECT pubname FROM pg_catalog.pg_publication ORDER BY pubname",
            &[],
        )
        .await?
        .iter()
        .map(|row| row.get(0))
        .collect())
}
