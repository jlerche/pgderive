//! Local data-plane supervisor. Each engine process owns one durable query.
use crate::execution;
use anyhow::{Context, Result};
use std::{collections::BTreeMap, process::Stdio, time::Duration};
use tokio::io::AsyncReadExt as _;
use tokio::{
    process::{Child, Command},
    time::sleep,
};

pub async fn supervise(dsn: &str) -> Result<()> {
    if let Ok(template) = std::env::var("PGDERIVE_LOCAL_OBJECT_CREDENTIALS") {
        use std::os::unix::fs::OpenOptionsExt as _;
        let path = std::env::var("PGDERIVE_OBJECT_CREDENTIALS")?;
        let mut target = std::fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o600)
            .open(path)?;
        std::io::copy(&mut std::fs::File::open(template)?, &mut target)?;
    }
    let database = execution::connect(dsn).await?;
    let locked: bool = database
        .query_one("SELECT pg_try_advisory_lock(-758274120::bigint)", &[])
        .await?
        .get(0);
    anyhow::ensure!(locked, "Another query supervisor is already running");
    for attempt in 0..30 {
        let ready: bool = database
            .query_one("SELECT count(*)=3 FROM information_schema.columns WHERE table_schema=current_schema() AND table_name='maintained_queries' AND column_name IN ('operational','observed_at','created_by')", &[])
            .await?
            .get(0);
        if ready {
            break;
        }
        anyhow::ensure!(attempt < 29, "API schema did not become ready");
        sleep(Duration::from_secs(1)).await;
    }
    let mut children: BTreeMap<i64, Child> = BTreeMap::new();
    loop {
        tokio::select! {
            () = sleep(Duration::from_secs(1)) => {},
            signal = tokio::signal::ctrl_c() => { signal?; break; }
        }
        let mut completed = Vec::new();
        for (id, child) in &mut children {
            if child.try_wait()?.is_some() {
                completed.push(*id);
            }
        }
        for id in completed {
            children.remove(&id);
            database.execute("UPDATE maintained_queries SET state='failed',error=COALESCE(error,'The query worker stopped. Check worker logs before restarting.') WHERE id=$1", &[&id]).await?;
        }
        let rows = database.query("SELECT id FROM maintained_queries WHERE state IN ('provisioning','running') ORDER BY id", &[]).await?;
        for row in rows {
            let id: i64 = row.get(0);
            if children.contains_key(&id) {
                continue;
            }
            let child = Command::new(std::env::current_exe()?)
                .arg("query")
                .arg(id.to_string())
                .stdin(Stdio::piped())
                .kill_on_drop(true)
                .spawn()?;
            children.insert(id, child);
        }
    }
    // Let engines drain committed publication before process exit.
    for child in children.values_mut() {
        drop(child.stdin.take());
    }
    for child in children.values_mut() {
        let _ = tokio::time::timeout(Duration::from_secs(15), child.wait()).await;
    }
    Ok(())
}

pub async fn run(dsn: &str, id: i64) -> Result<()> {
    let database = execution::connect(dsn).await?;
    let locked: bool = database
        .query_one("SELECT pg_try_advisory_lock($1)", &[&id])
        .await?
        .get(0);
    if !locked {
        return Ok(());
    }
    let row = database.query_one(execution::LOAD, &[&id]).await?;
    let result = run_owned(&database, &row, dsn).await;
    if let Err(error) = &result {
        eprintln!("Query {id} failed: {error:#}");
        // Engine errors can contain endpoint internals. Keep those in operator logs.
        database.execute("UPDATE maintained_queries SET state='failed',error='Could not start or maintain this query. Check source permissions, replication settings, and worker logs.' WHERE id=$1", &[&id]).await?;
    }
    result
}

async fn run_owned(
    database: &tokio_postgres::Client,
    row: &tokio_postgres::Row,
    dsn: &str,
) -> Result<()> {
    let id: i64 = row.get("id");
    let source_dsn: String = row.get("dsn");
    let connection: i64 = row.get("connection_id");
    let source = execution::connect(&source_dsn).await?;
    source
        .batch_execute(&format!(
            "CREATE SCHEMA IF NOT EXISTS {}",
            execution::catalog(id)
        ))
        .await
        .context("creating the query's destination schema")?;
    database
        .batch_execute(&format!(
            "CREATE SCHEMA IF NOT EXISTS pgderive_storage_{connection}"
        ))
        .await?;
    maintain(database, id, &execution::config(row, dsn)?).await
}

async fn maintain(
    database: &tokio_postgres::Client,
    id: i64,
    config: &pgderive::Config,
) -> Result<()> {
    database
        .execute(
            "UPDATE maintained_queries SET state='provisioning',error=NULL WHERE id=$1",
            &[&id],
        )
        .await?;
    let shutdown = async {
        let mut byte = [0];
        let received = tokio::io::stdin().read(&mut byte).await?;
        if received != 0 {
            return Err(std::io::Error::other("unexpected worker control message"));
        }
        Ok(())
    };
    let engine = pgderive::worker::run_many_until(
        vec![config.clone()],
        pgderive::worker::ProcessLimits::default(),
        shutdown,
    );
    tokio::pin!(engine);
    loop {
        tokio::select! {
            result = &mut engine => return result,
            () = sleep(Duration::from_secs(1)) => {
                // Losing the control connection fences this process rather than allowing
                // an unobserved worker to continue after its supervisor lease is lost.
                database.execute("UPDATE maintained_queries SET heartbeat=now() WHERE id=$1", &[&id]).await?;
                let status = tokio::time::timeout(Duration::from_secs(3), pgderive::worker::status(config)).await;
                match status {
                    Ok(Ok(status)) => {
                        let running = status["state"] == "activated"
                            && status["worker_attempt"]["owner_live"] == true
                            && status["worker_attempt"]["diagnostics"]["phase"] == "running";
                        let observed = if running { "running" } else { "provisioning" };
                        let observation = crate::observations::summary(&status);
                        database.execute("UPDATE maintained_queries SET state=$2,error=NULL,heartbeat=now(),operational=$3,observed_at=clock_timestamp() WHERE id=$1", &[&id,&observed,&observation]).await?;
                    }
                    _ => {
                        database.execute("UPDATE maintained_queries SET state='provisioning',heartbeat=now() WHERE id=$1", &[&id]).await?;
                    }
                }
            }
        }
    }
}
