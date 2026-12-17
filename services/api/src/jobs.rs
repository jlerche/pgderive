//! Local data-plane supervisor. Each engine process owns one durable query.
use crate::execution;
use anyhow::{Context, Result};
use std::{collections::BTreeMap, process::Stdio, time::Duration};
use tokio::io::AsyncReadExt as _;
use tokio::{
    process::{Child, Command},
    time::sleep,
};

fn worker_poll_interval() -> Result<Duration> {
    let millis = crate::cadence::milliseconds("PGDERIVE_WORKER_POLL_INTERVAL_MS", 1_000)?;
    Ok(Duration::from_millis(u64::from(millis)))
}

struct Managed {
    process: Child,
    generation: i64,
    replaced: bool,
}

fn spawn_query(id: i64, generation: i64) -> Option<Child> {
    std::env::current_exe()
        .and_then(|exe| {
            Command::new(exe)
                .arg("query")
                .arg(id.to_string())
                .arg(generation.to_string())
                .stdin(Stdio::piped())
                .kill_on_drop(true)
                .spawn()
        })
        .inspect_err(|error| eprintln!("Failed to start query {id}: {error}"))
        .ok()
}

async fn mark_stopped(database: &tokio_postgres::Client, id: i64, generation: i64) -> Result<()> {
    database
        .execute(
            "UPDATE maintained_queries SET state='failed',
            error=COALESCE(error,'The query worker stopped. Retry after checking source access.'),
            error_diagnostic=COALESCE(error_diagnostic,$3)
         WHERE id=$1 AND generation=$2 AND (desired_state='running' OR operation<>'run')",
            &[
                &id,
                &generation,
                &serde_json::to_value(crate::query_errors::stopped())?,
            ],
        )
        .await?;
    Ok(())
}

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
    for attempt in 0..30 {
        let ready: bool = database
            .query_one(
                "SELECT pg_catalog.to_regclass(pg_catalog.quote_ident(current_schema()) || '.maintained_queries') IS NOT NULL",
                &[],
            )
            .await?
            .get(0);
        if ready {
            crate::queries::validate_schema(&database).await?;
            break;
        }
        anyhow::ensure!(attempt < 29, "API schema did not become ready");
        sleep(Duration::from_secs(1)).await;
    }
    let interval = worker_poll_interval()?;
    let mut children: BTreeMap<i64, Managed> = BTreeMap::new();
    tokio::select! {
        signal = tokio::signal::ctrl_c() => signal?,
        result = reconcile(&database, dsn, interval, &mut children) => return result,
    }
    drain(children).await
}

async fn reconcile(
    database: &tokio_postgres::Client,
    dsn: &str,
    interval: Duration,
    children: &mut BTreeMap<i64, Managed>,
) -> Result<()> {
    let limit = match std::env::var("PGDERIVE_WORKER_MAX_QUERIES") {
        Ok(value) => value
            .parse::<std::num::NonZeroUsize>()
            .context("invalid PGDERIVE_WORKER_MAX_QUERIES")?
            .get(),
        Err(std::env::VarError::NotPresent) => 6,
        Err(error) => return Err(error.into()),
    };
    let mut memory = pgderive::worker::MemoryPressure::default();
    loop {
        sleep(interval).await;
        let mut admit = memory.allows_start();
        reap(database, children, &mut admit).await?;
        let rows=database.query("SELECT id,generation,desired_state,operation FROM maintained_queries WHERE (desired_state='running' AND state<>'failed') OR state='pausing' OR (operation<>'run' AND state<>'failed') ORDER BY id",&[]).await?;
        for row in rows {
            let id: i64 = row.get("id");
            let generation: i64 = row.get("generation");
            let paused = row.get::<_, &str>("desired_state") == "paused";
            if let Some(managed) = children.get_mut(&id) {
                if paused || generation != managed.generation {
                    drop(managed.process.stdin.take());
                }
                continue;
            }
            let pause = paused && row.get::<_, &str>("operation") == "run";
            // A stopped query may need its slot removed even when all running
            // positions are occupied. Allow one temporary deletion process.
            let deleting = row.get::<_, &str>("operation") == "delete";
            if !pause && (!admit || children.len() >= limit.saturating_add(usize::from(deleting))) {
                continue;
            }
            // Negative IDs claim supervision. The child independently fences
            // execution with the positive ID until its control session ends.
            if !database
                .query_one("SELECT pg_try_advisory_lock($1)", &[&-id])
                .await?
                .get::<_, bool>(0)
            {
                continue;
            }
            if pause {
                confirm_pause(database, dsn, id, generation).await?;
                release(database, id).await?;
                continue;
            }
            let Some(process) = spawn_query(id, generation) else {
                mark_stopped(database, id, generation).await?;
                release(database, id).await?;
                continue;
            };
            admit = false;
            children.insert(
                id,
                Managed {
                    process,
                    generation,
                    replaced: false,
                },
            );
        }
    }
}

async fn release(database: &tokio_postgres::Client, id: i64) -> Result<()> {
    let unlocked: bool = database
        .query_one("SELECT pg_advisory_unlock($1)", &[&-id])
        .await?
        .get(0);
    anyhow::ensure!(unlocked, "missing supervision claim for query {id}");
    Ok(())
}

async fn reap(
    database: &tokio_postgres::Client,
    children: &mut BTreeMap<i64, Managed>,
    admit: &mut bool,
) -> Result<()> {
    let mut completed = Vec::new();
    for (id, managed) in children.iter_mut() {
        let Some(status) = managed.process.try_wait()? else {
            continue;
        };
        // Only replace a signal-killed running query. Engine failures already
        // have their own retry policy and persist a diagnostic before exit.
        let replace =
            status.code().is_none() && !managed.replaced && managed.process.stdin.is_some();
        if replace && !*admit {
            // try_wait retains the exit status. Keep the claim and retry budget.
            continue;
        }
        if replace
            && database
                .execute(
                    "UPDATE maintained_queries SET state='restarting'
                         WHERE id=$1 AND generation=$2 AND operation='run'
                           AND desired_state='running' AND state='running'",
                    &[id, &managed.generation],
                )
                .await?
                == 1
            && let Some(process) = spawn_query(*id, managed.generation)
        {
            eprintln!("Replacing query {id} after {status}");
            *admit = false;
            managed.process = process;
            managed.replaced = true;
            continue;
        }
        completed.push((*id, managed.generation, status.success()));
    }
    for (id, generation, success) in completed {
        children.remove(&id);
        if !success {
            mark_stopped(database, id, generation).await?;
        }
        release(database, id).await?;
    }
    Ok(())
}

async fn drain(mut children: BTreeMap<i64, Managed>) -> Result<()> {
    // Signal all engines first so their publication drains run concurrently.
    for child in children.values_mut() {
        drop(child.process.stdin.take());
    }
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    let mut failed = Vec::new();
    for (id, child) in &mut children {
        let status = tokio::time::timeout_at(deadline, child.process.wait())
            .await
            .with_context(|| format!("query {id} exceeded supervisor shutdown deadline"))?;
        if !status.is_ok_and(|exit| exit.success()) {
            failed.push(*id);
        }
    }
    anyhow::ensure!(
        failed.is_empty(),
        "query workers failed during shutdown: {failed:?}"
    );
    Ok(())
}

pub async fn run(dsn: &str, id: i64, generation: i64) -> Result<()> {
    let database = execution::connect(dsn).await?;
    // The previous child may have exited just before PostgreSQL processed
    // its disconnect. Keep this replacement and its retry budget while waiting.
    tokio::time::timeout(
        Duration::from_secs(15),
        database.query_one("SELECT pg_advisory_lock($1)", &[&id]),
    )
    .await
    .context("previous query owner did not release its execution lock")??;
    let Some(row) = database.query_opt(execution::LOAD, &[&id]).await? else {
        return Ok(());
    };
    if row.get::<_, &str>("state") == "failed"
        || row.get::<_, i64>("generation") != generation
        || (row.get::<_, String>("desired_state") != "running"
            && row.get::<_, String>("operation") == "run")
    {
        return Ok(());
    }
    let result = run_owned(&database, &row, dsn, generation).await;
    if let Err(error) = &result {
        eprintln!("Query {id} failed: {error:#}");
        // Engine errors can contain endpoint internals. Keep those in operator logs.
        let diagnostic = crate::query_errors::classify(error, false);
        database.execute("UPDATE maintained_queries SET state='failed',error=$3,error_diagnostic=$4 WHERE id=$1 AND generation=$2 AND (desired_state='running' OR operation<>'run')", &[&id,&generation,&diagnostic.message,&serde_json::to_value(&diagnostic)?]).await?;
    }
    result
}

async fn run_owned(
    database: &tokio_postgres::Client,
    row: &tokio_postgres::Row,
    dsn: &str,
    generation: i64,
) -> Result<()> {
    let id: i64 = row.get("id");
    let source_dsn = crate::credentials::source(row)?;
    let config = execution::config(row, dsn)?;
    if row.get::<_, &str>("operation") == "delete" {
        let result = pgderive::worker::drop_query(&config).await?;
        anyhow::ensure!(
            result["collection_passes_complete"] == true,
            "cleanup incomplete, retry deletion"
        );
        drop(config);
        database.execute("DELETE FROM maintained_queries WHERE id=$1 AND generation=$2 AND operation='delete'", &[&id,&generation]).await?;
        return Ok(());
    }
    let source = execution::connect(&source_dsn).await?;
    source
        .batch_execute(&format!(
            "CREATE SCHEMA IF NOT EXISTS {}",
            execution::catalog(id)
        ))
        .await
        .context("creating the query's destination schema")?;
    drop(source);
    if row.get::<_, &str>("operation") == "rebuild" {
        let definition: serde_json::Value = row.try_get("pending_definition")?;
        let request = definition["request"]
            .as_i64()
            .context("missing rebuild request")?;
        let observation =
            crate::observations::summary(&pgderive::worker::rebuild(&config, Some(request)).await?);
        let updated=database.execute("UPDATE maintained_queries SET name=pending_definition->>'name',sql_text=pending_definition->>'sql',pending_definition=NULL,operation='run',state='provisioning',operational=$3,observed_at=clock_timestamp() WHERE id=$1 AND generation=$2 AND operation='rebuild'", &[&id,&generation,&observation]).await?;
        if updated == 0 {
            drop(config);
            return Ok(());
        }
    }
    maintain(database, id, generation, &config).await
}

async fn maintain(
    database: &tokio_postgres::Client,
    id: i64,
    generation: i64,
    config: &pgderive::Config,
) -> Result<()> {
    let updated = database
        .execute(
            "UPDATE maintained_queries SET state='provisioning',error=NULL,error_diagnostic=NULL WHERE id=$1 AND generation=$2 AND desired_state='running'",
            &[&id,&generation],
        )
        .await?;
    if updated == 0 {
        return Ok(());
    }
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
    let interval = worker_poll_interval()?;
    loop {
        tokio::select! {
            result = &mut engine => return result,
            () = sleep(interval) => {
                // Losing the control connection fences this process rather than allowing
                // an unobserved worker to continue after its supervisor lease is lost.
                database.execute("UPDATE maintained_queries SET heartbeat=now() WHERE id=$1 AND generation=$2", &[&id,&generation]).await?;
                let status = tokio::time::timeout(Duration::from_secs(3), pgderive::worker::status(config)).await;
                match status {
                    Ok(Ok(status)) => {
                        let running = status["state"] == "activated"
                            && status["worker_attempt"]["owner_live"] == true
                            && status["worker_attempt"]["diagnostics"]["phase"] == "running";
                        let observed = if running { "running" } else { "provisioning" };
                        let observation = crate::observations::summary(&status);
                        database.execute(crate::observations::RECORD_RUNNING, &[&id,&observed,&observation,&generation]).await?;
                    }
                    _ => {
                        database.execute("UPDATE maintained_queries SET state='provisioning',heartbeat=now() WHERE id=$1 AND generation=$2 AND desired_state='running'", &[&id,&generation]).await?;
                    }
                }
            }
        }
    }
}

async fn confirm_pause(
    database: &tokio_postgres::Client,
    dsn: &str,
    id: i64,
    generation: i64,
) -> Result<()> {
    let Some(row) = database.query_opt(execution::LOAD, &[&id]).await? else {
        return Ok(());
    };
    if row.get::<_, i64>("generation") != generation
        || row.get::<_, &str>("desired_state") != "paused"
    {
        return Ok(());
    }
    let config = execution::config(&row, dsn)?;
    let observed = tokio::time::timeout(Duration::from_secs(3), async {
        if pgderive::worker::is_active(&config).await? {
            return Ok::<_, anyhow::Error>(None);
        }
        let status = pgderive::worker::status(&config).await?;
        if status["health"]["observation"]["slot"]["active"] == true {
            return Ok(None);
        }
        Ok(Some(crate::observations::summary(&status)))
    })
    .await;
    if let Ok(Ok(Some(snapshot))) = observed {
        database.execute("UPDATE maintained_queries SET state='paused',error=NULL,error_diagnostic=NULL,operational=$3,observed_at=clock_timestamp() WHERE id=$1 AND generation=$2 AND desired_state='paused'",&[&id,&generation,&snapshot]).await?;
    }
    Ok(())
}
