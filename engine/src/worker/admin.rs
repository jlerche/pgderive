//! Operator-facing query inspection, separate from durable worker startup.
use super::{program, sql::Session};
use crate::{
    Config,
    source::{Contract, Identity},
};
use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};

/// Create a new query or explicitly restart its existing registration.
/// Ownership spans the precondition check and startup, preventing adoption races.
///
/// # Errors
/// Rejects occupied creation, missing restart, incompatible state or worker failures.
pub async fn start(mut config: Config, restart: bool) -> Result<()> {
    let runtime = super::resources::install(
        std::slice::from_mut(&mut config),
        &super::ProcessLimits::default(),
    )?;
    let result = Box::pin(start_owned(config, restart)).await;
    crate::outcome::combine(result, runtime.close().await, "tenant uploader shutdown")
}
async fn start_owned(config: Config, restart: bool) -> Result<()> {
    config.validate()?;
    let shutdown = super::shutdown::listen().context("installing worker shutdown handlers")?;
    let settings = config.worker.clone().context("configuration requires a worker section")?;
    let mut session = Session::connect(&config).await?;
    session.own(&settings.catalog_schema, &settings.query_id, &settings.tenant_id).await?;
    tokio::time::timeout(
        std::time::Duration::from_secs(settings.startup_timeout_secs),
        super::tenant::namespace(&config, &settings, &session),
    )
    .await
    .context("worker storage startup timed out")??;
    if !restart && super::lifecycle::recreate(&*session.client, &settings).await? {
        session =
            Box::pin(super::lifecycle::rebuild_owned(&config, &settings, session, true)).await?;
        return Box::pin(super::drive::run_initial(config, settings, Some(session), shutdown))
            .await;
    }
    let resolved = super::lifecycle::resolve(&*session.client, &config, &settings).await?;
    let table = format!("{}.pgderive_worker_registration", settings.catalog_schema);
    let exists: bool = session
        .client
        .query_one("SELECT pg_catalog.to_regclass($1) IS NOT NULL", &[&table])
        .await?
        .try_get(0)?;
    let registered = exists
        && session
            .client
            .query_opt(
                &format!("SELECT query_id FROM {table} WHERE query_id=$1"),
                &[&resolved.settings.query_id],
            )
            .await?
            .is_some();
    ensure!(
        registered == restart,
        "create requires an unregistered query; restart requires an existing registration"
    );
    drop(resolved);
    if !restart {
        let catalog = crate::catalog::Catalog::new(&settings.catalog_schema, &settings.query_id)?;
        catalog.install(&session.client).await?;
        // Establish this invocation's journal while ownership is uninterrupted.
        // Bootstrap retries may then resume this exact registration. An uncertain
        // journal COMMIT returns an error and requires explicit status/restart.
        super::registration::source(&mut session.client, &config, &settings).await?;
    }
    Box::pin(super::drive::run_initial(config, settings, Some(session), shutdown)).await
}

/// Resolve and describe a query against `PostgreSQL` without durable registration.
///
/// The plan identity uses the configured logical slot alias; creation binds an
/// independently journaled physical slot and therefore has its own identity.
///
/// # Errors
/// Returns configuration, catalog, unsupported SQL, type or connection failures.
pub async fn validate(config: &Config) -> Result<Value> {
    config.validate()?;
    let settings = config.worker.as_ref().context("configuration requires a worker section")?;
    let mut session = Session::connect(config).await?;
    crate::semantics::lease(&*session.client).await?;
    super::tenant::verify(&*session.client, &settings.catalog_schema, &settings.tenant_id).await?;
    super::lifecycle::require_public(&*session.client, settings).await?;
    let identity = Identity::inspect(config).await?;
    let tx = session
        .client
        .build_transaction()
        .isolation_level(tokio_postgres::IsolationLevel::RepeatableRead)
        .read_only(true)
        .start()
        .await?;
    tx.batch_execute("SET LOCAL TimeZone='UTC'; SET LOCAL DateStyle='ISO,MDY'").await?;
    let source =
        Contract::inspect(&tx, identity, &config.replication.publication, &config.replication.slot)
            .await?;
    let (compiled, columns) = settings.query.describe(&tx, &source).await?;
    compiled
        .sink(&source, &settings.sink_table, settings.sink_output, &settings.sink_key)?
        .validate()?;
    let plan = program::plan(&source, &compiled).context(super::QueryValidation)?;
    tx.commit().await?;
    Ok(json!({"version":1,"query_id":settings.query_id,"valid":true,
        "identity_scope":"configured-slot-alias","plan_identity":plan.identity(),
        "columns":columns,"source":source,"compiled":compiled}))
}

/// Compile and describe draft SQL using the worker's source and query contracts.
///
/// Inspects an existing publication in a read-only snapshot. Worker startup
/// independently checks the source and activation prerequisites again.
///
/// # Errors
/// Returns missing source privileges, unsupported publication/layout or SQL errors.
pub async fn validate_draft(
    client: &mut tokio_postgres::Client,
    query: &str,
    publication: &str,
) -> Result<Vec<Value>> {
    let tx = client
        .build_transaction()
        .isolation_level(tokio_postgres::IsolationLevel::RepeatableRead)
        .read_only(true)
        .start()
        .await?;
    tx.batch_execute("SET LOCAL statement_timeout='5s'; SET LOCAL lock_timeout='2s'").await?;
    crate::semantics::lease_transaction(&tx).await?;
    let identity = Identity::inspect_sql(&tx).await?;
    let source =
        Contract::inspect(&tx, identity, publication, "pgderive_validation").await.context(
            "Check that the publication exists and publishes full tables with REPLICA IDENTITY FULL",
        )?;
    let wal_level: String =
        tx.query_one("SELECT current_setting('wal_level')", &[]).await?.try_get(0)?;
    ensure!(wal_level == "logical", "source database needs wal_level=logical before activation");
    for relation in &source.relations {
        let readable: bool = tx
            .query_one("SELECT pg_catalog.has_table_privilege($1::oid, 'SELECT')", &[&relation.oid])
            .await?
            .try_get(0)?;
        ensure!(readable, "source role needs SELECT access to all published tables");
    }
    let definition = super::QueryDefinition { sql: query.into() };
    let (compiled, columns) =
        definition.describe(&tx, &source).await.context(super::QueryValidation)?;
    compiled
        .sink(&source, "validation_result", crate::catalog::SinkOutput::Postgres, &[])
        .and_then(|sink| sink.validate())
        .context(super::QueryValidation)?;
    program::plan(&source, &compiled).context(super::QueryValidation)?;
    tx.commit().await?;
    Ok(columns)
}

/// Observe whether a live source session owns the query's engine lease.
/// This is a point-in-time observation, independent of publication progress.
///
/// # Errors
/// Returns configuration, tenant ownership, or source connection failures.
pub async fn is_active(config: &Config) -> Result<bool> {
    config.validate()?;
    let settings = config.worker.as_ref().context("configuration requires a worker section")?;
    let session = Session::connect(config).await?;
    super::tenant::verify(&*session.client, &settings.catalog_schema, &settings.tenant_id).await?;
    let scope = format!("pgderive-worker:{}:{}", settings.catalog_schema, settings.query_id);
    let owned = super::health::ownership("owner.pid", "$1");
    Ok(session
        .client
        .query_one(
            &format!(
                "SELECT EXISTS(SELECT 1 FROM pg_catalog.pg_stat_activity owner WHERE {owned})"
            ),
            &[&scope],
        )
        .await?
        .try_get(0)?)
}

/// Inspect journaled query activation and source progress without changing state.
///
/// # Errors
/// Returns configuration, catalog compatibility or `PostgreSQL` connection errors.
pub async fn status(config: &Config) -> Result<Value> {
    config.validate()?;
    let settings = config.worker.as_ref().context("configuration requires a worker section")?;
    let mut session = Session::connect(config).await?;
    let tx = session
        .client
        .build_transaction()
        .isolation_level(tokio_postgres::IsolationLevel::RepeatableRead)
        .read_only(true)
        .start()
        .await?;
    let (query_id, lifecycle) = super::lifecycle::current(&tx, settings).await?;
    let table = format!("{}.pgderive_worker_registration", settings.catalog_schema);
    let exists: bool = tx
        .query_one("SELECT pg_catalog.to_regclass($1) IS NOT NULL", &[&table])
        .await?
        .try_get(0)?;
    let registration = if exists {
        tx.query_opt(
            &format!("SELECT pg_catalog.to_jsonb(r) FROM {table} r WHERE query_id=$1"),
            &[&query_id],
        )
        .await?
        .map(|row| row.try_get::<_, Value>(0))
        .transpose()?
    } else {
        None
    };
    let progress = if registration.is_some() {
        tx.query_opt(&format!(
            "SELECT pg_catalog.jsonb_build_object('logical_time',COALESCE((to_jsonb(p)->>'published_time')::bigint,q.logical_time),'checkpoint_time',q.logical_time,'checkpoint_lsn',COALESCE(to_jsonb(p)->>'checkpoint_lsn',p.end_lsn::text),'resume_lsn',GREATEST(COALESCE((to_jsonb(p)->>'checkpoint_lsn')::pg_lsn,p.end_lsn),(to_jsonb(p)->>'idle_end')::pg_lsn)::text,'epoch',q.epoch,'fence',p.fence,'commit_lsn',p.commit_lsn::text,'end_lsn',p.end_lsn::text,'xid',p.xid,'source_commit_at',to_jsonb(p)->'source_commit_at','publication_sample_at',to_jsonb(p)->'publication_sample_at') FROM {}.pgderive_queries q JOIN {}.pgderive_progress p USING(query_id) WHERE q.query_id=$1",
            settings.catalog_schema, settings.catalog_schema,
        ), &[&query_id]).await?.map(|row| row.try_get::<_, Value>(0)).transpose()?
    } else {
        None
    };
    let state = if progress.is_some() {
        "activated"
    } else if registration.is_some() {
        "registered"
    } else {
        "unregistered"
    };
    let mut native = settings.clone();
    native.query_id = query_id;
    let state = lifecycle
        .as_ref()
        .and_then(|value| value.get("phase"))
        .and_then(Value::as_str)
        .filter(|phase| *phase != "Active")
        .map_or(state, removal_state);
    let attempt = super::health::attempts::observed(&tx, settings).await?;
    let health =
        super::health::observe(&tx, &native, registration.as_ref(), progress.as_ref()).await?;
    let history_observation = progress
        .as_ref()
        .and_then(|_| health.pointer("/observation/observed_at"))
        .and_then(Value::as_str);
    let publication_history =
        super::health::publication_history(&tx, &native, history_observation).await?;
    tx.commit().await?;
    Ok(json!({"version":1,"query_id":settings.query_id,"state":state,
        "registration":registration,"progress":progress,"lifecycle":lifecycle,"health":health,"worker_attempt":attempt,"publication_history":publication_history}))
}

pub(super) fn quote(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// Begin or finish coordinated database-wide semantic maintenance.
///
/// # Errors
/// Rejects active worker leases, invalid configuration or database failures.
pub async fn environment(config: &Config, begin: bool) -> Result<Value> {
    config.validate()?;
    let mut session = Session::connect(config).await?;
    crate::semantics::change(session.client.client_mut(), begin).await
}

// CLI removal states are independent of the journal enum's serialized spelling.
fn removal_state(phase: &str) -> &str {
    match phase {
        "Dropping" => "dropping",
        "Dropped" => "dropped",
        phase => phase,
    }
}
#[cfg(test)]
mod tests {
    #[test]
    fn removal_status_does_not_expose_journal_enum_casing() {
        for (journal, status) in
            [("Dropping", "dropping"), ("Dropped", "dropped"), ("Building", "Building")]
        {
            assert_eq!(super::removal_state(journal), status);
        }
    }
}
