//! Recoverable removal of the stable logical query and all its generations.
use super::{Phase, own, read, save};
use crate::{
    Config,
    worker::{open::Owned, retire},
};
use anyhow::{Context, Result};
use serde_json::{Value, json};

/// Remove a logical query and reconcile any partially built or retired generations.
///
/// # Errors
/// Rejects live ownership, changed resources, dependencies and uncertain commits.
pub async fn drop_query(config: &Config) -> Result<Value> {
    let mut config = config.clone();
    let runtime = std::sync::Arc::new(crate::storage::tenant::Registry::default());
    config.storage_runtime = std::sync::Arc::downgrade(&runtime);
    let result = drop_owned(&config).await;
    drop(config);
    crate::outcome::combine(result, runtime.close().await, "tenant storage drop drain")
}
async fn drop_owned(config: &Config) -> Result<Value> {
    config.validate()?;
    let configured = config.worker.as_ref().context("configuration requires a worker section")?;
    let source = crate::worker::sql::Session::connect(config).await?;
    let exists: bool = source
        .client
        .query_one(
            "SELECT EXISTS(SELECT 1 FROM pg_catalog.pg_namespace WHERE nspname=$1)",
            &[&configured.catalog_schema],
        )
        .await?
        .try_get(0)?;
    if !exists {
        return Ok(
            json!({"version":1,"query_id":configured.query_id,"state":"dropped","collection_passes_complete":true}),
        );
    }
    drop(source);
    let (mut owned, settings) = own(config).await?;
    let mut state = existing(config, &settings, &owned.session).await?;
    anyhow::ensure!(
        state.base == super::Base::new(config, &settings),
        "logical query namespace/source configuration changed"
    );
    if state.phase == Phase::Dropped {
        return collected(&settings, &mut owned, CollectionMode::Drain).await;
    }
    // The first generation intent persists this phase together with its fence/resources.
    state.phase = Phase::Dropping;
    remove_generations(config, &mut owned.session, &settings, &mut state).await?;
    state.active = None;
    state.pending = None;
    state.retired.clear();
    state.phase = Phase::Dropped;
    let tx = owned.session.client.transaction().await?;
    tx.batch_execute("SET LOCAL synchronous_commit=on").await?;
    save(&tx, &settings, &state, "dropped").await?;
    tx.commit().await.context("logical removal completion COMMIT uncertain; repeat drop")?;
    collected(&settings, &mut owned, CollectionMode::Drain).await
}

async fn existing(
    config: &Config,
    settings: &crate::worker::Settings,
    session: &crate::worker::sql::Session,
) -> Result<super::State> {
    if let Some(state) = read(&*session.client, settings).await? {
        return Ok(state);
    }

    Ok(super::State::original(config, settings))
}

async fn remove_generations(
    config: &Config,
    session: &mut crate::worker::sql::Session,
    settings: &crate::worker::Settings,
    state: &mut super::State,
) -> Result<()> {
    let generations: Vec<_> = state
        .retired
        .iter()
        .chain(state.active.iter())
        .chain(state.pending.iter())
        .cloned()
        .collect();
    for generation in generations {
        if super::registered(&session.client, settings, &generation.query).await? {
            let (_, native) = generation.apply(config, settings)?;
            retire::execute(&native, settings, session, state).await?;
        }
    }
    Ok(())
}

pub(super) enum CollectionMode {
    Turn,
    Drain,
}

pub(super) async fn collected(
    settings: &crate::worker::Settings,
    owned: &mut Owned,
    mode: CollectionMode,
) -> Result<Value> {
    let catalog = crate::catalog::Catalog::new(&settings.catalog_schema, &settings.query_id)?;
    let mut cache = crate::catalog::GcCache::default();
    let mut passes = 0_u8;
    loop {
        let collection = catalog
            .collect(
                &mut owned.session.client,
                owned.store.clone(),
                crate::catalog::GcLimits::default(),
                &mut cache,
            )
            .await?;
        if let crate::catalog::Collection::Collected { pass_complete, .. } = collection {
            passes += u8::from(pass_complete);
            if matches!(mode, CollectionMode::Drain) && passes < 2 {
                continue;
            }
        }
        let complete = passes >= if matches!(mode, CollectionMode::Drain) { 2 } else { 1 };
        return Ok(
            json!({"version":1,"query_id":settings.query_id,"state":"dropped","collection":collection,"collection_passes_complete":complete}),
        );
    }
}
