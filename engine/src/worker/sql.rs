use super::Settings;
use crate::Config;
use anyhow::{Context, Result, ensure};
use std::{
    collections::{BTreeMap, BTreeSet},
    ops::{Deref, DerefMut},
};
use tokio::time::{Duration, timeout};

pub(super) struct Session {
    postgres: crate::postgres::Session,
    ownership: BTreeMap<(String, String), BTreeSet<String>>,
}
impl Deref for Session {
    type Target = crate::postgres::Session;
    fn deref(&self) -> &Self::Target {
        &self.postgres
    }
}
impl DerefMut for Session {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.postgres
    }
}
impl Session {
    pub(super) async fn connect(config: &Config) -> Result<Self> {
        Ok(Self {
            postgres: crate::postgres::Session::connect(&config.postgres).await?,
            ownership: BTreeMap::new(),
        })
    }
    pub(super) async fn own(&mut self, settings: &Settings, query: &str) -> Result<()> {
        ensure!(self.try_own(settings, query).await?, "another worker owns this query");
        Ok(())
    }
    pub(super) async fn try_own(&mut self, settings: &Settings, query: &str) -> Result<bool> {
        let schema = &settings.catalog_schema;
        let tenant = &settings.tenant_id;
        let catalog = (schema.clone(), tenant.clone());
        // Session locks survive transactions. A resolved generation still has a
        // separate query lock, but shares the logical query's catalog and lease.
        if self.ownership.get(&catalog).is_some_and(|queries| queries.contains(query)) {
            return Ok(true);
        }
        if !self.ownership.contains_key(&catalog) {
            if self.ownership.is_empty() {
                crate::semantics::lease(&*self.client).await?;
            }
            super::tenant::claim(&*self.client, schema, tenant).await?;
        }
        let scope = format!("pgderive-worker:{schema}:{query}");
        let row = timeout(
            Duration::from_secs(10),
            self.client.query_one(
                "SELECT pg_catalog.pg_try_advisory_lock(pg_catalog.hashtextextended($1,0))",
                &[&scope],
            ),
        )
        .await
        .context("worker ownership acquisition timed out")??;
        let held: bool = row.try_get(0)?;
        if held {
            self.ownership.entry(catalog).or_default().insert(query.into());
        }
        Ok(held)
    }
}

pub(super) async fn table_exists(
    sql: &(impl tokio_postgres::GenericClient + Sync),
    name: &str,
) -> Result<bool> {
    Ok(sql
        .query_one("SELECT pg_catalog.to_regclass($1) IS NOT NULL", &[&name])
        .await?
        .try_get(0)?)
}
