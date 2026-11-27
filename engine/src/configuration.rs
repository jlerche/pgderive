use anyhow::{Context, Result, ensure};
use config::{Environment, File};
use pgwire_replication::{ReplicationConfig, TlsConfig};
use serde::Deserialize;
use std::path::{Path, PathBuf};

/// Typed configuration for diagnostic listening and durable worker execution.
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    #[serde(skip)]
    pub(crate) storage_runtime: std::sync::Weak<crate::storage::tenant::Registry>,
    #[serde(skip)]
    pub(crate) capacity: Option<std::sync::Arc<crate::worker::resources::Resources>>,
    #[serde(skip)]
    pub(super) source_path: Option<PathBuf>,
    #[serde(default)]
    pub(super) execution: crate::engine::execution::Limits,
    #[serde(default)]
    pub(super) encoded_cache: Option<crate::engine::reader::CacheConfig>,
    #[serde(default)]
    pub(super) object_store: Option<crate::storage::Storage>,
    #[serde(default)]
    pub(super) worker: Option<crate::worker::Settings>,
    pub(super) postgres: Postgres,
    #[serde(default)]
    pub(crate) tenant_storage: Option<crate::storage::tenant::Config>,
    pub(super) replication: Replication,
    #[serde(default)]
    pub(super) listener: Listener,
}

#[derive(Clone, Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
/// `PostgreSQL` endpoint and verified transport settings used by SQL and CDC.
pub struct Postgres {
    pub(super) host: String,
    pub(super) port: u16,
    pub(super) database: String,
    pub(super) user: String,
    #[serde(default)]
    pub(super) password: String,
    pub(super) tls: String,
    pub(super) ca_file: Option<PathBuf>,
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Replication {
    pub(super) slot: String,
    pub(super) publication: String,
}

#[derive(Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Listener {
    pub(super) max_transactions: usize,
    pub(super) max_transaction_changes: usize,
}

impl Default for Listener {
    fn default() -> Self {
        Self { max_transactions: 0, max_transaction_changes: 100_000 }
    }
}

impl Config {
    pub(crate) fn storage_runtime(
        &self,
    ) -> Result<std::sync::Arc<crate::storage::tenant::Registry>> {
        self.storage_runtime.upgrade().context("tenant storage runtime is not installed")
    }
    /// Load a TOML file, then overlay `PGDERIVE__SECTION__KEY` environment variables.
    ///
    /// # Errors
    /// Returns an error for unreadable files, unknown fields, or invalid settings.
    pub fn load(path: impl AsRef<Path>) -> Result<Self> {
        let mut config: Self = config::Config::builder()
            .add_source(File::from(path.as_ref()))
            .add_source(
                Environment::with_prefix("PGDERIVE")
                    .prefix_separator("__")
                    .separator("__")
                    .try_parsing(true),
            )
            .build()
            .context("loading listener configuration")?
            .try_deserialize()
            .context("decoding listener configuration")?;
        config.validate()?;
        config.source_path = Some(path.as_ref().to_owned());
        Ok(config)
    }

    pub(super) fn validate(&self) -> Result<()> {
        self.execution.validate()?;
        if let Some(cache) = &self.encoded_cache {
            cache.validate()?;
        }
        if let Some(worker) = &self.worker {
            worker.validate()?;
        }
        self.postgres.validate()?;
        if let Some(storage) = &self.tenant_storage {
            storage.validate()?;
        }
        ensure!(
            self.worker.is_none() || self.tenant_storage.is_some(),
            "workers require a tenant_storage authority"
        );
        ensure!(identifier(&self.replication.slot), "invalid replication.slot identifier");
        ensure!(
            identifier(&self.replication.publication),
            "invalid replication.publication identifier"
        );
        ensure!(
            self.listener.max_transaction_changes > 0,
            "max_transaction_changes must be positive"
        );
        if let Some(storage) = &self.object_store {
            storage.validate()?;
        }
        Ok(())
    }

    pub(super) fn replication_config(&self) -> ReplicationConfig {
        let pg = &self.postgres;
        let tls = if pg.tls == "verify-full" {
            TlsConfig::verify_full(pg.ca_file.clone())
        } else {
            TlsConfig::disabled()
        };
        ReplicationConfig::new(
            &pg.host,
            &pg.user,
            &pg.password,
            &pg.database,
            &self.replication.slot,
            self.replication.publication.as_str(),
        )
        .with_max_message_size(crate::replication::MAX_PAYLOAD)
        .with_port(pg.port)
        .with_tls(tls)
        .with_options(
            "-c DateStyle=ISO,MDY -c TimeZone=UTC -c IntervalStyle=iso_8601 -c bytea_output=hex -c extra_float_digits=3",
        )
    }
}

pub fn identifier(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 63
        && value
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
        && value.as_bytes().first().is_some_and(|byte| byte.is_ascii_lowercase() || *byte == b'_')
}

#[cfg(test)]
mod tests;

impl Postgres {
    pub(crate) fn validate(&self) -> Result<()> {
        ensure!(!self.host.is_empty(), "postgres.host cannot be empty");
        ensure!(self.port > 0, "postgres.port cannot be zero");
        ensure!(!self.database.is_empty(), "postgres.database cannot be empty");
        ensure!(!self.user.is_empty(), "postgres.user cannot be empty");
        ensure!(
            matches!(self.tls.as_str(), "disable" | "verify-full"),
            "postgres.tls must be disable or verify-full"
        );
        Ok(())
    }
}
