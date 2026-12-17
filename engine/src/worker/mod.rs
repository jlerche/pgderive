//! Continuous operation of the explicit, native-bound grouped inner-join MVP.
mod admin;
mod diagnostic;
pub use diagnostic::{QueryValidation, SubmittedSql};
mod checkpoint;
mod collection;
mod drive;
mod epoch;
pub use epoch::Policy as EpochPolicy;
mod health;
mod lifecycle;
mod replay;
pub(crate) mod resources;
pub use health::Policy as HealthPolicy;
pub use resources::Limits as ProcessLimits;
mod measurements;
mod memory;
pub use memory::MemoryPressure;
mod multiple;
pub use multiple::{run_many, run_many_until};
mod open;
mod program;
mod registration;
mod results;
mod retire;
mod shutdown;
mod spec;
mod sql;
mod tenant;
use crate::Config;
pub use crate::catalog::SinkOutput;
pub use admin::{environment, is_active, start, status, validate, validate_draft};
use anyhow::Result;
pub use lifecycle::{drop_query, rebuild};
pub use spec::{QueryDefinition, Settings};

#[cfg(test)]
mod tests;

/// Run one bounded tenant physical collection turn without connecting to source databases.
///
/// # Errors
/// Returns metadata/ownership/storage failures; uncertain uploads remain retained.
pub async fn collect_storage(mut config: Config) -> Result<serde_json::Value> {
    config.validate()?;
    let runtime = std::sync::Arc::new(crate::storage::tenant::Registry::default());
    config.storage_runtime = std::sync::Arc::downgrade(&runtime);
    runtime.collect(&config).await
}
