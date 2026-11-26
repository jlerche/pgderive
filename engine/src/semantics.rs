//! Shared `PostgreSQL` codec and generated-SQL dependency attestation.
mod maintenance;
use anyhow::{Result, ensure};
pub use maintenance::lease_transaction;
pub use maintenance::{change, lease};
use serde::{Deserialize, Serialize};
use tokio_postgres::GenericClient;

/// Bound server and catalog semantics, checked during initialization.
/// Catalog inspection detects drift; it does not lock administrative mutation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Environment {
    server: String,
    encoding: String,
    catalog: String,
    revision: i64,
    #[serde(skip)]
    default_bytewise: bool,
}
impl Environment {
    /// Configure a worker session during initialization.
    pub(crate) async fn configure(sql: &(impl GenericClient + Sync)) -> Result<()> {
        sql.batch_execute("SET search_path=pg_catalog; SET TimeZone='UTC'; SET timezone_abbreviations='Default'; SET DateStyle='ISO,MDY'; SET IntervalStyle='iso_8601'; SET extra_float_digits=3; SET array_nulls=on").await?;
        Ok(())
    }

    pub(crate) async fn inspect(
        sql: &(impl GenericClient + Sync),
        collations: &[u32],
    ) -> Result<Self> {
        let mut collations = collations.to_vec();
        collations.push(100); // Database default.
        collations.extend(crate::compiler::BYTEWISE_COLLATIONS.map(|(_, oid)| oid));
        collations.sort_unstable();
        collations.dedup();
        collations.retain(|oid| *oid != 0);
        let functions = crate::compiler::capabilities::names();
        let row = sql
            .query_one(include_str!("semantics/catalog.sql"), &[&collations, &functions])
            .await?;
        let environment = Self {
            server: row.try_get(0)?,
            encoding: row.try_get(1)?,
            catalog: row.try_get(2)?,
            revision: maintenance::revision(sql).await?,
            default_bytewise: false,
        };
        environment.validate()?;
        Ok(environment)
    }
    // Binding uses the verified native default without changing the SQL collation OID.
    pub(crate) async fn bind_default_collation(
        &mut self,
        sql: &(impl GenericClient + Sync),
    ) -> Result<()> {
        self.default_bytewise = sql
            .query_one(include_str!("semantics/default_collation.sql"), &[])
            .await?
            .try_get(0)?;
        Ok(())
    }

    pub(crate) const fn default_bytewise(&self) -> bool {
        self.default_bytewise
    }

    pub(crate) fn validate(&self) -> Result<()> {
        ensure!(self.server.parse::<u32>()? >= 170_000, "PostgreSQL 17 or newer required");
        ensure!(self.revision >= 0, "invalid semantic environment revision");
        ensure!(self.encoding == "UTF8", "semantic codecs require UTF8");
        ensure!(
            self.catalog.len() == 64 && self.catalog.bytes().all(|byte| byte.is_ascii_hexdigit()),
            "invalid semantic catalog fingerprint"
        );
        Ok(())
    }
    #[cfg(test)]
    pub(crate) fn fixture() -> Self {
        Self {
            server: "170007".into(),
            encoding: "UTF8".into(),
            catalog: "0".repeat(64),
            revision: 0,
            default_bytewise: false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::Environment;
    use anyhow::Result;
    #[test]
    fn environment_rejects_incomplete_or_unsupported_bindings() -> Result<()> {
        Environment::fixture().validate()?;
        for (field, value) in
            [("server", "bad"), ("server", "160000"), ("encoding", "LATIN1"), ("catalog", "abc")]
        {
            let mut encoded = serde_json::to_value(Environment::fixture())?;
            encoded[field] = value.into();
            let environment: Environment = serde_json::from_value(encoded)?;
            assert!(environment.validate().is_err());
        }
        let mut negative = serde_json::to_value(Environment::fixture())?;
        negative["revision"] = (-1).into();
        assert!(serde_json::from_value::<Environment>(negative)?.validate().is_err());
        assert!(serde_json::from_str::<Environment>("{}").is_err());
        Ok(())
    }
}
