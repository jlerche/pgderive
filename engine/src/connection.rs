//! `PostgreSQL` URL intake shared by control-plane SQL and worker configuration.
use crate::Postgres;
use anyhow::{Context, Result, ensure};
use std::{
    ops::{Deref, DerefMut},
    path::PathBuf,
};

/// Owned SQL connection; dropping it closes its transport even during a query.
pub struct SqlConnection {
    client: tokio_postgres::Client,
    task: tokio::task::JoinHandle<Result<(), tokio_postgres::Error>>,
}
impl Deref for SqlConnection {
    type Target = tokio_postgres::Client;
    fn deref(&self) -> &Self::Target {
        &self.client
    }
}
impl DerefMut for SqlConnection {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.client
    }
}
impl Drop for SqlConnection {
    fn drop(&mut self) {
        self.task.abort();
    }
}

use tokio_postgres::config::Host;

impl Postgres {
    /// Parse a single-host `PostgreSQL` URL. Omitted SSL mode means explicit plaintext.
    /// Only `verify-full` enables TLS; it never falls back to plaintext.
    ///
    /// # Errors
    /// Rejects unsupported modes/options, incomplete credentials and ambiguous hosts.
    pub fn from_url(dsn: &str, ca_file: Option<PathBuf>) -> Result<Self> {
        let mut url = url::Url::parse(dsn).context("invalid PostgreSQL URL")?;
        ensure!(
            url.scheme() == "postgresql" && url.fragment().is_none(),
            "expected a PostgreSQL URL"
        );
        let pairs =
            url.query_pairs().map(|(k, v)| (k.into_owned(), v.into_owned())).collect::<Vec<_>>();
        ensure!(
            pairs.iter().all(|(k, _)| matches!(k.as_str(), "sslmode" | "application_name")),
            "unsupported PostgreSQL URL option"
        );
        ensure!(pairs.iter().filter(|(k, _)| k == "sslmode").count() <= 1, "duplicate SSL mode");
        let tls = pairs.iter().find(|(k, _)| k == "sslmode").map_or("disable", |(_, v)| v.as_str());
        ensure!(
            matches!(tls, "disable" | "verify-full"),
            "SSL mode must be disable or verify-full"
        );
        // tokio-postgres's URL parser does not model certificate verification modes.
        url.set_query(None);
        let settings: tokio_postgres::Config = url.as_str().parse()?;
        let [Host::Tcp(host)] = settings.get_hosts() else {
            anyhow::bail!("one TCP host is required");
        };
        ensure!(settings.get_hostaddrs().is_empty(), "hostaddr is unsupported");
        let pg = Self {
            host: host.clone(),
            port: settings.get_ports().first().copied().unwrap_or(5432),
            database: settings.get_dbname().context("database is required")?.to_owned(),
            user: settings.get_user().context("user is required")?.to_owned(),
            password: std::str::from_utf8(settings.get_password().unwrap_or_default())?.to_owned(),
            tls: tls.to_owned(),
            ca_file,
        };
        pg.validate()?;
        Ok(pg)
    }

    /// Open a SQL client using engine TLS and hostname verification.
    ///
    /// # Errors
    /// Returns configuration, certificate, network or authentication failures.
    pub async fn connect(&self) -> Result<SqlConnection> {
        let (client, task) = crate::postgres::transport(self).await?;
        Ok(SqlConnection { client, task })
    }

    /// Return safe endpoint fields without credentials or private URL options.
    #[must_use]
    pub fn endpoint(&self) -> serde_json::Value {
        serde_json::json!({"host":self.host,"port":self.port,"database":self.database,"user":self.user,
            "transport":if self.tls == "verify-full" {"TLS (verified)"} else {"unencrypted"}})
    }
}

#[cfg(test)]
mod tests {
    use super::Postgres;
    use anyhow::Result;
    #[test]
    fn url_intake_preserves_encoded_credentials_and_requires_verified_tls() -> Result<()> {
        let pg = Postgres::from_url(
            "postgresql://reader:p%40ss%3Aword@db:5433/my%20data?sslmode=verify-full",
            None,
        )?;
        let value = serde_json::to_value(&pg)?;
        assert_eq!(value["password"], "p@ss:word");
        assert_eq!(value["database"], "my data");
        assert_eq!(value["tls"], "verify-full");
        assert_eq!(pg.endpoint()["transport"], "TLS (verified)");
        assert!(!pg.endpoint().to_string().contains("p@ss"));
        for suffix in [
            "sslmode=require",
            "sslmode=prefer",
            "sslmode=disable&sslmode=verify-full",
            "sslrootcert=/tmp/private",
            "hostaddr=127.0.0.1",
        ] {
            assert!(
                Postgres::from_url(&format!("postgresql://u:p@db/data?{suffix}"), None).is_err()
            );
        }
        Ok(())
    }
}
