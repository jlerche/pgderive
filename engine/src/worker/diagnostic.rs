//! Typed validation context retained through anyhow for service diagnostics.
use std::fmt;

/// Marks an error encountered while compiling or describing the submitted query.
#[derive(Debug)]
pub struct QueryValidation;
impl fmt::Display for QueryValidation {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("Query definition rejected")
    }
}

/// Marks a `PostgreSQL` error whose original position refers to submitted SQL.
/// Internal catalog and rewritten queries must never carry this marker.
#[derive(Debug)]
pub struct SubmittedSql;
impl fmt::Display for SubmittedSql {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("PostgreSQL rejected the submitted SQL")
    }
}
