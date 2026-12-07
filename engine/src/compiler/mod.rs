//! Bounded `PostgreSQL` frontend for durable grouped joins and source projections.
//! See `docs/sql-compiler.md` for the exact grammar and compatibility contract.
mod bind;
pub(crate) mod capabilities;
mod expression;
pub(crate) mod left_join;
pub(crate) mod lookup;
pub(crate) mod navigation;
mod parser;
pub(crate) mod partition;
mod plan;
pub(crate) mod properties;

mod projection;
pub(crate) mod relational;
#[cfg(test)]
pub(crate) use projection::Cell;
pub(crate) use projection::Projected;
pub(crate) mod expansion;
pub(crate) mod scalar;
pub(crate) mod setop;
mod source_span;
pub(crate) mod subquery;
pub use source_span::SourceSpan;
mod syntax;
pub(crate) mod topk;
mod typed;
pub(crate) use typed::Typed;
pub(crate) mod value;
use crate::source::Contract;
use anyhow::Result;
pub(crate) use expression::Predicate;
pub(crate) use expression::native_key;
use serde::Serialize;

/// `PostgreSQL` built-in collations with bytewise ordering on UTF-8 text.
pub(crate) const BYTEWISE_COLLATIONS: [(&str, u32); 5] =
    [("pg_c_utf8", 811), ("C", 950), ("POSIX", 951), ("ucs_basic", 962), ("pg_unicode_fast", 6411)];

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
pub(crate) struct ColumnRef {
    pub(crate) right: bool,
    pub(crate) name: String,
    pub(crate) oid: u32,
    pub(crate) nullable: bool,
    #[serde(skip)]
    pub(crate) modifier: Option<i32>,
    // Source and expression collations are bound in their respective scopes.
    #[serde(skip)]
    pub(crate) collation: u32,
}
/// Resolved relational graph and output layout shared by every frontend.
#[derive(Clone, Serialize)]
pub struct Compiled {
    pub(crate) relational: relational::Relational,
    #[serde(skip)]
    pub(crate) result_columns: Vec<crate::catalog::ResultColumn>,
}
impl Compiled {
    pub(crate) const fn relational(&self) -> &relational::Relational {
        &self.relational
    }
    pub(crate) const fn output(&self) -> &Projected {
        &self.relational.output
    }
    pub(crate) fn validate_execution(&self) -> Result<()> {
        anyhow::ensure!(!self.output().columns.is_empty(), "empty compiled output");
        Ok(())
    }
    pub(crate) fn proven_output_key(&self, contract: &Contract) -> Result<Vec<String>> {
        properties::Analysis::infer(contract, &self.relational)?.output_key(self)
    }
    pub(crate) fn sink(
        &self,
        contract: &Contract,
        table: &str,
        output: crate::catalog::SinkOutput,
        primary_key: &[String],
    ) -> Result<crate::catalog::Sink> {
        properties::Analysis::infer(contract, &self.relational)?.prove_sink(self, primary_key)?;
        Ok(crate::catalog::Sink {
            output,
            table: table.into(),
            primary_key: primary_key.to_vec(),
            columns: self.result_columns.clone(),
        })
    }
}
/// Parse, resolve, type-check and lower the supported SQL shape without side effects.
///
/// # Errors
/// Rejects invalid/unsupported SQL, unresolved/ambiguous names and incompatible types.
pub(crate) fn compile(sql: &str, contract: &Contract) -> Result<Compiled> {
    contract.validate()?;
    let mut compiled = bind::bind(parser::parse(sql, contract)?, contract)?;
    plan::rewrite(&mut compiled.relational, contract)?;
    compiled.relational.bind_projection(contract)?;
    Ok(compiled)
}

#[cfg(test)]
mod tests;

pub(crate) use typed::TEXT_OUTPUT_LIMIT;
