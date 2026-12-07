//! Relational proofs shared by sink admission, positional windows and committed statistics.
mod joins;
mod model;
#[cfg(test)]
mod tests;
mod unary;
use super::{
    Compiled,
    partition::{Function, Mode},
    relational::{Node, Relational},
};
use crate::source::Contract;
use anyhow::{Context, Result, ensure};
pub use model::Properties;
use model::{Column, Identity};
use std::collections::{BTreeMap, BTreeSet};

pub struct Analysis {
    edges: BTreeMap<String, Properties>,
}
impl Analysis {
    pub(crate) fn infer(contract: &Contract, ir: &Relational) -> Result<Self> {
        Self::infer_from(contract, ir, None)
    }
    fn infer_from(
        contract: &Contract,
        ir: &Relational,
        input: Option<&Properties>,
    ) -> Result<Self> {
        contract.validate()?;
        if input.is_some() {
            ensure!(
                ir.sources.is_empty()
                    && ir.nodes.iter().filter(|node| matches!(node, Node::Source { .. })).count()
                        == 1,
                "property fragment requires one external input"
            );
        }
        let mut analysis = Self { edges: BTreeMap::new() };
        for node in &ir.nodes {
            let facts = if let Some(input) = input
                && matches!(node, Node::Source { source: 0, .. })
            {
                input.clone()
            } else {
                analysis.transfer(contract, ir, node)?
            };
            ensure!(
                analysis.edges.insert(node.id().into(), facts).is_none(),
                "duplicate property edge"
            );
        }
        Ok(analysis)
    }
    pub(crate) fn edge(&self, id: &str) -> Result<&Properties> {
        self.edges.get(id).context("missing relational property input")
    }
    pub(crate) fn committed_statistics(&self, ir: &Relational) -> Result<BTreeSet<String>> {
        let mut result = BTreeSet::new();
        for node in &ir.nodes {
            if let Node::Statistics { id, input, spec } = node
                && matches!(spec.mode, Mode::Grouped { .. })
                && spec.aggregates.iter().all(|a| {
                    matches!(a.function, Function::Count | Function::Sum | Function::Average)
                })
                && self.edge(input)?.unique_rows()
            {
                result.insert(id.clone());
            }
        }
        Ok(result)
    }
    fn source(contract: &Contract, ir: &Relational, ordinal: usize) -> Result<Properties> {
        let source = ir.sources.get(ordinal).context("missing property source")?;
        let relation = contract
            .relations
            .iter()
            .find(|r| r.schema == source.schema && r.table == source.table)
            .context("property source differs from contract")?;
        Self::source_relation(relation, ordinal)
    }
    pub(in crate::compiler) fn source_relation(
        relation: &crate::source::Relation,
        ordinal: usize,
    ) -> Result<Properties> {
        let mut result = Properties::default();
        let mut primary = BTreeSet::new();
        for column in &relation.columns {
            let name = super::relational::field(ordinal, &column.name);
            let identity = Identity::Source(ordinal, column.position);
            if column.primary {
                primary.insert(identity.clone());
            }
            result.columns.insert(
                name.clone(),
                Column {
                    reference: super::ColumnRef {
                        right: false,
                        name,
                        oid: column.oid,
                        nullable: column.nullable,
                        collation: column.collation,
                        modifier: Some(column.modifier).filter(|modifier| *modifier >= 0),
                    },
                    modifier: column.modifier,
                    collation: column.collation,
                    identity,
                },
            );
        }
        ensure!(!primary.is_empty(), "property source requires complete primary key");
        result.add_key(primary);
        Ok(result)
    }
    pub(crate) fn output_key(&self, compiled: &Compiled) -> Result<Vec<String>> {
        let output = compiled.relational.nodes.last().context("missing property output")?;
        let facts = self.edge(output.id())?;
        let candidates: BTreeMap<_, _> = compiled
            .output()
            .columns
            .iter()
            .filter_map(|field| {
                let column = facts.columns.get(&field.column.name)?;
                (!column.reference.nullable && column.sink_compatible())
                    .then_some((&column.identity, &field.label))
            })
            .collect();
        let key = facts.keys.iter().filter(|key| !key.is_empty()).find_map(|key| {
            key.iter()
                .map(|identity| candidates.get(identity).map(|label| (*label).clone()))
                .collect::<Option<Vec<_>>>()
        });
        Ok(key.unwrap_or_default())
    }
    pub(crate) fn prove_sink(&self, compiled: &Compiled, names: &[String]) -> Result<()> {
        if names.is_empty() {
            return Ok(());
        }
        let output = compiled.relational.nodes.last().context("missing property output")?;
        let facts = self.edge(output.id())?;
        let mut selected = Vec::new();
        for name in names {
            let field = compiled
                .output()
                .columns
                .iter()
                .find(|c| &c.label == name)
                .with_context(|| format!("sink key column {name:?} is not an output column"))?;
            let column =
                facts.columns.get(&field.column.name).context("sink key value is not proven")?;
            ensure!(!column.reference.nullable, "sink key column {name:?} may be NULL");
            ensure!(
                column.sink_compatible(),
                "sink key column {name:?} has unsupported equality semantics"
            );
            selected.push(field.column.name.clone());
        }
        ensure!(
            facts.proves_key(&selected),
            "sink key uniqueness is not proven by relational properties"
        );
        Ok(())
    }
}
/// Composition removes the current Output, so its predecessor retains hidden row identity.
pub(in crate::compiler) fn occurrence(ir: &Relational, contract: &Contract) -> Result<Properties> {
    occurrence_from(ir, contract, None)
}
pub(in crate::compiler) fn occurrence_from(
    ir: &Relational,
    contract: &Contract,
    input: Option<&Properties>,
) -> Result<Properties> {
    let analysis = Analysis::infer_from(contract, ir, input)?;
    let node = ir.nodes.last().context("missing occurrence output")?;
    let input = match node {
        Node::Output { input, .. } => input.as_str(),
        _ => node.id(),
    };
    Ok(analysis.edge(input)?.clone())
}
