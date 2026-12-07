mod boundary;
mod derived;
mod lookup;
mod membership;
mod native_join;
mod ordering;
mod partition;
mod relational;
mod setop;
mod topk;
mod values;
use super::{
    ColumnRef, Compiled,
    parser::{Name, Parsed, Table},
};
use crate::source::{Contract, Relation};
use anyhow::{Context, Result, ensure};
#[derive(Debug)]
struct UnknownColumn(String);

impl std::fmt::Display for UnknownColumn {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.0)
    }
}
impl std::error::Error for UnknownColumn {}

struct Scope<'a> {
    table: Table,
    relation: &'a Relation,
}
pub(super) fn bind(parsed: Parsed, contract: &Contract) -> Result<Compiled> {
    match parsed {
        Parsed::With { bindings, inner } => {
            for binding in bindings {
                let planned = planned_binding(&binding);
                let mut compiled = bind(binding, contract)?;
                if planned {
                    super::plan::rewrite(&mut compiled.relational, contract)?;
                }
            }
            bind(*inner, contract)
        }
        Parsed::Renamed { inner, labels } => {
            let mut compiled = bind(*inner, contract)?;
            ensure!(
                labels.len() <= compiled.relational.output.columns.len(),
                "too many derived/CTE column aliases"
            );
            for (column, label) in compiled.relational.output.columns.iter_mut().zip(labels) {
                column.label = label;
            }
            Ok(compiled)
        }
        Parsed::Materialized(inner) => {
            let mut compiled = bind(*inner, contract)?;
            boundary::materialize(&mut compiled.relational)?;
            Ok(compiled)
        }
        Parsed::SetOperation(parsed) => setop::bind(parsed, contract),
        Parsed::Ordered(parsed) => ordering::bind(parsed, contract),
        Parsed::Membership { parsed, distinct } => membership::bind(parsed, distinct, contract),
        Parsed::Lookup(parsed) => lookup::bind(parsed, contract),
        Parsed::Partition(parsed) => partition::bind(parsed, contract),
        Parsed::Values(parsed) => values::bind(parsed, contract),
    }
}

const fn planned_binding(binding: &Parsed) -> bool {
    match binding {
        Parsed::Renamed { inner, .. } => planned_binding(inner),
        Parsed::Materialized(_) => true,
        _ => false,
    }
}

fn common_native_type(left: u32, right: u32) -> Option<u32> {
    match (left, right) {
        (left, right) if left == right => Some(left),
        (20 | 21 | 23 | 1700, 20 | 21 | 23 | 1700) => {
            Some(super::typed::numeric_common(&[left, right]))
        }
        (25 | 1043, 25 | 1043) => Some(left),
        _ => super::typed::control::temporal_common(left, right),
    }
}

fn unknown_literal(mut value: &pg_query::Node) -> bool {
    use pg_query::{NodeEnum, protobuf as pg};

    while let Some(NodeEnum::CollateClause(clause)) = &value.node {
        let Some(input) = clause.arg.as_deref() else { return false };
        value = input;
    }
    matches!(&value.node, Some(NodeEnum::AConst(literal))
        if literal.isnull || matches!(literal.val, Some(pg::a_const::Val::Sval(_))))
}

fn scope(table: Table, contract: &Contract) -> Result<Scope<'_>> {
    let relation = table.relation(contract)?;
    Ok(Scope { table, relation })
}
fn qualifier(scope: &Scope<'_>) -> String {
    scope.table.alias.clone().unwrap_or_else(|| scope.relation.table.clone())
}
fn resolve(name: &Name, scopes: &[Scope<'_>]) -> Result<ColumnRef> {
    let mut matches = Vec::new();
    for (index, scope) in scopes.iter().enumerate() {
        let qualified = name
            .0
            .split_last()
            .is_some_and(|(_, qualifier)| scope.table.matches_qualifier(qualifier));
        if qualified
            && let Some(column) =
                scope.relation.columns.iter().find(|column| Some(&column.name) == name.0.last())
        {
            matches.push(ColumnRef {
                right: index == 1,
                name: column.name.clone(),
                oid: column.oid,
                nullable: column.nullable,
                collation: column.collation,
                modifier: Some(column.modifier).filter(|modifier| *modifier >= 0),
            });
        }
    }
    ensure!(matches.len() <= 1, "SQL resolve: ambiguous column {}", name.0.join("."));
    matches
        .pop()
        .with_context(|| UnknownColumn(format!("SQL resolve: unknown column {}", name.0.join("."))))
}
