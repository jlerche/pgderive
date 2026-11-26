//! Resolve native source occurrences into an executable join tree.
mod keys;
mod subquery;
mod using;
use super::{partition::PrimaryKey, scope as native_source};
use crate::{
    compiler::{
        ColumnRef,
        left_join::Kind,
        parser::{Name, native_join::Tree},
        relational::{Node, Relational, Source, field},
    },
    source::Contract,
};
use anyhow::{Context, Result, ensure};
#[derive(Clone)]
struct Column {
    label: String,
    qualifiers: Vec<String>,
    value: ColumnRef,
    collation: u32,
    modifier: i32,
    unqualified: bool,
}
struct Edge {
    id: String,
    columns: Vec<Column>,
}
struct Builder<'a> {
    contract: &'a Contract,
    sources: Vec<Source>,
    nodes: Vec<Node>,
    joins: usize,
    primary_keys: Vec<PrimaryKey>,
}
pub(super) struct Scope {
    pub(super) ir: Relational,
    pub(super) primary_keys: Vec<PrimaryKey>,
    columns: Vec<Column>,
}
impl Scope {
    pub(super) fn resolve(&self, name: &Name) -> Result<ColumnRef> {
        Ok(resolve(name, &self.columns)?.value.clone())
    }
}
pub(super) fn scope(tree: Tree, contract: &Contract) -> Result<Scope> {
    let mut builder = Builder {
        contract,
        sources: Vec::new(),
        nodes: Vec::new(),
        joins: 0,
        primary_keys: Vec::new(),
    };
    let edge = builder.tree(tree)?;
    let columns = edge
        .columns
        .iter()
        .map(|column| crate::compiler::projection::OutputColumn {
            label: column.label.clone(),
            column: column.value.clone(),
        })
        .collect();
    builder.nodes.push(Node::Output { id: "project".into(), input: edge.id });
    Ok(Scope {
        ir: Relational {
            projection: Vec::new(),
            sources: builder.sources,
            nodes: builder.nodes,
            output: crate::compiler::Projected { columns },
        },
        primary_keys: builder.primary_keys,
        columns: edge.columns,
    })
}
fn validate_scalar_input(nodes: &[Node]) -> Result<()> {
    for node in nodes {
        if let Node::Map { computed, .. } = node {
            ensure!(
                computed.iter().all(|value| value.expression.total_scalar_input()),
                "scalar RHS row conversions must be total"
            );
        }
    }
    Ok(())
}

impl Builder<'_> {
    fn tree(&mut self, tree: Tree) -> Result<Edge> {
        match tree {
            Tree::Source(table) => self.source(table),
            Tree::Exists { left, right, keys, anti } => {
                let left = self.tree(*left)?;
                let right = self.source(right)?;
                self.existence(left, right, keys, anti)
            }
            Tree::Derived { source, alias } => self.derived(source, alias),
            Tree::Scalar { left, right, alias, checked, condition } => {
                let left = self.tree(*left)?;
                let start = self.nodes.len();
                let right = self.derived_checked(right, alias.clone(), !checked)?;
                if checked {
                    validate_scalar_input(&self.nodes[start..])?;
                }
                self.scalar(left, right, (alias, checked, condition.as_deref()))
            }
            Tree::Lateral { left, right, alias, condition, on, kind } => {
                let left = self.tree(*left)?;
                let start = self.nodes.len();
                let right = self.derived(right, alias)?;
                validate_scalar_input(&self.nodes[start..])?;
                let id = format!("tree_join_{}", self.joins);
                let mut bound =
                    keys::condition(Some(&condition), &left.columns, &right.columns, &id, false)?;
                ensure!(
                    !bound.keys.is_empty() && bound.predicate.is_none(),
                    "lateral correlation requires indexable equalities"
                );
                bound.predicate =
                    keys::lateral_predicate(on.as_deref(), &left.columns, &right.columns)?;
                self.join(left, right, bound, kind)
            }
            Tree::Mark {
                left,
                right,
                probe,
                alias,
                condition,
                semijoin,
                quantified,
                has_residual,
                skip,
                distinct,
                cutoff,
            } => {
                let left = self.tree(*left)?;
                self.mark(
                    left,
                    right,
                    subquery::MarkArguments {
                        probe: &probe,
                        alias,
                        condition: condition.as_deref(),
                        semijoin,
                        quantified,
                        has_residual,
                        skip,
                        distinct,
                        cutoff,
                    },
                )
            }
            Tree::Join { left, right, kind, clause } => {
                let left = self.tree(*left)?;
                let right = self.tree(*right)?;
                self.native_join(left, right, kind, clause)
            }
        }
    }
    fn scalar(
        &mut self,
        left: Edge,
        right: Edge,
        (alias, checked, condition): (String, bool, Option<&pg_query::Node>),
    ) -> Result<Edge> {
        let id = format!("tree_join_{}", self.joins);
        let bound = keys::condition(condition, &left.columns, &right.columns, &id, false)?;
        ensure!(
            !checked || bound.predicate.is_none(),
            "scalar correlation requires indexable equality"
        );
        let mut edge = self.join(left, right, bound, Kind::Left)?;
        if checked {
            let Some(Node::LeftJoin { spec, .. }) = self.nodes.last_mut() else {
                anyhow::bail!("missing scalar join");
            };
            let value = ColumnRef {
                name: format!("@{id}_scalar_multiple"),
                right: false,
                oid: 16,
                nullable: false,
                collation: 0,
                modifier: None,
            };
            spec.scalar = Some(value.clone());
            edge.columns.push(Column {
                label: crate::compiler::subquery::MULTIPLE.into(),
                qualifiers: vec![alias],
                value,
                collation: 0,
                modifier: -1,
                unqualified: false,
            });
        }
        Ok(edge)
    }
    fn derived(
        &mut self,
        source: Box<crate::compiler::parser::Parsed>,
        alias: String,
    ) -> Result<Edge> {
        self.derived_checked(source, alias, false)
    }
    fn derived_checked(
        &mut self,
        source: Box<crate::compiler::parser::Parsed>,
        alias: String,
        scalar: bool,
    ) -> Result<Edge> {
        let offset = self.sources.len();
        let prefix = format!("tree_scope_{offset}_");
        let scope = super::derived::scope((source, alias), &prefix, offset, self.contract)?;
        let mut context = scope.ir.clone();
        context.sources.splice(..0, self.sources.iter().cloned());
        context.nodes.splice(..0, self.nodes.iter().cloned());
        let facts = crate::compiler::properties::occurrence(&context, self.contract)?;
        ensure!(
            !scalar || facts.maximum_rows().is_some_and(|maximum| maximum <= 1),
            "scalar subquery cardinality is not proven at most one row"
        );
        let columns = scope
            .ir
            .output
            .columns
            .iter()
            .map(|output| Column {
                label: output.label.clone(),
                qualifiers: if scope.alias.is_empty() {
                    Vec::new()
                } else {
                    vec![scope.alias.clone()]
                },
                value: ColumnRef {
                    collation: facts.collation(&output.column).unwrap_or(0),
                    ..output.column.clone()
                },
                collation: facts.collation(&output.column).unwrap_or(0),
                modifier: facts.modifier(&output.column).unwrap_or(-1),
                unqualified: true,
            })
            .collect();
        self.sources.extend(scope.ir.sources);
        ensure!(self.sources.len() <= 16, "join source occurrence limit exceeded");
        self.nodes.extend(scope.ir.nodes);
        Ok(Edge { id: format!("{prefix}visible"), columns })
    }
    fn source(&mut self, table: crate::compiler::parser::Table) -> Result<Edge> {
        let native = native_source(table, self.contract)?;
        let index = self.sources.len();
        ensure!(index < 16, "join source occurrence limit exceeded");
        if let Some(key) = PrimaryKey::from_relation(index, native.relation) {
            self.primary_keys.push(key);
        }
        let qualifiers = native.table.alias.as_ref().map_or_else(
            || vec![native.relation.schema.clone(), native.relation.table.clone()],
            |alias| vec![alias.clone()],
        );
        let columns = native
            .relation
            .columns
            .iter()
            .map(|column| Column {
                label: column.name.clone(),
                qualifiers: qualifiers.clone(),
                value: ColumnRef {
                    name: field(index, &column.name),
                    right: false,
                    oid: column.oid,
                    nullable: column.nullable,
                    collation: column.collation,
                    modifier: Some(column.modifier).filter(|modifier| *modifier >= 0),
                },
                collation: column.collation,
                modifier: column.modifier,
                unqualified: true,
            })
            .collect();
        self.sources.push(Source {
            schema: native.relation.schema.clone(),
            table: native.relation.table.clone(),
        });
        let id = format!("tree_source_{index}");
        self.nodes.push(Node::Source { id: id.clone(), source: index });
        Ok(Edge { id, columns })
    }
    fn join(
        &mut self,
        mut left: Edge,
        mut right: Edge,
        bound: keys::Bound,
        kind: Kind,
    ) -> Result<Edge> {
        if kind == Kind::Right {
            return self.right_join(left, right, bound);
        }
        let outer = kind != Kind::Inner;
        distinct_qualifiers(&left, &right)?;
        let id = format!("tree_join_{}", self.joins);
        let keys::Bound { keys, computed, predicate } = bound;
        let [left_computed, right_computed] = computed;
        self.map(&mut left, left_computed, &format!("{id}_left_map"));
        self.map(&mut right, right_computed, &format!("{id}_right_map"));
        self.joins += 1;
        let left_key = format!("{id}_left");
        let right_key = format!("{id}_right");
        if outer {
            self.nodes.push(Node::LeftJoinInput {
                id: left_key.clone(),
                input: left.id,
                spec: crate::compiler::left_join::Input {
                    left: true,
                    keys: keys.iter().map(|pair| pair.0.clone()).collect(),
                },
            });
            self.nodes.push(Node::LeftJoinInput {
                id: right_key.clone(),
                input: right.id,
                spec: crate::compiler::left_join::Input {
                    left: false,
                    keys: keys.into_iter().map(|pair| pair.1).collect(),
                },
            });
            let input = format!("{id}_tagged");
            self.nodes.push(Node::Union { id: input.clone(), left: left_key, right: right_key });
            self.nodes.push(Node::LeftJoin {
                id: id.clone(),
                input,
                spec: crate::compiler::left_join::Spec {
                    left: physical_columns(&left.columns),
                    full: kind == Kind::Full,
                    right: physical_columns(&right.columns),
                    predicate: predicate.clone(),
                    scalar: None,
                },
            });
            if kind == Kind::Full {
                for column in &mut left.columns {
                    column.value.nullable = true;
                }
            }
            for column in &mut right.columns {
                column.value.nullable = true;
            }
        } else {
            self.key(left_key.clone(), left.id, keys.iter().map(|pair| pair.0.clone()).collect());
            self.key(right_key.clone(), right.id, keys.into_iter().map(|pair| pair.1).collect());
            self.nodes.push(Node::Join { id: id.clone(), left: left_key, right: right_key });
        }
        let result = if !outer && let Some(predicate) = predicate {
            let filtered = format!("{id}_filtered");
            self.nodes.push(Node::Filter { id: filtered.clone(), input: id, predicate });
            filtered
        } else {
            id
        };
        let mut columns = left.columns;
        columns.extend(right.columns);
        Ok(Edge { id: result, columns })
    }
    fn right_join(&mut self, left: Edge, right: Edge, mut bound: keys::Bound) -> Result<Edge> {
        let width = right.columns.len();
        bound.keys = bound.keys.into_iter().map(|(left, right)| (right, left)).collect();
        bound.computed.swap(0, 1);
        let mut edge = self.join(right, left, bound, Kind::Left)?;
        edge.columns.rotate_left(width);
        Ok(edge)
    }
    fn existence(
        &mut self,
        left: Edge,
        right: Edge,
        names: Vec<(crate::compiler::parser::scalar::Key, crate::compiler::parser::scalar::Key)>,
        anti: bool,
    ) -> Result<Edge> {
        let columns = left.columns.clone();
        let id = format!("tree_join_{}", self.joins);
        let bound = keys::bind(names, &left.columns, &right.columns, &id)?;
        let edge = self.join(left, right, bound, Kind::Left)?;
        let Some(Node::LeftJoin { id, input, .. }) = self.nodes.pop() else {
            anyhow::bail!("missing existence join")
        };
        let Some(Node::Union { id: union, left, right }) = self.nodes.pop() else {
            anyhow::bail!("missing existence tagged union")
        };
        ensure!(union == input, "existence input differs from tagged union");
        let counts = format!("{id}_right_counts");
        let presence = format!("{id}_right_presence");
        self.nodes.push(Node::RightCounts { id: counts.clone(), input: right });
        self.nodes.push(Node::RightPresence { id: presence.clone(), input: counts });
        self.nodes.push(Node::Union { id: union, left, right: presence });
        self.nodes.push(Node::Existence { id: id.clone(), input, anti });
        ensure!(edge.columns.len() > columns.len(), "missing existence source columns");
        Ok(Edge { id, columns })
    }
    fn map(&mut self, edge: &mut Edge, computed: Vec<crate::compiler::scalar::Computed>, id: &str) {
        if !computed.is_empty() {
            self.nodes.push(Node::Map { id: id.into(), input: edge.id.clone(), computed });
            edge.id = id.into();
        }
    }
    fn key(&mut self, id: String, input: String, keys: Vec<ColumnRef>) {
        self.nodes.push(if keys.is_empty() {
            Node::CrossKey { id, input }
        } else {
            Node::EquijoinKey { id, input, keys }
        });
    }
}
fn distinct_qualifiers(left: &Edge, right: &Edge) -> Result<()> {
    ensure!(
        !left.columns.iter().any(|left| right.columns.iter().any(|right| left
            .qualifiers
            .last()
            .is_some_and(|qualifier| right.qualifiers.last() == Some(qualifier)))),
        "duplicate exposed table qualifier"
    );
    Ok(())
}
fn physical_columns(columns: &[Column]) -> Vec<ColumnRef> {
    // A merged USING name and its qualified original may expose the same field.
    let mut seen = std::collections::BTreeSet::new();
    columns
        .iter()
        .filter(|column| seen.insert(&column.value.name))
        .map(|column| column.value.clone())
        .collect()
}
fn resolve<'a>(name: &Name, columns: &'a [Column]) -> Result<&'a Column> {
    let mut matches = columns.iter().filter(|column| {
        Some(&column.label) == name.0.last()
            && match name.0.as_slice() {
                [_] => column.unqualified,
                [qualifier, _] => column.qualifiers.last() == Some(qualifier),
                [schema, table, _] => {
                    column.qualifiers.as_slice() == [schema.clone(), table.clone()]
                }
                _ => false,
            }
    });
    let result =
        matches.next().with_context(|| super::UnknownColumn("unknown join-tree column".into()))?;
    ensure!(matches.next().is_none(), "ambiguous join-tree column");
    Ok(result)
}
