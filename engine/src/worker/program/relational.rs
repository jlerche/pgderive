use crate::{
    catalog::Deltas,
    compiler::{
        Compiled, Projected,
        relational::{Node, Relational, field},
    },
    engine::{
        Batch,
        dataflow::{Project, TimedBatch},
        execution::EvaluationFailed,
        plan::{
            self, Plan, Settings,
            relational::{Operator, Operators, Relational as Circuit},
        },
    },
    source::Contract,
    transaction::Row,
    weighted,
};
use anyhow::{Context, Result, ensure};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
pub(in crate::worker) type Key = crate::engine::value::Value<Vec<String>>;
pub(in crate::worker) type Inputs = TimedBatch<Vec<crate::engine::execution::Sealed<Key, Row>>>;
pub(in crate::worker) type Query = Circuit<Key, Row>;
#[cfg(test)]
pub(in crate::worker) fn build(
    contract: &Contract,
    compiled: &Compiled,
    settings: &Settings,
) -> Result<Query> {
    let ir = compiled.relational();
    Query::new(plan(contract, compiled, ir)?, operators(ir, settings)?, settings)
}
/// Bind only an imported `PostgreSQL` snapshot and complete ordered CDC transactions.
/// Generic/manual weighted callers must use `build`, retaining strict validation.
pub(in crate::worker) fn build_committed(
    contract: &Contract,
    compiled: &Compiled,
    settings: &Settings,
) -> Result<Query> {
    let ir = compiled.relational();
    let certified =
        crate::compiler::properties::Analysis::infer(contract, ir)?.committed_statistics(ir)?;
    Query::from_source_keys(
        declared_plan(contract, compiled, ir, &certified)?,
        operators(ir, settings)?,
        settings,
        certified,
    )
}
pub(in crate::worker) fn committed_plan(contract: &Contract, compiled: &Compiled) -> Result<Plan> {
    let ir = compiled.relational();
    declared_plan(
        contract,
        compiled,
        ir,
        &crate::compiler::properties::Analysis::infer(contract, ir)?.committed_statistics(ir)?,
    )
}
fn operators(ir: &Relational, settings: &Settings) -> Result<Operators<Key, Row>> {
    let native = crate::engine::value::NativeBudget::with_capacity(
        settings.limits.native_cache_bytes,
        settings.capacity.as_ref().map(|capacity| capacity.cache.clone()),
    );
    let mut operators = Operators::new();
    for node in &ir.nodes {
        if let Some(operator) = bind(node, &ir.output, settings, &native)? {
            operators.insert(node.id().to_owned(), operator);
        }
    }
    Ok(operators)
}

fn bind(
    node: &Node,
    projected: &Projected,
    settings: &Settings,
    native: &std::sync::Arc<crate::engine::value::NativeBudget>,
) -> Result<Option<Operator<Key, Row>>> {
    Ok(Some(match node {
        Node::Source { .. } | Node::Union { .. } => return Ok(None),
        Node::Empty { .. } => Operator::Project(super::bindings::empty()),
        Node::Sorted { .. } => anyhow::bail!("sort marker survived planning"),
        Node::Values { .. } => anyhow::bail!("VALUES survived constant planning"),
        Node::Constant { rows, .. } => Operator::Constant(Batch::from_updates(
            rows.iter().cloned().map(|row| ((Key::new(), row), 1)),
        )?),
        Node::PrefixInput { spec, .. } => Operator::Project(super::prefix::input(spec)),
        Node::PrefixStatistics { spec, .. } => {
            Operator::IndexedStatistics(super::prefix::statistics(spec, native.clone()))
        }
        Node::PrefixWindow { spec, .. } => {
            Operator::Window(super::prefix::window(spec, native.clone()))
        }
        Node::LookupInput { spec, .. } => Operator::Project(super::lookup::input(spec)),
        Node::Lookup { spec, .. } => Operator::Partition(lookup_operator(spec, settings)),
        Node::Expand { series, .. } => Operator::Expand(expand(series)),
        Node::Filter { predicate, .. } => Operator::Project(filter(predicate)),
        Node::Map { computed, .. } => Operator::Project(map(computed)),
        Node::PartitionBy { keys, .. } => Operator::Project(partition_by(keys, native.clone())),
        Node::Rebind { fields, .. } => Operator::Project(super::bindings::rebind(fields)),
        Node::CrossKey { .. } => Operator::Project(super::bindings::cross_key()),
        Node::EquijoinKey { keys, .. } => Operator::Project(super::bindings::key_by(keys)),
        Node::Join { .. } => Operator::Join(join_map()),
        Node::BandInput { column, .. } => Operator::Project(super::band_join::input(column)),
        Node::BandJoin { offsets, .. } => Operator::Window(super::band_join::operator(*offsets)),
        Node::Partition { spec, .. } => Operator::Partition(partition_operator(spec, settings)),
        Node::Output { .. } => Operator::Project(output(projected)),
        Node::SetDistinct { columns, .. } => {
            Operator::Group(super::group_cursor::distinct(columns))
        }
        Node::SetTag { left, .. } => Operator::Project(super::setop::tag(*left)),
        Node::SetOperation { spec, .. } => Operator::Group(super::setop::operator(spec)),
        Node::RightCounts { .. } => Operator::Statistics(super::membership_counts::counts()),
        Node::RightPresence { .. } => Operator::Project(super::membership_counts::presence()),
        Node::Mark { spec, .. } => Operator::Group(super::subquery::mark(spec)),
        Node::Existence { anti, .. } => Operator::Group(super::group_cursor::existence(*anti)),
        Node::LeftJoinInput { spec, .. } => Operator::Project(super::left_join::input(spec)),
        Node::LeftJoin { spec, .. } => Operator::Group(super::group_cursor::left_join(spec)?),
        Node::DistinctInput { .. }
        | Node::DistinctCounts { .. }
        | Node::DistinctMembership { .. }
        | Node::Statistics { .. }
        | Node::Finalize { .. } => return bind_statistics(node, native),
        Node::TopKInput { .. }
        | Node::TopK { .. }
        | Node::OrderedInput { .. }
        | Node::OrderedFirst { .. }
        | Node::OrderedGroup { .. }
        | Node::OrderedFinalize { .. } => return bind_ordered(node),
    }))
}
fn bind_statistics(
    node: &Node,
    native: &std::sync::Arc<crate::engine::value::NativeBudget>,
) -> Result<Option<Operator<Key, Row>>> {
    Ok(Some(match node {
        Node::DistinctInput { spec, .. } => {
            Operator::Expand(super::distinct_statistics::input(spec))
        }
        Node::DistinctCounts { spec, .. } => {
            Operator::Statistics(super::distinct_statistics::counts(spec))
        }
        Node::DistinctMembership { spec, .. } => {
            Operator::Project(super::distinct_statistics::membership(spec))
        }
        Node::Statistics { spec, .. } => {
            Operator::Statistics(super::statistics::operator(spec, native.clone()))
        }
        Node::Finalize { spec, .. } => {
            Operator::Project(super::statistics::finalize(spec, native.clone()))
        }
        _ => return Ok(None),
    }))
}
fn bind_ordered(node: &Node) -> Result<Option<Operator<Key, Row>>> {
    Ok(Some(match node {
        Node::TopKInput { spec, .. } => Operator::Project(super::topk::input(spec)),
        Node::TopK { spec, .. } => Operator::Ordered(super::topk::operator(spec)),
        Node::OrderedInput { spec, .. } => Operator::Expand(super::ordered::input(spec)),
        Node::OrderedFirst { spec, .. } => Operator::Ordered(super::ordered::first(spec)),
        Node::OrderedGroup { .. } => Operator::Project(super::ordered::group()),
        Node::OrderedFinalize { spec, .. } => Operator::Partition(super::ordered::finalize(spec)),
        _ => return Ok(None),
    }))
}
fn partition_operator(
    spec: &crate::compiler::partition::Partition,
    settings: &Settings,
) -> crate::engine::dataflow::Partition<Key, Row> {
    let spec = spec.clone();
    let limits = settings.limits;
    crate::engine::dataflow::Partition::new_zero_preserving(
        move |_: &Key, rows: &Batch<(), Row>, work| {
            super::partition::evaluate(&spec, rows, (limits, work))
        },
    )
}
fn lookup_operator(
    spec: &crate::compiler::lookup::Lookup,
    settings: &Settings,
) -> crate::engine::dataflow::Partition<Key, Row> {
    let spec = spec.clone();
    let limits = settings.limits;
    crate::engine::dataflow::Partition::new_zero_preserving(
        move |_: &Key, rows: &Batch<(), Row>, work| {
            super::lookup::evaluate(&spec, rows, limits, work)
        },
    )
}

fn output(output: &Projected) -> Project<Key, Row, Key, Row> {
    let output = output.clone();
    Project::new(move |_: &Key, row: &Row| {
        let selected = output
            .columns
            .iter()
            .map(|column| {
                let name = &column.column.name;
                Ok((name.clone(), row.get(name).context("missing output column")?.clone()))
            })
            .collect::<Result<Row>>()?;
        Ok(Some((Key::new(), selected)))
    })
}

fn filter(predicate: &crate::compiler::Predicate) -> Project<Key, Row, Key, Row> {
    let predicate = predicate.clone();
    Project::filter(move |_: &Key, row: &Row| predicate.qualifies(row))
}

fn expand(
    series: &crate::compiler::expansion::Series,
) -> crate::engine::dataflow::Expand<Key, Row, Key, Row> {
    use crate::compiler::expansion::{FIELD, ORDINAL};
    let series = series.clone();
    crate::engine::dataflow::Expand::new(move |key: &Key, row: &Row, emit| {
        for (value, ordinal) in series.values() {
            let mut expanded = row.clone();
            ensure!(
                expanded.insert(FIELD.into(), Some(value.to_string())).is_none(),
                "duplicate generated series field"
            );
            if series.ordinality {
                ensure!(
                    expanded.insert(ORDINAL.into(), Some(ordinal.to_string())).is_none(),
                    "duplicate generated ordinality"
                );
            }
            emit((key.clone(), expanded))?;
        }
        Ok(())
    })
}

fn join_map() -> Project<Key, (Row, Row), Key, Row> {
    Project::new(|key: &Key, pair: &(Row, Row)| {
        Ok(Some((key.clone(), joined_row(&pair.0, &pair.1)?)))
    })
}

pub(super) fn joined_row(left: &Row, right: &Row) -> Result<Row> {
    let mut row = left.clone();
    for (name, value) in right {
        ensure!(row.insert(name.clone(), value.clone()).is_none(), "duplicate joined field");
    }
    Ok(row)
}

pub(in crate::worker) fn map(
    computed: &[crate::compiler::scalar::Computed],
) -> Project<Key, Row, Key, Row> {
    let groups = computed_groups(computed);
    Project::new(move |key: &Key, row: &Row| {
        let mut mapped = row.clone();
        for group in &groups {
            group.evaluate(row, &mut mapped)?;
        }
        Ok(Some((key.clone(), mapped)))
    })
}

enum ComputedGroup {
    Single(crate::compiler::scalar::Computed),
    Shared { argument: crate::compiler::Typed, fields: Vec<(String, crate::compiler::Predicate)> },
}

fn computed_groups(computed: &[crate::compiler::scalar::Computed]) -> Vec<ComputedGroup> {
    let mut groups = Vec::new();
    let mut values = computed.iter().peekable();
    while let Some(first) = values.next() {
        let Some((guard, argument)) = first.expression.guarded_argument() else {
            groups.push(ComputedGroup::Single(first.clone()));
            continue;
        };
        let mut fields = Vec::new();
        while let Some(next) = values.peek() {
            let Some((guard, input)) = next.expression.guarded_argument() else { break };
            if input != argument {
                break;
            }
            fields.push((next.column.name.clone(), guard));
            values.next();
        }
        if fields.is_empty() {
            groups.push(ComputedGroup::Single(first.clone()));
        } else {
            fields.insert(0, (first.column.name.clone(), guard));
            groups.push(ComputedGroup::Shared { argument: argument.clone(), fields });
        }
    }
    groups
}

impl ComputedGroup {
    fn evaluate(&self, row: &Row, mapped: &mut Row) -> Result<()> {
        match self {
            Self::Single(value) => {
                insert_computed(mapped, &value.column.name, value.expression.evaluate(row)?)
            }
            Self::Shared { argument, fields } => evaluate_shared(argument, fields, row, mapped),
        }
    }
}

fn evaluate_shared(
    argument: &crate::compiler::Typed,
    fields: &[(String, crate::compiler::Predicate)],
    row: &Row,
    mapped: &mut Row,
) -> Result<()> {
    let mut cached = None;
    for (name, guard) in fields {
        let value = if guard.qualifies(row).map_err(EvaluationFailed::classify)? {
            if cached.is_none() {
                cached = Some(argument.evaluate(row)?);
            }
            cached.clone().flatten()
        } else {
            None
        };
        insert_computed(mapped, name, value)?;
    }
    Ok(())
}

fn insert_computed(mapped: &mut Row, name: &str, value: Option<String>) -> Result<()> {
    ensure!(mapped.insert(name.into(), value).is_none(), "duplicate computed field");
    Ok(())
}

#[cfg(test)]
pub(in crate::worker) fn plan(
    contract: &Contract,
    compiled: &Compiled,
    ir: &Relational,
) -> Result<Plan> {
    declared_plan(contract, compiled, ir, &BTreeSet::new())
}
fn declared_plan(
    contract: &Contract,
    compiled: &Compiled,
    ir: &Relational,
    certified: &BTreeSet<String>,
) -> Result<Plan> {
    contract.validate()?;
    let identity =
        format!("{:x}", Sha256::digest(serde_json::to_vec(&(contract, compiled, certified))?));
    // v4 requires authenticated payload-byte summaries; all older registrations
    // must rebuild rather than opening a mixture of physical codecs.
    let revision =
        if certified.is_empty() { "relational-additive-v4" } else { "source-key-statistics-v4" };
    let Some(Node::Output { id: output, .. }) = ir.nodes.last() else {
        anyhow::bail!("relational program must end in an output node");
    };
    let schema = |id: &str| format!("{revision}:{identity}:{id}");
    let nodes: Vec<_> = ir.nodes.iter().map(|node| node.declaration(&schema)).collect();
    let sources = ir
        .nodes
        .iter()
        .filter_map(|node| match node {
            Node::Source { id, source } => {
                Some(plan::Source { id: format!("source_{source}"), schema: schema(id) })
            }
            _ => None,
        })
        .collect();
    let mut maintained = BTreeMap::new();
    for node in &nodes {
        let inputs = match node.kind {
            plan::Kind::Join | plan::Kind::Window => node.inputs.as_slice(),
            plan::Kind::Statistics if certified.contains(&node.id) => {
                maintained.insert(node.id.clone(), node.id.clone());
                &[]
            }
            plan::Kind::Statistics | plan::Kind::Ordered | plan::Kind::Aggregate => {
                maintained.insert(node.id.clone(), node.id.clone());
                node.inputs.as_slice()
            }
            _ => continue,
        };
        for id in inputs {
            maintained.insert(id.clone(), id.clone());
        }
    }
    maintained.insert("output".into(), output.clone());
    let arrangements = maintained
        .into_iter()
        .map(|(id, node)| plan::Arrangement { id, schema: schema(&node), node })
        .collect();
    Plan::new(plan::Definition {
        revision: format!("{revision}:{identity}"),
        sources,
        nodes,
        arrangements,
        outputs: vec![output.clone()],
    })
}
fn visit_sources(
    batch: &weighted::Batch,
    ir: &Relational,
    mut visit: impl FnMut(usize, Key, Row, i64) -> Result<()>,
) -> Result<()> {
    for (ordinal, source) in ir
        .nodes
        .iter()
        .filter_map(|node| match node {
            Node::Source { source, .. } => Some(*source),
            _ => None,
        })
        .enumerate()
    {
        let relation = ir.sources.get(source).context("missing relational source")?;
        for update in &batch.updates {
            if update.tuple.schema == relation.schema && update.tuple.table == relation.table {
                let row = update
                    .tuple
                    .row
                    .iter()
                    .filter(|(name, _)| ir.projection[source].contains(*name))
                    .map(|(name, value)| (field(source, name), value.clone()))
                    .collect();
                visit(ordinal, Key::new(), row, update.weight)?;
            }
        }
    }
    Ok(())
}
pub(in crate::worker) fn chunk(
    batch: &weighted::Batch,
    ir: &Relational,
) -> Result<Vec<Batch<Key, Row>>> {
    let count = ir.nodes.iter().filter(|n| matches!(n, Node::Source { .. })).count();
    let mut rows = vec![Vec::new(); count];
    visit_sources(batch, ir, |source, key, row, weight| {
        rows[source].push(((key, row), weight));
        Ok(())
    })?;
    rows.into_iter().map(Batch::from_updates).collect()
}
pub(in crate::worker) struct Input {
    pending: crate::engine::execution::OpenInput<Key, Row>,
}
impl Input {
    pub(in crate::worker) fn new(
        ir: &Relational,
        limits: crate::engine::execution::Limits,
    ) -> Result<Self> {
        let count = ir.nodes.iter().filter(|node| matches!(node, Node::Source { .. })).count();
        Ok(Self { pending: crate::engine::execution::OpenInput::new(count, limits)? })
    }
    pub(in crate::worker) fn append(
        &mut self,
        batch: &weighted::Batch,
        ir: &Relational,
    ) -> Result<()> {
        visit_sources(batch, ir, |source, key, row, weight| {
            self.pending.push(source, key, row, weight)
        })
    }
    pub(in crate::worker) fn seal(self, time: u64) -> Result<Inputs> {
        self.pending.seal(time)
    }
}
#[cfg(test)]
pub(in crate::worker) fn inputs(
    batch: &weighted::Batch,
    ir: &Relational,
    time: u64,
) -> Result<Inputs> {
    let mut input = Input::new(ir, crate::engine::execution::Limits::default())?;
    input.append(batch, ir)?;
    input.seal(time)
}
pub(in crate::worker) async fn deltas(
    query: &Query,
    batch: &Batch<Key, Row>,
    output: &Projected,
) -> Result<Deltas> {
    let _workspace = query.workspaces().acquire().await?;
    let updates = batch
        .iter()
        .map(|((_, row), weight)| Ok((((), output.row(row)?), *weight)))
        .collect::<Result<Vec<_>>>()?;
    Deltas::bag(&Batch::from_updates(updates)?)
}

fn partition_by(
    keys: &[crate::compiler::ColumnRef],
    native: std::sync::Arc<crate::engine::value::NativeBudget>,
) -> Project<Key, Row, Key, Row> {
    let keys = keys.to_vec();
    let codec = super::keys::GroupCodec::new(native);
    Project::new(move |_: &Key, row: &Row| {
        let values = keys
            .iter()
            .map(|key| {
                row.get(&key.name)
                    .context("missing partition key")?
                    .as_deref()
                    .map(|v| {
                        if key.oid == 1700 {
                            crate::numeric::Numeric::parse(v).map(|v| v.key())
                        } else if key.oid == 1186 {
                            let (category, duration) =
                                crate::temporal::Interval::parse(v)?.duration_key();
                            Ok(format!("{category}:{duration}"))
                        } else {
                            Ok(v.to_owned())
                        }
                    })
                    .transpose()
            })
            .collect::<Result<Vec<_>>>()?;
        let key = codec.group(values)?;
        Ok(Some((key, row.clone())))
    })
}

#[cfg(test)]
pub(in crate::worker) fn build_scanned(
    contract: &Contract,
    compiled: &Compiled,
    settings: &Settings,
) -> Result<Query> {
    if compiled.relational.nodes.iter().any(|node| matches!(node, Node::PrefixWindow { .. })) {
        return build_scanned(contract, &scan_prefix(compiled), settings);
    }
    let ir = compiled.relational();
    let mut operators = operators(ir, settings)?;
    for node in &ir.nodes {
        if let Node::Partition { id, spec, .. } = node {
            let spec = spec.clone();
            let limits = settings.limits;
            operators.insert(
                id.clone(),
                Operator::Partition(crate::engine::dataflow::Partition::new_zero_preserving(
                    move |_, rows, work| {
                        super::partition::evaluate_scan(&spec, rows, (limits, work))
                    },
                )),
            );
        }
    }
    for node in &ir.nodes {
        let (id, operator) = match node {
            Node::SetDistinct { id, columns, .. } => (id, super::membership::distinct(columns)),
            Node::Existence { id, anti, .. } => {
                (id, super::membership::existence(*anti, settings.limits))
            }
            Node::LeftJoin { id, spec, .. } if spec.scalar.is_none() => {
                (id, super::left_join::operator(spec, settings.limits))
            }
            _ => continue,
        };
        operators.insert(id.clone(), Operator::Partition(operator));
    }
    Query::new(plan(contract, compiled, ir)?, operators, settings)
}

#[cfg(test)]
pub(in crate::worker) fn scan_prefix(compiled: &Compiled) -> Compiled {
    let mut baseline = compiled.clone();
    let inputs = baseline
        .relational
        .nodes
        .iter()
        .filter_map(|node| {
            if let Node::PrefixInput { id, input, .. } = node {
                Some((id.clone(), input.clone()))
            } else {
                None
            }
        })
        .collect::<BTreeMap<_, _>>();
    baseline.relational.nodes = baseline
        .relational
        .nodes
        .into_iter()
        .filter_map(|node| match node {
            Node::PrefixInput { .. } | Node::PrefixStatistics { .. } => None,
            Node::PrefixWindow { id, left, spec, .. } => Some(Node::Partition {
                id,
                input: inputs.get(&left).cloned().unwrap_or(left),
                spec,
            }),
            other => Some(other),
        })
        .collect();
    baseline
}
