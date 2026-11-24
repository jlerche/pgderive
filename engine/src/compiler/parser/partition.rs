use super::{Name, Table, column, node, optional, target, windows};
use crate::compiler::partition::Function;
use anyhow::{Context, Result, ensure};
use pg_query::{Node, NodeEnum, protobuf as pg};
pub(in crate::compiler) struct Parsed {
    pub source: Source,
    pub expansion: Option<super::expansion::Series>,
    pub targets: Vec<Target>,
    pub visible: usize,
    pub groups: Vec<super::scalar::Key>,
    pub grouping_sets: Option<super::grouping_sets::Sets>,
    pub predicate: Option<crate::compiler::syntax::Expr>,
    pub having: Option<crate::compiler::syntax::Expr>,
}
pub(in crate::compiler) enum Source {
    Unit,
    Join(super::native_join::Tree),
    Native(Table),
    Derived { inner: Box<super::Parsed>, alias: String },
}
#[derive(Clone)]
pub(in crate::compiler) enum Value {
    Typed(Box<Node>),
    Aggregate(Box<Aggregate>),
}
#[derive(Clone)]
pub(in crate::compiler) struct Target {
    pub value: Value,
    pub label: String,
}
#[derive(Clone)]
pub(in crate::compiler) struct Aggregate {
    pub function: crate::compiler::partition::Function,
    pub argument: Option<Argument>,
    pub filter: Option<crate::compiler::syntax::Expr>,
    pub window: Option<Window>,
    pub navigation: Option<super::navigation::Navigation>,
    pub position: Option<Box<Node>>,
    pub string_agg: Option<StringAgg>,
}
#[derive(Clone)]
pub(in crate::compiler) struct StringAgg {
    pub value: Box<Node>,
    pub delimiter: Box<Node>,
    pub order: Vec<(Node, bool, bool)>,
    pub distinct: bool,
}
#[derive(Clone)]
pub(in crate::compiler) enum Argument {
    Column(Name),
    Expression(Box<Node>),
}
#[derive(Clone)]
pub(in crate::compiler) struct Window {
    pub keys: Vec<super::scalar::Key>,
    pub order: Vec<(super::scalar::Key, bool, bool)>,
    pub frame: WindowFrame,
    pub ranking: bool,
    pub peers: Option<bool>,
}
#[derive(Clone)]
pub(in crate::compiler) enum WindowFrame {
    Position(crate::compiler::partition::Frame),
    Range { start: RangeBound, end: RangeBound, exclusion: crate::compiler::partition::Exclusion },
}

#[derive(Clone)]
pub(in crate::compiler) enum RangeBound {
    Unbounded,
    Current,
    Offset { value: Box<Node>, preceding: bool },
}

pub(super) fn parse(select: &pg::SelectStmt, visible: usize) -> Result<Parsed> {
    let (source, expansion) = if select.from_clause.is_empty() {
        (Source::Unit, None)
    } else {
        let [from] = select.from_clause.as_slice() else {
            anyhow::bail!("SELECT requires one source");
        };
        if let NodeEnum::RangeSubselect(derived) = node(from)? {
            let (inner, alias) = super::derived::source_query(derived)?;
            (Source::Derived { inner: Box::new(inner), alias }, None)
        } else if matches!(node(from)?, NodeEnum::JoinExpr(_)) && !super::expansion::eligible(from)?
        {
            (Source::Join(super::native_join::tree(from, &mut 0, 0)?), None)
        } else {
            let (table, expansion) = super::expansion::source(from)?;
            (Source::Native(table), expansion)
        }
    };
    parse_from(select, visible, source, expansion)
}

pub(super) fn parse_from(
    select: &pg::SelectStmt,
    visible: usize,
    source: Source,
    expansion: Option<super::expansion::Series>,
) -> Result<Parsed> {
    ensure!((1..=64).contains(&select.target_list.len()), "partition output count unsupported");
    let windows = windows::Definitions::new(&select.window_clause)?;
    let targets = targets_with_windows(select, &windows)?;
    windows.require_used()?;
    let super::grouping_sets::Grouping { keys: groups, sets: grouping_sets } =
        super::grouping_sets::parse(select, &targets[..visible])?;
    Ok(Parsed {
        source,
        expansion,
        targets,
        visible,
        groups,
        grouping_sets,
        predicate: crate::compiler::syntax::predicate(select.where_clause.as_deref())?,
        having: crate::compiler::syntax::predicate(select.having_clause.as_deref())?,
    })
}
pub(super) fn group_key(value: &Node, visible: &[Target]) -> Result<super::scalar::Key> {
    let NodeEnum::AConst(value) = node(value)? else {
        return super::scalar::key(value);
    };
    let Some(pg::a_const::Val::Ival(value)) = &value.val else {
        anyhow::bail!("GROUP BY constant requires an output ordinal");
    };
    let index = usize::try_from(value.ival)?.checked_sub(1).context("GROUP BY ordinal is zero")?;
    group_target(visible.get(index).context("GROUP BY ordinal exceeds output width")?, index)
}

pub(in crate::compiler) fn group_target(
    target: &Target,
    index: usize,
) -> Result<super::scalar::Key> {
    let Value::Typed(value) = &target.value else {
        anyhow::bail!("GROUP BY cannot reference an aggregate or window target");
    };
    // Bind the selected expression in the input scope.
    Ok(super::scalar::Key::Target(value.clone(), index))
}

pub(super) fn parse_targets(select: &pg::SelectStmt) -> Result<Vec<Target>> {
    targets_with_windows(select, &windows::Definitions::new(&select.window_clause)?)
}

fn targets_with_windows(
    select: &pg::SelectStmt,
    windows: &windows::Definitions<'_>,
) -> Result<Vec<Target>> {
    select.target_list.iter().map(|value| target_with_windows(value, windows)).collect()
}

pub(in crate::compiler) fn parse_target(value: &Node) -> Result<Target> {
    target_with_windows(value, &windows::Definitions::default())
}

fn target_with_windows(value: &Node, windows: &windows::Definitions<'_>) -> Result<Target> {
    let NodeEnum::ResTarget(output) = node(value)? else {
        anyhow::bail!("unsupported target");
    };
    ensure!(output.indirection.is_empty(), "output indirection unsupported");
    let expression = target(value)?;
    let (value, label) = if let NodeEnum::FuncCall(call) = node(expression)? {
        let name = super::expressions::names(&call.funcname)?.0;
        if let Some((name, function)) = super::expressions::builtin_name(&name)
            .and_then(|name| aggregate_function(name).map(|function| (name, function)))
        {
            (Value::Aggregate(Box::new(aggregate(call, function, windows)?)), name.to_owned())
        } else {
            (
                Value::Typed(Box::new(expression.clone())),
                name.last().context("missing function name")?.clone(),
            )
        }
    } else {
        let label = super::label::output(expression)?;
        (Value::Typed(Box::new(expression.clone())), label)
    };
    Ok(Target { value, label: if output.name.is_empty() { label } else { output.name.clone() } })
}
fn group_function(name: &str) -> Option<Function> {
    Some(match name {
        "count" => Function::Count,
        "sum" => Function::Sum,
        "string_agg" => Function::StringAgg,
        "avg" => Function::Average,
        "min" => Function::Min,
        "max" => Function::Max,
        "bool_and" | "every" => Function::BoolAnd,
        "bool_or" => Function::BoolOr,
        _ => return None,
    })
}

pub(in crate::compiler) fn group_aggregate(value: &Node) -> bool {
    let Some(NodeEnum::FuncCall(call)) = &value.node else { return false };
    call.over.is_none()
        && super::expressions::names(&call.funcname).ok().is_some_and(|name| {
            super::expressions::builtin_name(&name.0).and_then(group_function).is_some()
        })
}

fn aggregate_function(name: &str) -> Option<Function> {
    group_function(name).or(match name {
        "rank" => Some(Function::Rank),
        "dense_rank" => Some(Function::DenseRank),
        "row_number" => Some(Function::RowNumber),
        "ntile" => Some(Function::Ntile),
        "percent_rank" => Some(Function::PercentRank),
        "cume_dist" => Some(Function::CumeDist),
        "lag" => Some(Function::Lag),
        "lead" => Some(Function::Lead),
        "first_value" => Some(Function::FirstValue),
        "last_value" => Some(Function::LastValue),
        "nth_value" => Some(Function::NthValue),
        _ => None,
    })
}

fn distinct_function(function: Function, call: &pg::FuncCall) -> Result<Function> {
    ensure!(call.over.is_none() && !call.agg_star, "unsupported aggregate modifier");
    Ok(match function {
        Function::Count => Function::CountDistinct,
        Function::Sum => Function::SumDistinct,
        Function::Average => Function::AverageDistinct,
        Function::Min => Function::MinDistinct,
        Function::Max => Function::MaxDistinct,
        // Boolean results are invariant to duplicate inputs.
        Function::BoolAnd | Function::BoolOr => function,
        _ => anyhow::bail!("unsupported aggregate modifier"),
    })
}

fn aggregate(
    call: &pg::FuncCall,
    function: Function,
    windows: &windows::Definitions<'_>,
) -> Result<Aggregate> {
    if matches!(function, Function::StringAgg) {
        return string_agg(call, windows);
    }
    let function = if call.agg_distinct { distinct_function(function, call)? } else { function };
    ensure!(
        !call.agg_within_group
            && !call.func_variadic
            && call.agg_order.is_empty()
            && call.funcformat == i32::from(pg::CoercionForm::CoerceExplicitCall),
        "unsupported aggregate modifier"
    );
    let ranking = function.ranking();
    let navigation = if matches!(function, Function::Lag | Function::Lead) {
        Some(super::navigation::parse(call)?)
    } else {
        None
    };
    let position = integer_window_argument(call, &function)?;
    let argument = if let Some(navigation) = &navigation {
        Some(Argument::Column(navigation.argument.clone()))
    } else if ranking {
        ensure!(
            call.over.is_some()
                && (call.args.is_empty() || position.is_some())
                && !call.agg_star
                && call.agg_filter.is_none(),
            "ranking requires OVER and disallows star and FILTER"
        );
        None
    } else if call.agg_star {
        ensure!(matches!(function, Function::Count) && call.args.is_empty(), "star requires COUNT");
        None
    } else {
        let argument = match call.args.as_slice() {
            [argument] => argument,
            [argument, _] if position.is_some() => argument,
            _ => anyhow::bail!("aggregate requires one scalar argument"),
        };
        if matches!(node(argument)?, NodeEnum::ColumnRef(_)) {
            Some(Argument::Column(column(argument)?))
        } else {
            Some(Argument::Expression(Box::new(argument.clone())))
        }
    };
    Ok(Aggregate {
        argument,
        filter: crate::compiler::syntax::predicate(call.agg_filter.as_deref())?,
        window: call
            .over
            .as_deref()
            .map(|value| {
                let value = windows.resolve(value)?;
                window(value, ranking || navigation.is_some())
            })
            .transpose()?,
        function,
        navigation,
        position: position.cloned().map(Box::new),
        string_agg: None,
    })
}
fn string_agg(call: &pg::FuncCall, windows: &windows::Definitions<'_>) -> Result<Aggregate> {
    ensure!(
        !call.agg_within_group
            && !call.func_variadic
            && !call.agg_star
            && call.funcformat == i32::from(pg::CoercionForm::CoerceExplicitCall),
        "unsupported STRING_AGG modifier"
    );
    let [value, delimiter] = call.args.as_slice() else {
        anyhow::bail!("STRING_AGG requires a value and delimiter");
    };
    let window = if let Some(over) = call.over.as_deref() {
        ensure!(
            !call.agg_distinct && call.agg_order.is_empty(),
            "window STRING_AGG disallows DISTINCT and aggregate ORDER BY"
        );
        Some(window(windows.resolve(over)?, false)?)
    } else {
        None
    };
    let order = call
        .agg_order
        .iter()
        .map(|sort| {
            let (value, descending, nulls_first) = aggregate_sort_expression(sort)?;
            Ok((value.clone(), descending, nulls_first))
        })
        .collect::<Result<_>>()?;
    Ok(Aggregate {
        function: Function::StringAgg,
        argument: None,
        filter: crate::compiler::syntax::predicate(call.agg_filter.as_deref())?,
        window,
        navigation: None,
        position: None,
        string_agg: Some(StringAgg {
            value: Box::new(value.clone()),
            delimiter: Box::new(delimiter.clone()),
            order,
            distinct: call.agg_distinct,
        }),
    })
}
fn aggregate_sort_expression(value: &Node) -> Result<(&Node, bool, bool)> {
    let NodeEnum::SortBy(sort) = node(value)? else {
        anyhow::bail!("invalid aggregate ordering");
    };
    if sort.use_op.is_empty() {
        return sort_expression(value);
    }
    let names = super::expressions::names(&sort.use_op)?.0;
    let descending = match super::expressions::builtin_name(&names) {
        Some("<") => false,
        Some(">") => true,
        _ => anyhow::bail!("unsupported aggregate sort operator"),
    };
    let nulls_first = match pg::SortByNulls::try_from(sort.sortby_nulls)? {
        pg::SortByNulls::SortbyNullsDefault => descending,
        pg::SortByNulls::SortbyNullsFirst => true,
        pg::SortByNulls::SortbyNullsLast => false,
        pg::SortByNulls::Undefined => anyhow::bail!("unsupported NULL ordering"),
    };
    Ok((optional(sort.node.as_deref())?, descending, nulls_first))
}
fn integer_window_argument<'a>(
    call: &'a pg::FuncCall,
    function: &Function,
) -> Result<Option<&'a Node>> {
    if matches!(function, Function::Ntile) {
        let [buckets] = call.args.as_slice() else {
            anyhow::bail!("NTILE requires a bucket count");
        };
        return Ok(Some(buckets));
    }
    if !function.frame_value() {
        return Ok(None);
    }
    ensure!(
        call.over.is_some() && !call.agg_star && call.agg_filter.is_none(),
        "frame value functions require OVER and disallow star and FILTER"
    );
    if matches!(function, Function::NthValue) {
        let [_, position] = call.args.as_slice() else {
            anyhow::bail!("NTH_VALUE requires a value and position");
        };
        return Ok(Some(position));
    }
    Ok(None)
}
pub(super) fn window(spec: windows::Spec<'_>, ranking: bool) -> Result<Window> {
    use crate::compiler::partition::Exclusion;
    // PostgreSQL 17 parsenodes.h. EXCLUDE NO OTHERS has no option bit.
    const EXCLUDE_CURRENT_ROW: i32 = 0x08000;
    const EXCLUDE_GROUP: i32 = 0x10000;
    const EXCLUDE_TIES: i32 = 0x20000;
    const EXCLUSIONS: i32 = EXCLUDE_CURRENT_ROW | EXCLUDE_GROUP | EXCLUDE_TIES;
    let value = spec.frame;
    let exclusion = match value.frame_options & EXCLUSIONS {
        0 => Exclusion::None,
        EXCLUDE_CURRENT_ROW => Exclusion::Current,
        EXCLUDE_GROUP => Exclusion::Group,
        EXCLUDE_TIES => Exclusion::Ties,
        _ => anyhow::bail!("invalid window frame exclusion"),
    };
    ensure!(
        value.frame_options & (2 | 4 | 8) != 0
            && value.frame_options
                & !(1
                    | 2
                    | 4
                    | 8
                    | 16
                    | 32
                    | 256
                    | 512
                    | 1024
                    | 2048
                    | 4096
                    | 8192
                    | 16384
                    | EXCLUSIONS)
                == 0,
        "unsupported window frame"
    );
    let peers =
        if value.frame_options & 4 != 0 { None } else { Some(value.frame_options & 8 != 0) };
    let keys = spec.partition.iter().map(super::scalar::key).collect::<Result<_>>()?;
    let order: Vec<_> = spec.order.iter().map(sort_key).collect::<Result<_>>()?;
    ensure!(peers != Some(true) || !order.is_empty(), "GROUPS requires ORDER BY");
    let frame =
        if peers == Some(false) && (value.start_offset.is_some() || value.end_offset.is_some()) {
            ensure!(order.len() == 1, "RANGE offsets require exactly one ORDER BY expression");
            WindowFrame::Range {
                start: range_bound(value.frame_options, value.start_offset.as_deref(), true)?,
                end: range_bound(value.frame_options, value.end_offset.as_deref(), false)?,
                exclusion,
            }
        } else {
            let start = bound(value.frame_options, value.start_offset.as_deref(), true)?;
            let end = bound(value.frame_options, value.end_offset.as_deref(), false)?;
            WindowFrame::Position(crate::compiler::partition::Frame { start, end, exclusion })
        };
    Ok(Window { keys, order, frame, ranking, peers: if ranking { None } else { peers } })
}

fn range_bound(flags: i32, offset: Option<&Node>, start: bool) -> Result<RangeBound> {
    if let Some(value) = offset {
        return Ok(RangeBound::Offset {
            value: Box::new(value.clone()),
            preceding: flags & if start { 2048 } else { 4096 } != 0,
        });
    }
    Ok(if bound(flags, None, start)?.is_none() {
        RangeBound::Unbounded
    } else {
        RangeBound::Current
    })
}

fn sort_key(value: &Node) -> Result<(super::scalar::Key, bool, bool)> {
    let (value, descending, nulls_first) = sort_expression(value)?;
    Ok((super::scalar::key(value)?, descending, nulls_first))
}
pub(super) fn sort_expression(value: &Node) -> Result<(&Node, bool, bool)> {
    let NodeEnum::SortBy(sort) = node(value)? else {
        anyhow::bail!("invalid window order");
    };
    ensure!(sort.use_op.is_empty(), "custom sort operators unsupported");
    let descending = match pg::SortByDir::try_from(sort.sortby_dir)? {
        pg::SortByDir::SortbyDefault | pg::SortByDir::SortbyAsc => false,
        pg::SortByDir::SortbyDesc => true,
        _ => anyhow::bail!("unsupported ordering"),
    };
    let nulls_first = match pg::SortByNulls::try_from(sort.sortby_nulls)? {
        pg::SortByNulls::SortbyNullsDefault => descending,
        pg::SortByNulls::SortbyNullsFirst => true,
        pg::SortByNulls::SortbyNullsLast => false,
        pg::SortByNulls::Undefined => anyhow::bail!("unsupported NULL ordering"),
    };
    Ok((optional(sort.node.as_deref())?, descending, nulls_first))
}
fn bound(flags: i32, offset: Option<&Node>, start: bool) -> Result<Option<i64>> {
    if flags & if start { 32 } else { 256 } != 0 {
        return Ok(None);
    }
    if flags & if start { 512 } else { 1024 } != 0 {
        return Ok(Some(0));
    }
    let preceding = flags & if start { 2048 } else { 4096 } != 0;
    let following = flags & if start { 8192 } else { 16384 } != 0;
    ensure!(preceding || following, "unsupported frame boundary");
    let NodeEnum::AConst(value) = node(optional(offset)?)? else {
        anyhow::bail!("frame offset requires nonnegative integer constant");
    };
    let Some(pg::a_const::Val::Ival(value)) = &value.val else {
        anyhow::bail!("frame offset requires integer");
    };
    ensure!(value.ival >= 0, "negative frame offset");
    Ok(Some(if preceding { -i64::from(value.ival) } else { i64::from(value.ival) }))
}

pub(super) fn sort(value: &Node) -> Result<(Name, bool, bool)> {
    let (key, descending, nulls_first) = sort_key(value)?;
    let super::scalar::Key::Column(name) = key else {
        anyhow::bail!("lookup ordering requires native columns")
    };
    Ok((name, descending, nulls_first))
}
