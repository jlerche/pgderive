//! Narrow native DISTINCT and equality-correlated existence composition.
use super::{
    Parsed,
    native_join::{self, Tree},
    node, optional,
};
use anyhow::{Result, ensure};
use pg_query::{Node, NodeEnum, protobuf as pg};

pub(super) fn parse(select: &pg::SelectStmt, visible: usize) -> Result<Option<Parsed>> {
    let distinct = !select.distinct_clause.is_empty();
    if distinct {
        ensure!(
            select.distinct_clause.len() == 1 && select.distinct_clause[0].node.is_none(),
            "DISTINCT ON unsupported"
        );
    }
    let existence = select.where_clause.as_deref().map(exists).transpose()?.flatten();
    if !distinct && existence.is_none() {
        return Ok(None);
    }
    let mut checked = select.clone();
    checked.distinct_clause.clear();
    super::validate_query(&checked)?;
    if existence.is_some() {
        checked.where_clause = None;
    }
    let mut parsed = super::partition::parse(&checked, visible)?;
    if let Some((query, anti)) = existence {
        parsed.source = super::partition::Source::Join(existence_source(select, query, anti)?);
    }
    Ok(Some(Parsed::Membership { parsed, distinct }))
}
fn existence_source(select: &pg::SelectStmt, query: &pg::SelectStmt, anti: bool) -> Result<Tree> {
    let query = prepare_existence(query)?.query;
    let [source] = select.from_clause.as_slice() else {
        anyhow::bail!("membership requires one native source")
    };
    let [right] = query.from_clause.as_slice() else {
        anyhow::bail!("EXISTS requires one native source")
    };
    let mut keys = Vec::new();
    native_join::computed_equalities(optional(query.where_clause.as_deref())?, &mut keys, 0)?;
    ensure!((1..=16).contains(&keys.len()), "EXISTS correlation key budget exceeded");
    Ok(Tree::Exists {
        left: Box::new(Tree::Source(super::table(source)?)),
        right: super::table(right)?,
        keys,
        anti,
    })
}

pub(super) struct Existence {
    pub(super) query: pg::SelectStmt,
    pub(super) skip: usize,
    pub(super) keys: Vec<Node>,
    pub(super) empty: bool,
}

pub(super) fn prepare_existence(query: &pg::SelectStmt) -> Result<Existence> {
    let total = requires_total_discarded_expressions(query);
    let empty = query.limit_count.as_deref().is_some_and(zero_limit);
    let mut query = query.clone();
    let (skip, keys) = clear_exists_clauses(&mut query, total)?;
    super::validate_query(&query)?;
    ensure!(
        query.group_clause.iter().all(|key| super::expressions::column(key).is_ok())
            && query.having_clause.is_none()
            && query.window_clause.is_empty(),
        "EXISTS requires plain column groups without HAVING or WINDOW"
    );
    for target in &query.target_list {
        let value = super::target(target)?;
        ensure!(
            discardable(value, total)?,
            "EXISTS projection requires a supported row-preserving expression"
        );
    }
    query.group_clause.clear();
    Ok(Existence { query, skip, keys, empty })
}

pub(super) fn presence_value() -> Node {
    Node {
        node: Some(NodeEnum::AConst(pg::AConst {
            val: Some(pg::a_const::Val::Ival(pg::Integer { ival: 1 })),
            ..pg::AConst::default()
        })),
    }
}

// PostgreSQL can evaluate projection and ordering when OFFSET or GROUP BY
// prevents its ordinary EXISTS simplification.
fn requires_total_discarded_expressions(query: &pg::SelectStmt) -> bool {
    query.limit_offset.is_some()
        || !query.group_clause.is_empty()
        || query.limit_count.as_deref().is_some_and(zero_limit)
}

fn discardable(value: &Node, total: bool) -> Result<bool> {
    if total {
        return Ok(matches!(node(value)?, NodeEnum::AConst(_) | NodeEnum::ColumnRef(_)));
    }
    row_preserving(value, 0)
}

// Native prepare validates the original clauses. A literal zero limit
// becomes an empty RHS before the existence mark runs.
fn clear_exists_clauses(query: &mut pg::SelectStmt, total: bool) -> Result<(usize, Vec<Node>)> {
    let mut skip = 0;
    if let Some(offset) = query.limit_offset.as_deref() {
        skip = super::ordering::count(offset)?.unwrap_or(0);
        query.limit_offset = None;
        if query.limit_count.is_none() {
            query.limit_option = i32::from(pg::LimitOption::Default);
        }
    }
    if let Some(limit) = query.limit_count.as_deref() {
        let option = pg::LimitOption::try_from(query.limit_option)?;
        ensure!(
            matches!(option, pg::LimitOption::Count | pg::LimitOption::WithTies)
                && supported_limit(limit),
            "EXISTS requires a nonnegative literal LIMIT or LIMIT ALL"
        );
        ensure!(
            option != pg::LimitOption::WithTies || !query.sort_clause.is_empty(),
            "FETCH WITH TIES requires ORDER BY"
        );
        // WITH TIES can only add rows after a positive cutoff. EXISTS tests
        // whether the first occurrence after OFFSET qualifies.
        query.limit_count = None;
        query.limit_option = i32::from(pg::LimitOption::Default);
    }
    for sort in &query.sort_clause {
        let NodeEnum::SortBy(sort) = node(sort)? else {
            anyhow::bail!("invalid EXISTS ORDER BY");
        };
        ensure!(!total || sort.use_op.is_empty(), "EXISTS requires a default sort operator");
        ensure!(
            discardable(optional(sort.node.as_deref())?, total)?,
            "EXISTS ORDER BY requires a supported row-preserving expression"
        );
    }
    for key in query.distinct_clause.iter().filter(|key| key.node.is_some()) {
        ensure!(discardable(key, total)?, "EXISTS DISTINCT ON requires a row-preserving key");
    }
    let keys = if skip == 0 { Vec::new() } else { offset_keys(query)? };
    query.distinct_clause.clear();
    query.sort_clause.clear();
    Ok((skip, keys))
}

fn offset_keys(query: &pg::SelectStmt) -> Result<Vec<Node>> {
    let distinct = &query.distinct_clause;
    let group = &query.group_clause;
    ensure!(
        distinct.is_empty() || group.is_empty(),
        "positive EXISTS OFFSET cannot combine grouping and DISTINCT"
    );
    let keys = match distinct.as_slice() {
        [] => group.clone(),
        [key] if key.node.is_none() && query.target_list.is_empty() => vec![presence_value()],
        [key] if key.node.is_none() => query
            .target_list
            .iter()
            .map(super::target)
            .collect::<Result<Vec<_>>>()?
            .into_iter()
            .cloned()
            .collect(),
        keys => distinct_on_offset_keys(query, keys)?,
    };
    ensure!(
        keys.len() <= 16 && keys.iter().all(plain_offset_key),
        "grouped or DISTINCT EXISTS OFFSET requires at most 16 column or literal keys"
    );
    Ok(keys)
}

fn distinct_on_offset_keys(query: &pg::SelectStmt, keys: &[Node]) -> Result<Vec<Node>> {
    let outputs = query.target_list.iter().map(super::target).collect::<Result<Vec<_>>>()?;
    ensure!(
        outputs.iter().all(|value| plain_offset_key(value)),
        "positive EXISTS OFFSET with DISTINCT ON requires explicit column or literal targets"
    );
    let targets = super::partition::parse_targets(query)?;
    let single_table = matches!(query.from_clause.as_slice(), [source]
        if matches!(source.node, Some(NodeEnum::RangeVar(_))));
    keys.iter()
        .map(|key| {
            let indexed = super::ordering::target_index(key, &targets, single_table)?;
            Ok(indexed.and_then(|index| outputs.get(index).copied()).unwrap_or(key).clone())
        })
        .collect()
}

fn plain_offset_key(value: &Node) -> bool {
    matches!(value.node, Some(NodeEnum::AConst(_))) || super::expressions::column(value).is_ok()
}

const fn supported_limit(node: &Node) -> bool {
    matches!(&node.node, Some(NodeEnum::AConst(value))
        if value.isnull || matches!(&value.val, Some(pg::a_const::Val::Ival(n)) if n.ival >= 0))
}

pub(super) const fn zero_limit(node: &Node) -> bool {
    matches!(&node.node, Some(NodeEnum::AConst(value))
        if matches!(&value.val, Some(pg::a_const::Val::Ival(n)) if n.ival == 0))
}

// Dropping a scalar target does not change row existence. Calls are not
// admitted here because a raw FuncCall can name an aggregate or an SRF.
fn row_preserving(value: &Node, depth: usize) -> Result<bool> {
    ensure!(depth < 32, "EXISTS projection depth exceeded");
    match node(value)? {
        NodeEnum::AConst(_) | NodeEnum::ColumnRef(_) => Ok(true),
        NodeEnum::AExpr(value) => {
            let names = super::expressions::names(&value.name)?;
            Ok(value.kind == i32::from(pg::AExprKind::AexprOp)
                && matches!(
                    super::expressions::builtin_name(&names.0),
                    Some("+" | "-" | "*" | "/")
                )
                && value.lexpr.as_deref().is_some_and(integer_literal)
                && value.rexpr.as_deref().is_some_and(integer_literal))
        }
        NodeEnum::TypeCast(value) => row_preserving(optional(value.arg.as_deref())?, depth + 1),
        NodeEnum::CollateClause(value) => {
            row_preserving(optional(value.arg.as_deref())?, depth + 1)
        }
        _ => Ok(false),
    }
}

const fn integer_literal(node: &Node) -> bool {
    matches!(&node.node, Some(NodeEnum::AConst(value))
        if matches!(value.val, Some(pg::a_const::Val::Ival(_))))
}

pub(super) fn uses_keyed_existence(select: &pg::SelectStmt, condition: &Node) -> Result<bool> {
    let [source] = select.from_clause.as_slice() else { return Ok(false) };
    if super::table(source).is_err() {
        return Ok(false);
    }
    let Some((query, _)) = exists(condition)? else { return Ok(false) };
    if query.limit_count.as_deref().is_some_and(zero_limit)
        || query
            .limit_offset
            .as_deref()
            .map(super::ordering::count)
            .transpose()?
            .flatten()
            .unwrap_or(0)
            > 0
    {
        return Ok(false);
    }
    super::subquery::correlation::only_cross_scope_equalities(query)
}

fn exists(value: &Node) -> Result<Option<(&pg::SelectStmt, bool)>> {
    let (value, anti) = match node(value)? {
        NodeEnum::BoolExpr(value) if value.boolop == i32::from(pg::BoolExprType::NotExpr) => {
            let [argument] = value.args.as_slice() else { return Ok(None) };
            (argument, true)
        }
        _ => (value, false),
    };
    let NodeEnum::SubLink(value) = node(value)? else { return Ok(None) };
    if value.sub_link_type != i32::from(pg::SubLinkType::ExistsSublink) {
        return Ok(None);
    }
    ensure!(value.testexpr.is_none() && value.oper_name.is_empty(), "invalid EXISTS sublink");
    let NodeEnum::SelectStmt(query) = node(optional(value.subselect.as_deref())?)? else {
        anyhow::bail!("EXISTS requires SELECT")
    };
    Ok(Some((query, anti)))
}
