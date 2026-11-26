//! Lower equality-correlated lateral inputs to independently maintained partitions.
use super::{ast, correlation, scalar_input};
use crate::compiler::left_join::Kind;
use crate::compiler::parser::{
    Parsed, native_join, native_join::Tree, node, optional, partition, query,
};
use anyhow::{Context, Result, ensure};
use pg_query::{NodeEnum, protobuf as pg};

pub(in crate::compiler::parser) fn parse(
    select: &pg::SelectStmt,
    visible: usize,
) -> Result<Option<partition::Parsed>> {
    let [from] = select.from_clause.as_slice() else { return Ok(None) };
    let NodeEnum::JoinExpr(join) = node(from)? else { return Ok(None) };
    let Some(source) = tree(join, &mut 0, 1)? else { return Ok(None) };
    partition::parse_from(select, visible, partition::Source::Join(source), None).map(Some)
}

pub(in crate::compiler::parser) fn tree(
    join: &pg::JoinExpr,
    sources: &mut usize,
    depth: usize,
) -> Result<Option<Tree>> {
    let NodeEnum::RangeSubselect(rhs) = node(optional(join.rarg.as_deref())?)? else {
        return Ok(None);
    };
    if !rhs.lateral {
        return Ok(None);
    }
    let NodeEnum::SelectStmt(inner) = node(optional(rhs.subquery.as_deref())?)? else {
        return Ok(None);
    };
    let mut inner = (**inner).clone();
    // Non-equality correlations can still use the specialized predecessor path.
    let Ok(correlation) = correlation::extract(&mut inner, false) else { return Ok(None) };
    if correlation.pairs.is_empty() {
        return Ok(None);
    }
    let left = native_join::tree(optional(join.larg.as_deref())?, sources, depth)?;
    *sources += 1;
    ensure!(*sources <= 16, "join source occurrence limit exceeded");
    lower(join, rhs, inner, correlation, left).map(Some)
}

fn lower(
    join: &pg::JoinExpr,
    rhs: &pg::RangeSubselect,
    mut inner: pg::SelectStmt,
    correlation: correlation::Correlation,
    left: Tree,
) -> Result<Tree> {
    let kind = join_kind(join)?;
    let on = join.quals.clone().filter(|value| !super::super::lookup::on_true(value));
    let alias = rhs.alias.as_ref().context("lateral input requires an alias")?;
    ensure!(alias.colnames.is_empty(), "lateral column alias list unsupported");
    let grouped = !inner.group_clause.is_empty();
    let ordered = super::membership_ordered(&inner);
    if grouped {
        super::scalar::validate_grouped_count(&inner, &correlation)?;
    } else {
        scalar_input::validate(&inner, scalar_input::Input::Scalar)?;
        super::scalar::validate_column_equalities(&correlation)?;
        ensure!(
            inner.distinct_clause.is_empty()
                || matches!(inner.distinct_clause.as_slice(), [key] if key.node.is_none()),
            "lateral DISTINCT ON is unsupported"
        );
        if ordered {
            validate_cutoff(&inner)?;
        }
    }
    let start = inner.target_list.len();
    ensure!(start > 0, "lateral input requires explicit projected columns");
    let mut equalities = Vec::new();
    for (index, (outer, value)) in correlation.pairs.into_iter().enumerate() {
        let label = format!("\0lateral_key_{index}");
        inner.target_list.push(ast::target(value, &label));
        equalities.push(ast::comparison(outer, ast::column(&alias.aliasname, &label), "="));
    }
    let end = inner.target_list.len();
    let mut right = query(&inner)?;
    if ordered {
        let Parsed::Ordered(ordered) = &mut right else {
            anyhow::bail!("lateral cutoff requires an ordinary ordered SELECT");
        };
        ensure!(
            !ordered.distinct || ordered.order.iter().all(|item| item.index < start),
            "lateral DISTINCT ORDER BY requires visible output labels"
        );
        ordered.correlation_keys = (start..end).collect();
        ordered.require_unique_cutoff = true;
    }
    Ok(Tree::Lateral {
        left: Box::new(left),
        right: Box::new(right),
        alias: alias.aliasname.clone(),
        condition: ast::logical(equalities, true).context("missing lateral correlation key")?,
        on,
        kind,
    })
}

fn join_kind(join: &pg::JoinExpr) -> Result<Kind> {
    ensure!(super::super::lookup::plain_join(join), "unsupported lateral join modifiers");
    match pg::JoinType::try_from(join.jointype)? {
        pg::JoinType::JoinInner => Ok(Kind::Inner),
        pg::JoinType::JoinLeft if join.quals.is_some() => Ok(Kind::Left),
        _ => anyhow::bail!("lateral cutoff requires CROSS, INNER or LEFT JOIN"),
    }
}

fn validate_cutoff(inner: &pg::SelectStmt) -> Result<()> {
    let bounds = super::super::ordering::bounds(inner)?;
    ensure!(
        !inner.sort_clause.is_empty()
            && bounds.limit.is_some_and(|limit| {
                limit > 0 && limit.checked_add(bounds.offset).is_some_and(|end| end <= 1024)
            })
            && !bounds.with_ties,
        "lateral cutoff requires ORDER BY, positive LIMIT and LIMIT + OFFSET <= 1024 without WITH TIES"
    );
    super::scalar::validate_order_columns(inner)
}
