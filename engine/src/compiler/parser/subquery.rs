//! Lift bounded scalar/IN subqueries into the ordinary relational source tree.
mod ast;
pub(super) mod correlation;
pub(super) mod lateral;
mod nested_domain;
mod nested_exists;
mod parameter_groups;
mod scalar;
mod scalar_input;
use super::{
    Parsed,
    expressions::{between_kind, distinct_kind, names, node, optional},
    membership,
    native_join::{MembershipCutoff, MembershipDistinct, Tree},
};
use crate::compiler::syntax::Compare;
use anyhow::{Context, Result, ensure};
use pg_query::{Node, NodeEnum, protobuf as pg};
struct Rewrite<'a> {
    select: &'a pg::SelectStmt,
    tree: Option<Tree>,
    links: usize,
    visited: usize,
    changed: bool,
    validation: Vec<Parsed>,
}
#[derive(Default)]
struct MembershipOptions {
    quantified: Option<Compare>,
    skip: Option<std::num::NonZeroUsize>,
    distinct: Vec<String>,
    parameterized: bool,
}

pub(super) fn parse(select: &pg::SelectStmt, visible: usize) -> Result<Option<Parsed>> {
    let mut checked = select.clone();
    let mut rewrite = Rewrite {
        select,
        tree: None,
        links: 0,
        visited: 0,
        changed: false,
        validation: Vec::new(),
    };
    for target in &mut checked.target_list {
        let original = target.clone();
        let previous = rewrite.links;
        rewrite.visit(target, false, 0)?;
        if rewrite.links != previous
            && let Some(NodeEnum::ResTarget(target)) = &mut target.node
            && target.name.is_empty()
        {
            target.name = super::label::output(super::target(&original)?)?;
        }
    }
    let defer_existence = !rewrite.changed
        && checked
            .where_clause
            .as_deref()
            .map(|condition| membership::uses_keyed_existence(select, condition))
            .transpose()?
            .unwrap_or(false);
    if let Some(condition) = &mut checked.where_clause
        && !defer_existence
    {
        rewrite.visit(condition, false, 0)?;
    }
    if let Some(condition) = &mut checked.having_clause {
        rewrite.visit(condition, false, 0)?;
    }
    if defer_existence
        && rewrite.changed
        && let Some(condition) = &mut checked.where_clause
    {
        rewrite.visit(condition, false, 0)?;
    }
    if !rewrite.changed {
        return Ok(None);
    }
    if let (Some(tree), Some(condition)) = (&mut rewrite.tree, checked.where_clause.as_deref()) {
        mark_semijoins(tree, condition);
    }
    let distinct = !checked.distinct_clause.is_empty();
    if distinct {
        ensure!(
            checked.distinct_clause.len() == 1 && checked.distinct_clause[0].node.is_none(),
            "DISTINCT ON unsupported"
        );
    }
    checked.distinct_clause.clear();
    super::validate_query(&checked)?;
    let mut parsed = super::partition::parse(&checked, visible)?;
    if let Some(tree) = rewrite.tree {
        parsed.source = super::partition::Source::Join(tree);
    }
    let parsed = if distinct {
        Parsed::Membership { parsed, distinct: true }
    } else {
        Parsed::Partition(parsed)
    };
    Ok(Some(if rewrite.validation.is_empty() {
        parsed
    } else {
        Parsed::With { bindings: rewrite.validation, inner: Box::new(parsed) }
    }))
}
/// `PostgreSQL` pulls up IN as a semijoin only when it is a top-level WHERE conjunct.
fn mark_semijoins(tree: &mut Tree, condition: &Node) {
    let Tree::Mark { left, alias, semijoin, quantified, has_residual, skip, cutoff, .. } = tree
    else {
        return;
    };
    *semijoin = quantified.is_none()
        && !*has_residual
        && skip.is_none()
        && cutoff.is_none()
        && conjunct(condition, &ast::column(alias, ast::VALUE));
    mark_semijoins(left, condition);
}
fn conjunct(condition: &Node, column: &Node) -> bool {
    match &condition.node {
        Some(NodeEnum::BoolExpr(value)) if value.boolop == i32::from(pg::BoolExprType::AndExpr) => {
            value.args.iter().any(|value| conjunct(value, column))
        }
        Some(NodeEnum::ColumnRef(value)) => {
            matches!(&column.node, Some(NodeEnum::ColumnRef(wanted)) if wanted.fields == value.fields)
        }
        _ => false,
    }
}
impl Rewrite<'_> {
    fn alias(&mut self) -> Result<String> {
        self.links += 1;
        ensure!(self.links <= 8, "subquery lift count exceeded");
        Ok(format!("\0subquery_{}", self.links))
    }
    fn take_tree(&mut self) -> Result<Tree> {
        if let Some(tree) = self.tree.take() {
            return Ok(tree);
        }
        if self.select.from_clause.is_empty() {
            let select = pg::SelectStmt {
                target_list: vec![ast::target(ast::boolean(true), "\0unit")],
                op: i32::from(pg::SetOperation::SetopNone),
                limit_option: i32::from(pg::LimitOption::Default),
                ..pg::SelectStmt::default()
            };
            return Ok(Tree::Derived {
                source: Box::new(super::query(&select)?),
                alias: "\0unit".into(),
            });
        }
        let [from] = self.select.from_clause.as_slice() else {
            anyhow::bail!("subquery outer scope requires one FROM tree");
        };
        super::native_join::tree(from, &mut 0, 0)
    }
    fn visit(&mut self, value: &mut Node, guarded: bool, depth: usize) -> Result<()> {
        self.visited += 1;
        ensure!(depth < 64 && self.visited <= 1024, "subquery expression budget exceeded");
        if let Some(NodeEnum::SubLink(link)) = &value.node {
            ensure!(
                !guarded,
                "subqueries in lazy CASE/COALESCE/NULLIF/BETWEEN operands are unsupported; compute them in a derived scope first"
            );
            *value = self.link(link)?;
            self.changed = true;
            return Ok(());
        }
        if let Some(NodeEnum::AExpr(expression)) = &value.node
            && expression.kind == i32::from(pg::AExprKind::AexprIn)
        {
            let NodeEnum::List(list) = node(optional(expression.rexpr.as_deref())?)? else {
                anyhow::bail!("IN requires a scalar list");
            };
            ensure!((1..=64).contains(&list.items.len()), "IN list budget exceeded");
            let name = names(&expression.name)?;
            ensure!(
                matches!(name.0.as_slice(), [name] if matches!(name.as_str(), "="|"<>")),
                "unsupported IN operator"
            );
        }
        self.children(value, guarded, depth)
    }
    fn children(&mut self, value: &mut Node, guarded: bool, depth: usize) -> Result<()> {
        match value.node.as_mut() {
            Some(NodeEnum::ResTarget(value)) => {
                let original = value.val.as_deref().cloned();
                let links = self.links;
                if let Some(value) = value.val.as_deref_mut() {
                    self.visit(value, guarded, depth + 1)?;
                }
                if value.name.is_empty()
                    && let Some(original) = original
                    && self.links != links
                {
                    value.name = super::label::output(&original)?;
                }
            }
            Some(NodeEnum::AExpr(value)) => {
                // Either comparison can disappear before the executor reaches it.
                let guarded = guarded || between_kind(value.kind).is_some();
                let nullif = value.kind == i32::from(pg::AExprKind::AexprNullif);
                let lazy = !nullif
                    && distinct_kind(value.kind).is_none()
                    && (value.lexpr.as_deref().is_some_and(constant_null)
                        || value.rexpr.as_deref().is_some_and(constant_null));
                self.optional(value.lexpr.as_deref_mut(), guarded || lazy, depth)?;
                // A constant NULL left argument can make the right argument unreachable.
                self.optional(value.rexpr.as_deref_mut(), guarded || lazy || nullif, depth)?;
            }
            Some(NodeEnum::List(value)) => self.list(&mut value.items, guarded, depth)?,
            Some(NodeEnum::BoolExpr(value)) => {
                let lazy = value.args.iter().any(|argument| dominating(argument, value.boolop));
                self.list(&mut value.args, guarded || lazy, depth)?;
            }
            Some(NodeEnum::FuncCall(value)) => {
                let name = names(&value.funcname)?;
                let text_join = super::expressions::builtin_name(&name.0)
                    .and_then(crate::compiler::capabilities::text_join)
                    .is_some();
                let lazy = value.agg_filter.is_some()
                    || (!text_join && value.args.iter().any(constant_null));
                self.list(&mut value.args, guarded || lazy, depth)?;
                self.optional(value.agg_filter.as_deref_mut(), guarded, depth)?;
            }
            Some(NodeEnum::MinMaxExpr(value)) => self.list(&mut value.args, guarded, depth)?,
            Some(NodeEnum::CoalesceExpr(value)) => {
                for (index, value) in value.args.iter_mut().enumerate() {
                    self.visit(value, guarded || index > 0, depth + 1)?;
                }
            }
            Some(NodeEnum::TypeCast(value)) => {
                self.optional(value.arg.as_deref_mut(), guarded, depth)?;
            }
            Some(NodeEnum::CollateClause(value)) => {
                self.optional(value.arg.as_deref_mut(), guarded, depth)?;
            }
            Some(NodeEnum::BooleanTest(value)) => {
                self.optional(value.arg.as_deref_mut(), guarded, depth)?;
            }
            Some(NodeEnum::NullTest(value)) => {
                self.optional(value.arg.as_deref_mut(), guarded, depth)?;
            }
            Some(NodeEnum::CaseExpr(value)) => {
                // Folding can discard a simple CASE's test or even its first WHEN.
                let guarded = guarded || value.arg.is_some();
                self.optional(value.arg.as_deref_mut(), guarded, depth)?;
                for (index, arm) in value.args.iter_mut().enumerate() {
                    let Some(NodeEnum::CaseWhen(arm)) = arm.node.as_mut() else {
                        anyhow::bail!("invalid CASE arm");
                    };
                    self.optional(arm.expr.as_deref_mut(), guarded || index > 0, depth)?;
                    self.optional(arm.result.as_deref_mut(), true, depth)?;
                }
                self.optional(value.defresult.as_deref_mut(), true, depth)?;
            }
            _ => {}
        }
        Ok(())
    }
    fn optional(&mut self, value: Option<&mut Node>, guarded: bool, depth: usize) -> Result<()> {
        if let Some(value) = value {
            self.visit(value, guarded, depth + 1)?;
        }
        Ok(())
    }
    fn list(&mut self, values: &mut [Node], guarded: bool, depth: usize) -> Result<()> {
        for value in values {
            self.visit(value, guarded, depth + 1)?;
        }
        Ok(())
    }
    fn link(&mut self, link: &pg::SubLink) -> Result<Node> {
        let NodeEnum::SelectStmt(query) = node(optional(link.subselect.as_deref())?)? else {
            anyhow::bail!("subquery requires SELECT");
        };
        let nested = nested_query(query);
        if nested
            && link.sub_link_type == i32::from(pg::SubLinkType::ExistsSublink)
            && let Ok(flattened) = nested_exists::flatten(self.select, query)
        {
            ensure!(link.testexpr.is_none() && link.oper_name.is_empty(), "invalid EXISTS sublink");
            return self.existence(&flattened);
        }
        if nested {
            validate_nested_rhs(link, query)?;
        }
        let parameterized;
        let query = if nested {
            parameterized = nested_domain::rewrite(self.select, query)?;
            &parameterized
        } else {
            query
        };
        ensure!(
            link.sub_link_type == i32::from(pg::SubLinkType::ExistsSublink)
                || query.op != i32::from(pg::SetOperation::SetopNone)
                || !query.values_lists.is_empty()
                || query.target_list.len() == 1
                || matches!(
                    link.testexpr.as_deref().and_then(|value| value.node.as_ref()),
                    Some(NodeEnum::RowExpr(_))
                ),
            "scalar/IN subquery requires exactly one output"
        );
        match pg::SubLinkType::try_from(link.sub_link_type)? {
            pg::SubLinkType::ExistsSublink => {
                ensure!(
                    link.testexpr.is_none() && link.oper_name.is_empty(),
                    "invalid EXISTS sublink"
                );
                self.existence(query)
            }
            pg::SubLinkType::ExprSublink => {
                ensure!(
                    link.testexpr.is_none() && link.oper_name.is_empty(),
                    "invalid scalar sublink"
                );
                Ok(self.scalar(query.clone())?.value)
            }
            kind @ (pg::SubLinkType::AnySublink | pg::SubLinkType::AllSublink) => {
                self.quantified_link(link, query, kind == pg::SubLinkType::AllSublink)
            }
            _ => anyhow::bail!("unsupported scalar/IN sublink kind"),
        }
    }
    fn quantified_link(
        &mut self,
        link: &pg::SubLink,
        query: &pg::SelectStmt,
        all: bool,
    ) -> Result<Node> {
        let probe = optional(link.testexpr.as_deref())?.clone();
        let row = matches!(probe.node, Some(NodeEnum::RowExpr(_)));
        let implicit_in = !all && link.oper_name.is_empty();
        let name = names(&link.oper_name)?;
        let operator = if implicit_in {
            "="
        } else {
            super::expressions::builtin_name(&name.0)
                .context("quantified comparison requires a built-in operator")?
        };
        let comparison = Compare::parse(operator)?;
        if !row && query.group_clause.is_empty() && scalar::global_aggregate(query)? {
            if !implicit_in {
                scalar_input::validate_quantified_aggregate(query)?;
            }
            let scalar = self.scalar(query.clone())?;
            return Ok(ast::case(
                ast::is_null(scalar.present),
                ast::boolean(all),
                ast::comparison(probe, scalar.value, operator),
            ));
        }
        if implicit_in && !row {
            return self.membership(query.clone(), probe, None);
        }
        // ALL is the negation of ANY over the complementary strict comparison.
        let comparison = if all { comparison.negate() } else { comparison };
        let mark = self.membership(query.clone(), probe, Some(comparison))?;
        Ok(if all { ast::not(mark) } else { mark })
    }
    fn existence(&mut self, query: &pg::SelectStmt) -> Result<Node> {
        let probe = membership::existence_value(query)?;
        let mut query = query.clone();
        let empty = query.limit_count.as_deref().is_some_and(membership::zero_limit);
        let (skip, keys) = membership::clear_exists_clauses(&mut query)?;
        query.target_list = vec![ast::target(probe.clone(), "")];
        let mut labels = Vec::with_capacity(keys.len());
        for (index, key) in keys.into_iter().enumerate() {
            let label = format!("\0exists_group_{index}");
            query.target_list.push(ast::target(key, &label));
            labels.push(label);
        }
        let correlation = correlation::extract(&mut query, true)?;
        scalar_input::validate(&query, scalar_input::Input::Membership)?;
        if empty {
            let mut local =
                query.where_clause.take().map(|value| *value).into_iter().collect::<Vec<_>>();
            local.push(ast::boolean(false));
            query.where_clause = ast::logical(local, true);
        }
        // The constant, non-NULL RHS makes the mark two-valued.
        let options = MembershipOptions {
            skip: std::num::NonZeroUsize::new(skip),
            distinct: labels,
            ..MembershipOptions::default()
        };
        self.membership_mark(query, probe, options, correlation)
    }

    fn membership(
        &mut self,
        mut query: pg::SelectStmt,
        probe: Node,
        quantified: Option<Compare>,
    ) -> Result<Node> {
        let correlation = correlation::extract(&mut query, true)?;
        if (!correlation.pairs.is_empty() || !correlation.residuals.is_empty())
            && has_empty_grouping_set(&query)?
        {
            return self.membership_with_empty_group(query, probe, quantified, correlation);
        }
        self.membership_input(query, probe, quantified, correlation)
    }

    fn membership_input(
        &mut self,
        mut query: pg::SelectStmt,
        probe: Node,
        quantified: Option<Compare>,
        correlation: correlation::Correlation,
    ) -> Result<Node> {
        let parameterized = !query.group_clause.is_empty() && !correlation.residuals.is_empty();
        let correlation = if parameterized {
            self.validation.push(super::query(&query)?);
            parameter_groups::rewrite(self.select, &mut query, correlation)?
        } else {
            correlation
        };
        self.membership_mark(
            query,
            probe,
            MembershipOptions { quantified, parameterized, ..MembershipOptions::default() },
            correlation,
        )
    }

    fn membership_with_empty_group(
        &mut self,
        query: pg::SelectStmt,
        probe: Node,
        quantified: Option<Compare>,
        correlation: correlation::Correlation,
    ) -> Result<Node> {
        let present = self.group_input_present(&query, correlation.clone())?;
        let mut empty = query.clone();
        empty.where_clause = Some(Box::new(ast::boolean(false)));
        let without_rows = self.membership_mark(
            empty,
            probe.clone(),
            MembershipOptions { quantified: quantified.clone(), ..MembershipOptions::default() },
            correlation::Correlation::default(),
        )?;
        let with_rows = self.membership_input(query, probe, quantified, correlation)?;
        Ok(ast::case(present, with_rows, without_rows))
    }

    fn group_input_present(
        &mut self,
        query: &pg::SelectStmt,
        correlation: correlation::Correlation,
    ) -> Result<Node> {
        let value = ast::boolean(true);
        let witness = pg::SelectStmt {
            target_list: vec![ast::target(value.clone(), "")],
            from_clause: query.from_clause.clone(),
            where_clause: query.where_clause.clone(),
            op: i32::from(pg::SetOperation::SetopNone),
            limit_option: i32::from(pg::LimitOption::Default),
            ..pg::SelectStmt::default()
        };
        self.membership_mark(witness, value, MembershipOptions::default(), correlation)
    }

    fn membership_mark(
        &mut self,
        mut query: pg::SelectStmt,
        probe: Node,
        MembershipOptions { quantified, skip, distinct, parameterized }: MembershipOptions,
        correlation: correlation::Correlation,
    ) -> Result<Node> {
        let alias = self.alias()?;
        let has_residual = !correlation.residuals.is_empty();
        let grouped = !query.group_clause.is_empty() && !correlation.pairs.is_empty();
        let ordered = if parameterized {
            let ordered = membership_ordered(&query);
            if !ordered {
                query.distinct_clause.clear();
            }
            ordered
        } else if grouped {
            validate_keyed_grouping(&query, &correlation)?;
            self.validation.push(super::query(&query)?);
            let ordered = membership_ordered(&query);
            if !ordered {
                query.distinct_clause.clear();
            }
            ordered
        } else {
            prepare_membership_rhs(&mut query, &correlation, quantified.is_some())?
        };
        let deferred =
            ordered && (has_residual || query.distinct_clause.iter().any(|key| key.node.is_some()));
        let cutoff = if deferred { Some(defer_membership_cutoff(&mut query)?) } else { None };
        let key_start = query.target_list.len();
        let mut conditions = Vec::new();
        for (index, (outer, inner)) in correlation.pairs.into_iter().enumerate() {
            let label = format!("\0key_{index}");
            if grouped {
                query.group_clause.push(inner.clone());
            }
            query.target_list.push(ast::target(inner, &label));
            conditions.push(ast::comparison(outer, ast::column(&alias, &label), "="));
        }
        let key_end = query.target_list.len();
        let mut index = 0;
        conditions.extend(
            correlation
                .residuals
                .into_iter()
                .map(|term| residual_condition(term, &alias, &mut query.target_list, &mut index)),
        );
        let mut right = super::query(&query)?;
        if grouped && let Some(sets) = grouping_sets(&mut right) {
            sets.correlation_targets = key_start..key_end;
        }
        if ordered && !deferred {
            let Parsed::Ordered(ordering) = &mut right else {
                anyhow::bail!("correlated comparison requires an ordinary ordered SELECT");
            };
            ordering.correlation_keys = (key_start..key_end).collect();
        }
        let left = self.take_tree()?;
        self.tree = Some(Tree::Mark {
            left: Box::new(left),
            right: Box::new(right),
            probe: Box::new(probe),
            alias: alias.clone(),
            condition: ast::logical(conditions, true),
            semijoin: false,
            quantified,
            has_residual,
            skip,
            distinct,
            cutoff,
        });
        Ok(ast::column(&alias, ast::VALUE))
    }
}
fn has_empty_grouping_set(query: &pg::SelectStmt) -> Result<bool> {
    if query.group_clause.is_empty() {
        return Ok(false);
    }
    let targets = super::partition::parse_targets(query)?;
    let grouping = super::grouping_sets::parse(query, &targets)?;
    Ok(grouping.sets.is_some_and(|sets| sets.groups.iter().any(Vec::is_empty)))
}

fn grouping_sets(parsed: &mut Parsed) -> Option<&mut super::grouping_sets::Sets> {
    match parsed {
        Parsed::Partition(partition) | Parsed::Membership { parsed: partition, .. } => {
            partition.grouping_sets.as_mut()
        }
        Parsed::Ordered(order) => grouping_sets(&mut order.inner),
        _ => None,
    }
}

fn validate_keyed_grouping(
    query: &pg::SelectStmt,
    correlation: &correlation::Correlation,
) -> Result<()> {
    ensure!(
        correlation.residuals.is_empty()
            && query.distinct_clause.iter().all(|node| node.node.is_none()),
        "correlated grouping requires equality keys without residual predicates or DISTINCT ON"
    );
    ensure!(
        correlation
            .pairs
            .iter()
            .all(|(outer, inner)| scalar_input::column(outer) && scalar_input::column(inner)),
        "correlated grouping requires column equalities"
    );
    scalar_input::validate(query, scalar_input::Input::Quantified)
}

fn membership_ordered(query: &pg::SelectStmt) -> bool {
    !query.sort_clause.is_empty()
        || query.limit_count.is_some()
        || query.limit_offset.is_some()
        || query.distinct_clause.iter().any(|key| key.node.is_some())
}

fn prepare_membership_rhs(
    query: &mut pg::SelectStmt,
    correlation: &correlation::Correlation,
    quantified: bool,
) -> Result<bool> {
    let residual = !correlation.residuals.is_empty();
    let keyed = !correlation.pairs.is_empty();
    let ordered = membership_ordered(query);
    let joined =
        query.from_clause.iter().any(|source| matches!(source.node, Some(NodeEnum::JoinExpr(_))));
    if quantified || residual || joined || ordered && keyed || nested_query(query) {
        let input = if quantified {
            scalar_input::Input::Quantified
        } else {
            scalar_input::Input::Membership
        };
        scalar_input::validate(query, input)?;
        ensure!(
            correlation
                .pairs
                .iter()
                .all(|(outer, inner)| scalar_input::column(outer) && scalar_input::column(inner)),
            "correlation requires column equalities"
        );
    }
    if residual || keyed {
        ensure!(
            query.group_clause.is_empty()
                && query.having_clause.is_none()
                && query.op == i32::from(pg::SetOperation::SetopNone),
            "correlated comparisons require a native projection without grouping"
        );
        if ordered {
            validate_sort_scope(query)?;
        } else {
            // Repeated RHS comparisons cannot change the truth value.
            query.distinct_clause.clear();
        }
    }
    Ok(ordered && (keyed || residual))
}
fn defer_membership_cutoff(query: &mut pg::SelectStmt) -> Result<MembershipCutoff> {
    let bounds = super::ordering::bounds(query)?;
    let targets = super::partition::parse_targets(query)?;
    let mut order = Vec::new();
    let sorts = std::mem::take(&mut query.sort_clause);
    ensure!(sorts.len() <= 16, "ORDER BY exceeds 16 keys");
    for (index, sort) in sorts.iter().enumerate() {
        let (value, descending, nulls_first) = super::partition::sort_expression(sort)?;
        let position =
            if let Some(position) = super::ordering::target_index(value, &targets, false)? {
                position
            } else {
                let position = query.target_list.len();
                let name = format!("\0membership_order_{index}");
                query.target_list.push(ast::target(value.clone(), &name));
                position
            };
        order.push((position, descending, nulls_first));
    }
    let distinct = match std::mem::take(&mut query.distinct_clause).as_slice() {
        [] => MembershipDistinct::None,
        [key] if key.node.is_none() => MembershipDistinct::Values,
        keys => MembershipDistinct::On(distinct_targets(query, &targets, keys)?),
    };
    query.limit_count = None;
    query.limit_offset = None;
    query.limit_option = i32::from(pg::LimitOption::Default);
    Ok(MembershipCutoff { bounds, order, distinct })
}
fn distinct_targets(
    query: &mut pg::SelectStmt,
    targets: &[super::partition::Target],
    keys: &[Node],
) -> Result<Vec<String>> {
    ensure!(keys.len() <= 16, "DISTINCT ON exceeds 16 keys");
    keys.iter()
        .enumerate()
        .map(|(index, key)| {
            let value = order_expression(key, targets, query)?;
            let name = format!("\0membership_distinct_{index}");
            query.target_list.push(ast::target(value, &name));
            Ok(name)
        })
        .collect()
}

fn order_expression(
    value: &Node,
    targets: &[super::partition::Target],
    query: &pg::SelectStmt,
) -> Result<Node> {
    super::ordering::target_index(value, targets, false)?
        .map_or(Ok(value), |index| super::target(&query.target_list[index]))
        .cloned()
}
// Adding hidden correlation columns must not expand the user's ordinal scope.
fn validate_sort_scope(query: &pg::SelectStmt) -> Result<()> {
    let targets = super::partition::parse_targets(query)?;
    for sort in &query.sort_clause {
        let (value, _, _) = super::partition::sort_expression(sort)?;
        if matches!(value.node, Some(NodeEnum::AConst(_))) {
            super::ordering::target_index(value, &targets, false)?;
        }
    }
    Ok(())
}
fn residual_condition(
    term: correlation::Residual,
    alias: &str,
    targets: &mut Vec<Node>,
    index: &mut usize,
) -> Node {
    match term {
        correlation::Residual::Comparison(residual) => {
            let label =
                if *index == 0 { "\0inequality".into() } else { format!("\0inequality_{index}") };
            *index += 1;
            targets.push(ast::target(residual.inner, &label));
            let inner = ast::column(alias, &label);
            let (left, right) = if residual.outer_first {
                (residual.outer, inner)
            } else {
                (inner, residual.outer)
            };
            ast::comparison_with_kind(left, right, &residual.operator, residual.kind)
        }
        correlation::Residual::Logical { terms, kind } => {
            let args = terms
                .into_iter()
                .map(|term| residual_condition(term, alias, targets, index))
                .collect();
            ast::boolean_expression(args, kind)
        }
    }
}
fn constant_null(value: &Node) -> bool {
    match &value.node {
        Some(NodeEnum::AConst(value)) => value.isnull,
        Some(NodeEnum::TypeCast(value)) => value.arg.as_deref().is_some_and(constant_null),
        Some(NodeEnum::CollateClause(value)) => value.arg.as_deref().is_some_and(constant_null),
        _ => false,
    }
}

fn dominating(value: &Node, operation: i32) -> bool {
    matches!(&value.node, Some(NodeEnum::AConst(value)) if matches!(&value.val, Some(pg::a_const::Val::Boolval(value)) if (operation == i32::from(pg::BoolExprType::AndExpr) && !value.boolval) || (operation == i32::from(pg::BoolExprType::OrExpr) && value.boolval)))
}

fn validate_nested_rhs(link: &pg::SubLink, query: &pg::SelectStmt) -> Result<()> {
    ensure!(
        link.sub_link_type != i32::from(pg::SubLinkType::ExprSublink)
            && !nested_outside_where(query)
            && query.where_clause.as_deref().is_some_and(witness_predicate),
        "nested subqueries require supported WHERE witnesses in an existence or membership RHS"
    );
    ensure!(
        query.group_clause.is_empty()
            && query.having_clause.is_none()
            && !scalar::global_aggregate(query)?,
        "nested witness RHS requires a nonaggregate SELECT"
    );
    Ok(())
}

fn witness_predicate(value: &Node) -> bool {
    if let Some(NodeEnum::SubLink(link)) = &value.node {
        return matches!(
            pg::SubLinkType::try_from(link.sub_link_type),
            Ok(pg::SubLinkType::ExistsSublink
                | pg::SubLinkType::AnySublink
                | pg::SubLinkType::AllSublink)
        );
    }
    correlation::children(value).into_iter().all(witness_predicate)
}

fn nested_query(query: &pg::SelectStmt) -> bool {
    query.where_clause.as_deref().is_some_and(nested_node) || nested_outside_where(query)
}

fn nested_outside_where(query: &pg::SelectStmt) -> bool {
    query
        .target_list
        .iter()
        .chain(&query.from_clause)
        .chain(&query.group_clause)
        .chain(&query.sort_clause)
        .chain(
            [&query.having_clause, &query.limit_count, &query.limit_offset]
                .into_iter()
                .flatten()
                .map(Box::as_ref),
        )
        .any(nested_node)
        || [&query.larg, &query.rarg].into_iter().flatten().any(|query| nested_query(query))
}
pub(super) fn nested_node(value: &Node) -> bool {
    match &value.node {
        Some(NodeEnum::SubLink(_)) => true,
        Some(NodeEnum::SelectStmt(value)) => nested_query(value),
        Some(NodeEnum::RangeSubselect(value)) => value.subquery.as_deref().is_some_and(nested_node),
        Some(NodeEnum::JoinExpr(value)) => [&value.larg, &value.rarg, &value.quals]
            .into_iter()
            .flatten()
            .any(|value| nested_node(value)),
        _ => correlation::children(value).into_iter().any(nested_node),
    }
}
