use crate::source::{Contract, Relation};
use anyhow::{Context, Result, ensure};
use pg_query::{Node, NodeEnum, protobuf as pg};

mod cte;
pub(super) mod derived;
pub(super) mod expansion;
pub(super) mod expressions;
pub(super) mod grouping_sets;
mod label;
pub(super) mod lookup;
mod membership;
pub(super) mod native_join;
pub(super) mod navigation;
pub(super) mod ordering;
pub(super) mod partition;
pub(super) mod scalar;
pub(super) mod setop;
mod stars;
mod subquery;
pub(super) mod values;
mod windows;
use expressions::{column, node, optional, target};

#[derive(Clone)]
pub(super) struct Name(pub(super) Vec<String>);
#[derive(Clone)]
pub(super) struct Table {
    pub(super) name: Name,
    pub(super) alias: Option<String>,
}
impl Table {
    pub(super) fn matches_qualifier(&self, name: &[String]) -> bool {
        match (name, self.alias.as_deref()) {
            ([], _) => true,
            ([table], Some(alias)) => table == alias,
            ([table], None) => self.name.0.last() == Some(table),
            ([_, _], None) => self.name.0 == name,
            _ => false,
        }
    }

    pub(super) fn relation<'a>(&self, contract: &'a Contract) -> Result<&'a Relation> {
        contract
            .relations
            .iter()
            .find(|relation| self.name.0 == [relation.schema.as_str(), relation.table.as_str()])
            .context("SQL resolve: relation absent from native publication")
    }
}
pub(super) type Columns = Vec<(Name, String)>;
pub(super) enum Parsed {
    With { bindings: Vec<Self>, inner: Box<Self> },
    Renamed { inner: Box<Self>, labels: Vec<String> },
    Materialized(Box<Self>),
    SetOperation(setop::SetOperation),
    Ordered(ordering::Parsed),
    Membership { parsed: partition::Parsed, distinct: bool },
    Lookup(lookup::Parsed),
    Partition(partition::Parsed),
    Values(Vec<Vec<Node>>),
}

pub(super) fn parse(sql: &str, contract: &Contract) -> Result<Parsed> {
    ensure!(sql.len() <= 16_384 && !sql.contains('\0'), "SQL exceeds size limit or contains NUL");
    let tokens = scan_budget(sql)?;
    let parsed = pg_query::parse(sql).context("SQL parse (PostgreSQL 17.7)")?;
    ensure!(parsed.protobuf.version == 170_007, "unexpected PostgreSQL parser version");
    let [statement] = parsed.protobuf.stmts.as_slice() else {
        let span = parsed.protobuf.stmts.get(1).and_then(|second| {
            super::source_span::first_at_or_after(sql, &tokens, second.stmt_location)
        });
        return Err(annotate("SQL requires exactly one statement", span));
    };
    let NodeEnum::SelectStmt(select) = node(statement.stmt.as_ref().context("empty statement")?)?
    else {
        let span = super::source_span::first_at_or_after(sql, &tokens, statement.stmt_location);
        return Err(annotate("SQL requires SELECT", span));
    };
    for (node, _, _, _) in parsed.protobuf.nodes() {
        if let pg_query::NodeRef::RangeTableSample(sample) = node {
            return Err(annotate(
                "TABLESAMPLE is outside the maintained-query contract",
                super::source_span::token_at(sql, &tokens, sample.location),
            ));
        }
    }
    let mut select = (**select).clone();
    let validation = cte::expand(&mut select, contract)?;
    let inner = query(&select).context("SQL lower: unsupported SELECT")?;
    if validation.is_empty() {
        return Ok(inner);
    }
    Ok(Parsed::With {
        bindings: validation
            .iter()
            .map(|(select, labels)| {
                let mut select = select.clone();
                let materialized = select.with_clause.take().is_some();
                let parsed = query(&select)?;
                let parsed =
                    if materialized { Parsed::Materialized(Box::new(parsed)) } else { parsed };
                Ok(Parsed::Renamed { inner: Box::new(parsed), labels: labels.clone() })
            })
            .collect::<Result<_>>()?,
        inner: Box::new(inner),
    })
}

fn annotate(message: &'static str, span: Option<super::SourceSpan>) -> anyhow::Error {
    let rejection = anyhow::Error::msg(message);
    match span {
        Some(span) => rejection.context(span),
        None => rejection,
    }
}

// Bound native parser recursion before parsing, using PostgreSQL's scanner so
// parentheses inside comments, strings and quoted identifiers do not count.
fn scan_budget(sql: &str) -> Result<Vec<pg::ScanToken>> {
    let scanned = pg_query::scan(sql).context("SQL scan")?;
    ensure!(scanned.tokens.len() <= 2_048, "SQL exceeds token budget");
    let mut depth = 0_u32;
    for token in &scanned.tokens {
        if token.token == i32::from(pg::Token::Ascii40) {
            depth += 1;
            ensure!(depth <= 64, "SQL exceeds nesting budget");
        } else if token.token == i32::from(pg::Token::Ascii41) {
            depth = depth.saturating_sub(1);
        }
    }
    Ok(scanned.tokens)
}

fn validate_query(select: &pg::SelectStmt) -> Result<()> {
    let pg::SelectStmt {
        distinct_clause,
        into_clause,
        target_list: _,
        from_clause: _,
        where_clause: _,
        group_clause: _,
        group_distinct: _,
        having_clause: _,
        window_clause: _,
        values_lists,
        sort_clause,
        limit_offset,
        limit_count,
        limit_option,
        locking_clause,
        with_clause,
        op,
        all,
        larg,
        rarg,
    } = select;
    ensure!(
        distinct_clause.is_empty()
            && into_clause.is_none()
            && values_lists.is_empty()
            && sort_clause.is_empty()
            && limit_offset.is_none()
            && limit_count.is_none()
            && *limit_option == i32::from(pg::LimitOption::Default)
            && locking_clause.is_empty()
            && with_clause.is_none()
            && *op == i32::from(pg::SetOperation::SetopNone)
            && !all
            && larg.is_none()
            && rarg.is_none(),
        "unsupported SELECT clause"
    );
    Ok(())
}
fn query(select: &pg::SelectStmt) -> Result<Parsed> {
    query_visible(select, select.target_list.len())
}

fn query_visible(select: &pg::SelectStmt, visible: usize) -> Result<Parsed> {
    if let Some(parsed) = setop::parse(select)? {
        return Ok(parsed);
    }
    if !select.values_lists.is_empty() {
        return values::parse(select);
    }
    if let Some(expanded) = values::expand_stars(select)? {
        return query(&expanded);
    }
    if let Some(parsed) = ordering::parse(select)? {
        return Ok(Parsed::Ordered(parsed));
    }
    if let Some(parsed) = subquery::parse(select, visible)? {
        return Ok(parsed);
    }
    if let Some(parsed) = membership::parse(select, visible)? {
        return Ok(parsed);
    }
    validate_query(select)?;
    if let Some(lateral) = subquery::lateral::parse(select, visible)? {
        return Ok(Parsed::Partition(lateral));
    }
    if let Some(lookup) = lookup::parse(select)? {
        return Ok(Parsed::Lookup(lookup));
    }
    partition::parse(select, visible).map(Parsed::Partition)
}

fn table(value: &Node) -> Result<Table> {
    let NodeEnum::RangeVar(range) = node(value)? else {
        anyhow::bail!("join inputs must be named tables");
    };
    let pg::RangeVar { catalogname, schemaname, relname, inh, relpersistence, alias, location: _ } =
        range;
    ensure!(
        catalogname.is_empty() && !schemaname.is_empty() && *inh && relpersistence == "p",
        "FROM requires schema.table without ONLY or database qualifier"
    );
    let alias = alias
        .as_ref()
        .map(|alias| {
            ensure!(alias.colnames.is_empty(), "column aliases unsupported");
            Ok(alias.aliasname.clone())
        })
        .transpose()?;
    Ok(Table { name: Name(vec![schemaname.clone(), relname.clone()]), alias })
}

fn projection_columns(targets: &[Node]) -> Result<Columns> {
    ensure!((1..=64).contains(&targets.len()), "projection requires 1..=64 columns");
    targets
        .iter()
        .map(|value| {
            let (name, default_label) = projection_target(target(value)?)?;
            let NodeEnum::ResTarget(value) = node(value)? else {
                anyhow::bail!("expected output target");
            };
            let label = if value.name.is_empty() { default_label } else { value.name.clone() };
            Ok((name, label))
        })
        .collect()
}

fn projection_target(value: &Node) -> Result<(Name, String)> {
    let name = column(value)?;
    let label = name.0.last().context("missing column name")?.clone();
    Ok((name, label))
}
