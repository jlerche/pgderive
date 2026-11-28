//! Coordinates from the original `PostgreSQL` parse, before compiler rewrites.
use std::fmt;

/// One-based Unicode positions in the submitted SQL, with an exclusive end.
#[derive(Debug, Clone, Copy)]
pub struct SourceSpan {
    /// First character of the token.
    pub start: u32,
    /// Character immediately after the token.
    pub end: u32,
}
impl fmt::Display for SourceSpan {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "SQL at characters {}–{}", self.start, self.end)
    }
}

pub(super) fn token_at(
    sql: &str,
    tokens: &[pg_query::protobuf::ScanToken],
    location: i32,
) -> Option<SourceSpan> {
    let token = tokens.iter().find(|token| token.start == location)?;
    span(sql, token)
}

pub(super) fn first_at_or_after(
    sql: &str,
    tokens: &[pg_query::protobuf::ScanToken],
    location: i32,
) -> Option<SourceSpan> {
    use pg_query::protobuf::Token;
    let token = tokens.iter().find(|token| {
        token.start >= location
            && !matches!(
                Token::try_from(token.token),
                Ok(Token::SqlComment | Token::CComment | Token::Ascii59)
            )
    })?;
    span(sql, token)
}

fn span(sql: &str, token: &pg_query::protobuf::ScanToken) -> Option<SourceSpan> {
    let start = position(sql, token.start)?;
    let end = position(sql, token.end)?;
    (start < end).then_some(SourceSpan { start, end })
}

fn position(sql: &str, offset: i32) -> Option<u32> {
    let prefix = sql.get(..usize::try_from(offset).ok()?)?;
    u32::try_from(prefix.chars().count()).ok()?.checked_add(1)
}

#[cfg(test)]
mod tests {
    use super::SourceSpan;
    use anyhow::{Context, Result};

    #[test]
    fn anchors_rejected_statement_tokens_in_submitted_sql() -> Result<()> {
        let contract = crate::source::tests::contract();
        for (sql, token) in [
            ("; /* 🐘 */ DELETE FROM public.items", "DELETE"),
            ("SELECT id FROM public.items; ; /* 🐘 */ SELECT 2", "SELECT 2"),
        ] {
            let error = crate::compiler::compile(sql, &contract)
                .err()
                .context("expected statement rejection")?;
            let span = error.downcast_ref::<SourceSpan>().context("missing source span")?;
            let offset = sql.find(token).context("missing test token")?;
            let start = u32::try_from(sql[..offset].chars().count())? + 1;
            assert_eq!((span.start, span.end), (start, start + 6), "{sql}");
        }
        Ok(())
    }
}
