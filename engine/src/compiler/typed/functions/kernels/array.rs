//! Scalar reads of `PostgreSQL` canonical `text[]` output.
use crate::engine::execution::PlanFault;
use anyhow::{Context, Result, ensure};

const MAX_RANK: usize = 6;
const INVALID: PlanFault = PlanFault("invalid canonical text[]");

pub(super) fn cardinality(text: &str) -> Result<String> {
    let mut count = 0_usize;
    let (mut body, _) = bounds(text)?;
    visit(&mut body, 1, &mut |_| count += 1)?;
    ensure!(body.is_empty(), INVALID);
    Ok(i32::try_from(count).context(INVALID)?.to_string())
}

pub(in crate::compiler::typed::functions) fn subscript(
    text: &str,
    index: i32,
) -> Result<Option<String>> {
    let (mut body, lower) = bounds(text)?;
    // PostgreSQL returns NULL when the number of subscripts differs from rank.
    if body.starts_with("{{") {
        return Ok(None);
    }
    let Ok(target) = usize::try_from(i64::from(index) - i64::from(lower)) else {
        return Ok(None);
    };
    let mut position = 0;
    let mut selected = None;
    visit(&mut body, 1, &mut |element| {
        if position == target {
            selected = element;
        }
        position += 1;
    })?;
    ensure!(body.is_empty(), INVALID);
    selected.map(Element::decode).transpose()
}

fn bounds(mut text: &str) -> Result<(&str, i32)> {
    let mut lower = 1;
    let mut rank = 0;
    while let Some(dimension) = text.strip_prefix('[') {
        let (dimension, rest) = dimension.split_once(']').context(INVALID)?;
        let (start, end) = dimension.split_once(':').context(INVALID)?;
        let start: i32 = start.parse().context(INVALID)?;
        let end: i32 = end.parse().context(INVALID)?;
        ensure!(start <= end && rank < MAX_RANK, INVALID);
        if rank == 0 {
            lower = start;
        }
        rank += 1;
        text = rest;
    }
    if rank > 0 {
        text = text.strip_prefix('=').context(INVALID)?;
    }
    ensure!(text.starts_with('{'), INVALID);
    Ok((text, lower))
}

fn visit<'a>(
    input: &mut &'a str,
    rank: usize,
    element: &mut impl FnMut(Option<Element<'a>>),
) -> Result<()> {
    ensure!(rank <= MAX_RANK, INVALID);
    *input = input.strip_prefix('{').context(INVALID)?;
    if let Some(rest) = input.strip_prefix('}') {
        *input = rest;
        return Ok(());
    }
    loop {
        if input.starts_with('{') {
            visit(input, rank + 1, element)?;
        } else {
            element(token(input)?);
        }
        if let Some(rest) = input.strip_prefix('}') {
            *input = rest;
            return Ok(());
        }
        *input = input.strip_prefix(',').context(INVALID)?;
    }
}

#[derive(Clone, Copy)]
enum Element<'a> {
    Bare(&'a str),
    Quoted(&'a str),
}

impl Element<'_> {
    fn decode(self) -> Result<String> {
        match self {
            Self::Bare(value) => Ok(value.into()),
            Self::Quoted(value) => {
                let mut decoded = String::with_capacity(value.len());
                let mut chars = value.chars();
                while let Some(character) = chars.next() {
                    decoded.push(if character == '\\' {
                        chars.next().context(INVALID)?
                    } else {
                        character
                    });
                }
                Ok(decoded)
            }
        }
    }
}

fn token<'a>(input: &mut &'a str) -> Result<Option<Element<'a>>> {
    if let Some(quoted) = input.strip_prefix('"') {
        let end = closing_quote(quoted).context(INVALID)?;
        let (value, rest) = quoted.split_at(end);
        *input = rest.strip_prefix('"').context(INVALID)?;
        return Ok(Some(Element::Quoted(value)));
    }
    let end = input.find([',', '}']).context(INVALID)?;
    let (value, rest) = input.split_at(end);
    ensure!(!value.is_empty() && !value.contains(['"', '\\', '{']), INVALID);
    *input = rest;
    Ok((value != "NULL").then_some(Element::Bare(value)))
}

fn closing_quote(text: &str) -> Option<usize> {
    let mut escaped = false;
    for (index, value) in text.char_indices() {
        if escaped {
            escaped = false;
        } else if value == '\\' {
            escaped = true;
        } else if value == '"' {
            return Some(index);
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::{cardinality, subscript};
    use anyhow::Result;

    #[test]
    fn counts_nested_entries_and_distinguishes_null_from_quoted_text() -> Result<()> {
        assert_eq!(cardinality("{}")?, "0");
        assert_eq!(cardinality(r#"{{"",NULL},{"NULL","{x,y}"}}"#)?, "4");
        assert_eq!(cardinality(r#"[-1:0][3:4]={{"",NULL},{"NULL","{x,y}"}}"#)?, "4");
        assert_eq!(subscript(r#"[-1:0][3:4]={{"",NULL},{"NULL","{x,y}"}}"#, -1)?, None);
        let values = r#"[-3:1]={"",NULL,"NULL","字,{}","quote\"slash\\"}"#;
        for (index, expected) in [
            (-4, None),
            (-3, Some("")),
            (-2, None),
            (-1, Some("NULL")),
            (0, Some("字,{}")),
            (1, Some("quote\"slash\\")),
            (2, None),
        ] {
            assert_eq!(subscript(values, index)?.as_deref(), expected);
        }
        assert_eq!(subscript("{first,second}", 1)?.as_deref(), Some("first"));
        assert_eq!(subscript("{}", 1)?, None);
        assert_eq!(subscript("[-2147483648:-2147483648]={x}", i32::MAX)?, None);
        Ok(())
    }

    #[test]
    fn rejects_broken_canonical_tokens_and_bounds() {
        for value in ["[3:1]={}", "{x,}", r#"{"unfinished}"#, "{{x}", "{x}extra"] {
            assert!(cardinality(value).is_err(), "{value:?}");
        }
    }
}
