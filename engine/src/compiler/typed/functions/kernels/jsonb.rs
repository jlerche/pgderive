//! Extract from canonical `PostgreSQL` JSONB output without reserializing subtrees.
use crate::engine::execution::PlanFault;
use anyhow::{Context, Result, ensure};

const INVALID: PlanFault = PlanFault("invalid canonical JSONB text");

pub(super) fn extract(
    document: &str,
    selector: &str,
    input_oid: u32,
    text: bool,
) -> Result<Option<String>> {
    let result = match input_oid {
        25 => document.strip_prefix('{').map_or(Ok(None), |object| field(object, selector))?,
        23 => element(document, selector.parse().context("invalid JSONB index")?)?,
        _ => return Err(PlanFault("unsupported JSONB selector type").into()),
    };
    match result {
        Some("null") if text => Ok(None),
        Some(value) if text && value.starts_with('"') => {
            Ok(Some(serde_json::from_str(value).context(INVALID)?))
        }
        _ => Ok(result.map(str::to_owned)),
    }
}

fn field<'a>(mut object: &'a str, selector: &str) -> Result<Option<&'a str>> {
    while !object.starts_with('}') {
        let raw_key = take(&mut object)?;
        let key =
            raw_key.strip_prefix('"').and_then(|key| key.strip_suffix('"')).context(INVALID)?;
        let matches = if key.contains('\\') {
            serde_json::from_str::<String>(raw_key).context(INVALID)? == selector
        } else {
            key == selector
        };
        object = object.strip_prefix(':').context(INVALID)?;
        let value = take(&mut object)?;
        if matches {
            return Ok(Some(value));
        }
        separator(&mut object, '}')?;
    }
    Ok(None)
}

fn element(document: &str, index: i32) -> Result<Option<&str>> {
    if let Some(array) = document.strip_prefix('[') {
        let target = if let Ok(index) = usize::try_from(index) {
            index
        } else {
            let length =
                elements(array).try_fold(0_usize, |count, value| value.map(|_| count + 1))?;
            let distance = usize::try_from(index.unsigned_abs()).context(INVALID)?;
            let Some(target) = length.checked_sub(distance) else { return Ok(None) };
            target
        };
        for (position, value) in elements(array).enumerate() {
            let value = value?;
            if position == target {
                return Ok(Some(value));
            }
        }
        return Ok(None);
    }
    // PostgreSQL stores a root scalar as a one-element array internally.
    Ok((!document.starts_with('{') && matches!(index, 0 | -1)).then_some(document))
}

fn elements(mut array: &str) -> impl Iterator<Item = Result<&str>> {
    std::iter::from_fn(move || {
        if array.starts_with(']') {
            return None;
        }
        Some(take(&mut array).and_then(|value| separator(&mut array, ']').map(|()| value)))
    })
}

fn separator(input: &mut &str, end: char) -> Result<()> {
    if let Some(rest) = input.strip_prefix(',') {
        *input = rest.trim_start();
    } else {
        ensure!(input.starts_with(end), INVALID);
    }
    Ok(())
}

fn take<'a>(input: &mut &'a str) -> Result<&'a str> {
    let start = input.trim_start();
    let end = match start.as_bytes().first() {
        Some(b'"' | b'{' | b'[') => enclosed_end(start).context(INVALID)?,
        Some(_) => start.find([',', ']', '}']).unwrap_or(start.len()),
        None => return Err(INVALID.into()),
    };
    let (value, rest) = start.split_at(end);
    let value = value.trim_end();
    ensure!(!value.is_empty(), INVALID);
    *input = rest.trim_start();
    Ok(value)
}

// An iterative walk bounds stack use independently of the document nesting depth.
fn enclosed_end(value: &str) -> Option<usize> {
    let mut bytes = value.bytes().enumerate();
    let (_, first) = bytes.next()?;
    if first == b'"' {
        return quoted_end(&mut bytes);
    }
    let mut depth = 1_usize;
    while let Some((index, byte)) = bytes.next() {
        match byte {
            b'"' => {
                quoted_end(&mut bytes)?;
            }
            b'[' | b'{' => depth += 1,
            b']' | b'}' => {
                depth -= 1;
                if depth == 0 {
                    return Some(index + 1);
                }
            }
            _ => {}
        }
    }
    None
}

fn quoted_end(bytes: &mut impl Iterator<Item = (usize, u8)>) -> Option<usize> {
    while let Some((index, byte)) = bytes.next() {
        match byte {
            b'"' => return Some(index + 1),
            b'\\' => {
                bytes.next()?;
            }
            _ => {}
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::extract;
    use anyhow::Result;

    #[test]
    fn preserves_numeric_and_container_output_and_unescapes_text() -> Result<()> {
        let document = r#"{"x": [1.00, {"字": "quote\"\\\n"}], "null": null, "\"": "a\n字", "wide": 999999999999999999999999999999.00100}"#;
        for (key, text, expected) in [
            ("x", false, Some(r#"[1.00, {"字": "quote\"\\\n"}]"#)),
            ("x", true, Some(r#"[1.00, {"字": "quote\"\\\n"}]"#)),
            ("null", false, Some("null")),
            ("null", true, None),
            ("\"", true, Some("a\n字")),
            ("missing", true, None),
            ("wide", true, Some("999999999999999999999999999999.00100")),
            ("wide", false, Some("999999999999999999999999999999.00100")),
        ] {
            assert_eq!(extract(document, key, 25, text)?.as_deref(), expected);
        }
        Ok(())
    }

    #[test]
    fn skips_deep_subtrees_without_decoding_them() -> Result<()> {
        let nested = format!("{}0.00{}", "[".repeat(256), "]".repeat(256));
        let document = format!(r#"{{"x": {nested}, "y": true}}"#);
        assert_eq!(extract(&document, "y", 25, true)?.as_deref(), Some("true"));
        assert_eq!(extract(&document, "x", 25, false)?.as_deref(), Some(nested.as_str()));
        Ok(())
    }

    #[test]
    fn negative_indexes_and_scalar_array_convention_match_postgresql() -> Result<()> {
        for (document, index, expected) in [
            (r#"["", null, 1.00]"#, "0", Some(r#""""#)),
            (r#"["", null, 1.00]"#, "1", Some("null")),
            (r#"["", null, 1.00]"#, "-1", Some("1.00")),
            (r#"["", null, 1.00]"#, "-3", Some(r#""""#)),
            (r#"["", null, 1.00]"#, "3", None),
            (r#"["", null, 1.00]"#, "-2147483648", None),
            ("true", "0", Some("true")),
            ("1.00", "-1", Some("1.00")),
            ("null", "-1", Some("null")),
            ("true", "1", None),
            ("{}", "0", None),
        ] {
            assert_eq!(extract(document, index, 23, false)?.as_deref(), expected);
        }
        assert_eq!(extract("[1]", "0", 25, false)?, None);
        Ok(())
    }
}
