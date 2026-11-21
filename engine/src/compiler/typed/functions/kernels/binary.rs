//! Hex conversions use the same bytea text representation as snapshot and CDC.
use super::TEXT_OUTPUT_LIMIT;
use anyhow::{Context, Result, ensure};

pub(super) fn encode_hex(value: &str) -> Result<String> {
    let hex = value.strip_prefix(r"\x").context("invalid canonical bytea")?;
    ensure!(hex.len() <= TEXT_OUTPUT_LIMIT, "encode output exceeds 16 MiB engine budget");
    Ok(hex.into())
}

pub(super) fn decode_hex(text: &str) -> Result<String> {
    let mut result = String::from(r"\x");
    let mut digits = text.chars();
    while let Some(first) = digits.next() {
        // PostgreSQL accepts these four whitespace characters between byte pairs.
        if matches!(first, ' ' | '\t' | '\r' | '\n') {
            continue;
        }
        check_digit(first)?;
        let second = digits.next().context("invalid hexadecimal data: odd number of digits")?;
        check_digit(second)?;
        ensure!(result.len() <= TEXT_OUTPUT_LIMIT, "decode output exceeds 16 MiB engine budget");
        result.push(first.to_ascii_lowercase());
        result.push(second.to_ascii_lowercase());
    }
    Ok(result)
}

fn check_digit(digit: char) -> Result<()> {
    ensure!(digit.is_ascii_hexdigit(), "invalid hexadecimal digit: \"{digit}\"");
    Ok(())
}
