//! Native scalar decoding shared by predicates, keys and typed computation.
use anyhow::{Result, ensure};
use serde::Serialize;
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
pub enum Value {
    Boolean(bool),
    Text(String),
    // Canonical lowercase hex with a fixed prefix preserves unsigned byte order,
    // including proper prefixes, as well as exact equality.
    Bytea(String),
    Jsonb(String),
    Float8(String),
    TextArray(String),
    Integer(i64),
    Numeric(crate::numeric::Numeric),
    Uuid([u8; 16]),
    Timestamp(crate::temporal::Timestamp),
    Date(crate::temporal::Date),
    Interval(crate::temporal::Interval),
}
pub fn decode(oid: u32, text: &str) -> Result<Value> {
    match oid {
        16 => match text {
            "t" => Ok(Value::Boolean(true)),
            "f" => Ok(Value::Boolean(false)),
            _ => anyhow::bail!("invalid native boolean"),
        },
        17 => Ok(Value::Bytea(text.into())),
        1009 => Ok(Value::TextArray(text.into())),
        3802 => Ok(Value::Jsonb(text.into())),
        701 => Ok(Value::Float8(text.into())),
        20 | 21 | 23 => Ok(Value::Integer(text.parse()?)),
        1700 => Ok(Value::Numeric(crate::numeric::Numeric::parse(text)?)),
        25 | 1043 | 705 => Ok(Value::Text(text.into())),
        1114 | 1184 => Ok(Value::Timestamp(crate::temporal::Timestamp::parse(text, oid)?)),
        1082 => Ok(Value::Date(crate::temporal::Date::parse(text)?)),
        1186 => Ok(Value::Interval(crate::temporal::Interval::parse(text)?)),
        2950 => Ok(Value::Uuid(uuid(text)?)),
        _ => Err(crate::engine::execution::PlanFault("unsupported scalar codec").into()),
    }
}

pub fn float8_order_key(value: &str) -> Result<u64> {
    let number = value.parse::<f64>()?;
    ensure!(!number.is_nan(), "NaN is outside the float8 ordering domain");
    // SQL treats signed zeros as peers. The row still retains its original text.
    let sign = 1_u64 << 63;
    let bits = number.to_bits();
    let bits = if bits == sign { 0 } else { bits };
    Ok(if bits & sign == 0 { bits ^ sign } else { !bits })
}
pub(super) fn float8_arithmetic(
    operation: super::capabilities::Arithmetic,
    left: &str,
    right: &str,
) -> Result<String> {
    use super::capabilities::Arithmetic;
    let left = left.parse::<f64>()?;
    let right = right.parse::<f64>()?;
    let (result, name) = match operation {
        Arithmetic::Add => (left + right, "addition"),
        Arithmetic::Multiply => (left * right, "multiplication"),
        Arithmetic::Subtract => (left - right, "subtraction"),
        Arithmetic::Divide => {
            ensure!(right != 0.0, "float8 division by zero");
            let quotient = left / right;
            ensure!(
                quotient != 0.0 || left == 0.0 || right.is_infinite(),
                "float8 division underflow"
            );
            (quotient, "division")
        }
        _ => {
            return Err(crate::engine::execution::PlanFault("unsupported float8 arithmetic").into());
        }
    };
    ensure!(!result.is_nan(), "NaN is outside the float8 {name} domain");
    ensure!(
        !result.is_infinite() || left.is_infinite() || right.is_infinite(),
        "float8 {name} overflow"
    );
    ensure!(
        operation != Arithmetic::Multiply || result != 0.0 || left == 0.0 || right == 0.0,
        "float8 multiplication underflow"
    );
    if result.is_infinite() {
        return Ok(if result.is_sign_negative() { "-Infinity" } else { "Infinity" }.into());
    }
    Ok(result.to_string())
}

fn uuid(text: &str) -> Result<[u8; 16]> {
    let text = text.strip_prefix('{').and_then(|text| text.strip_suffix('}')).unwrap_or(text);
    let mut digits = [0_u8; 32];
    let mut length: usize = 0;
    for byte in text.bytes() {
        if byte == b'-' {
            ensure!(length != 0 && length.is_multiple_of(4), "invalid UUID separator");
        } else {
            ensure!(byte.is_ascii_hexdigit(), "invalid UUID digit");
            if let Some(digit) = digits.get_mut(length) {
                *digit = byte;
            }
            length += 1;
        }
    }
    ensure!(length == 32 && !text.ends_with('-') && !text.contains("--"), "invalid UUID length");
    let mut value = [0_u8; 16];
    for (index, byte) in value.iter_mut().enumerate() {
        *byte = u8::from_str_radix(std::str::from_utf8(&digits[index * 2..index * 2 + 2])?, 16)?;
    }
    Ok(value)
}

fn uuid_text(bytes: [u8; 16]) -> Result<String> {
    use std::fmt::Write;
    let mut text = String::with_capacity(36);
    for (index, byte) in bytes.into_iter().enumerate() {
        if matches!(index, 4 | 6 | 8 | 10) {
            text.push('-');
        }
        write!(text, "{byte:02x}")?;
    }
    Ok(text)
}

pub(super) fn literal_text(oid: u32, text: &str) -> Result<String> {
    if oid == 701 {
        return float8_literal(text);
    }
    let value = if oid == 1700 {
        Value::Numeric(crate::numeric::Numeric::parse_literal(text)?)
    } else if matches!(oid, 1114 | 1184) {
        Value::Timestamp(crate::temporal::Timestamp::parse_literal(text, oid)?)
    } else {
        decode(oid, text)?
    };
    Ok(match value {
        Value::Date(value) => value.text(),
        Value::Interval(value) => value.text(),
        Value::Timestamp(value) => value.text(oid)?,
        Value::Uuid(bytes) => uuid_text(bytes)?,
        Value::Numeric(value) => value.text(),
        _ => text.into(),
    })
}

fn float8_literal(text: &str) -> Result<String> {
    let text = text.trim_matches(|c: char| c.is_ascii_whitespace() || c == '\u{b}');
    let value = text.parse::<f64>()?;
    ensure!(value.is_finite(), "float8 literal must be finite and in range");
    let mantissa = text.split_once(['e', 'E']).map_or(text, |(mantissa, _)| mantissa);
    ensure!(
        value.to_bits() << 1 != 0 || !mantissa.bytes().any(|byte| matches!(byte, b'1'..=b'9')),
        "float8 literal underflow"
    );
    Ok(value.to_string())
}

impl Value {
    pub(super) fn text(self, oid: u32) -> Result<String> {
        Ok(match self {
            Self::Boolean(value) => if value { "t" } else { "f" }.into(),
            Self::Integer(value) => value.to_string(),
            Self::Numeric(value) => value.text(),
            Self::Text(value)
            | Self::Bytea(value)
            | Self::Jsonb(value)
            | Self::Float8(value)
            | Self::TextArray(value) => value,
            Self::Timestamp(value) => value.text(oid)?,
            Self::Uuid(bytes) => uuid_text(bytes)?,
            Self::Interval(value) => value.text(),
            Self::Date(value) => value.text(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::float8_literal;

    #[test]
    fn float8_literal_preserves_finite_values() -> anyhow::Result<()> {
        assert_eq!(float8_literal("\u{b}5E-2\u{b}")?, "0.05");
        assert_eq!(float8_literal("-0e-400")?, "-0");
        assert_eq!(float8_literal("5e-324")?.parse::<f64>()?.to_bits(), 1);
        assert!(float8_literal("1e-400").is_err());
        assert!(float8_literal("1e400").is_err());
        Ok(())
    }
}
