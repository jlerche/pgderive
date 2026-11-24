//! Explicit `pg_catalog` signatures for pure, UTF8, locally evaluated functions.
use super::{ColumnRef, Name, Typed, Value, collation::Derivation};
use crate::compiler::capabilities as registry;
use anyhow::{Context, Result, ensure};
use pg_query::protobuf as pg;
use serde::Serialize;
mod kernels;

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
pub(super) struct Call {
    pub(super) operation: crate::compiler::capabilities::Builtin,
    pub(super) input_oid: u32,
    pub(super) arguments: Vec<Typed>,
    // Case conversion uses the SQL input derivation before expression rewrites.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) result_collation: Option<Derivation>,
}
pub(super) fn bind(
    function: &pg::FuncCall,
    resolve: &impl Fn(&Name) -> Result<ColumnRef>,
    depth: usize,
) -> Result<Typed> {
    use crate::compiler::parser::expressions::{builtin_name, names};
    crate::compiler::parser::scalar::validate_call(function)?;
    let names = names(&function.funcname)?.0;
    if names == [crate::compiler::subquery::CHECK] {
        return bind_cardinality_check(&function.args, resolve, depth);
    }
    let name = builtin_name(&names).unwrap_or("");
    if name == "to_char" {
        return bind_timestamp_format(function, resolve, depth);
    }
    if name == "timezone" {
        return bind_utc_timezone(function, resolve, depth);
    }
    if name == "mod" {
        let [left, right] = function.args.as_slice() else {
            anyhow::bail!("function mod: unsupported argument count {}", function.args.len());
        };
        return super::remainder(
            super::bind(left, resolve, depth + 1)?,
            super::bind(right, resolve, depth + 1)?,
        );
    }
    if let Some((operation, minimum)) = registry::text_join(name) {
        ensure!(
            (minimum..=64).contains(&function.args.len()),
            "function {name}: unsupported argument count {}",
            function.args.len()
        );
        let arguments = bind_arguments(function, resolve, depth)?;
        ensure!(
            arguments.iter().all(|value| matches!(value.oid, 0 | 25 | 705)),
            "function {name} requires text arguments"
        );
        let arguments = arguments.into_iter().map(Typed::unknown_text).collect();
        return Ok(Typed {
            oid: 25,
            value: Value::Call(Call {
                operation,
                input_oid: 25,
                arguments,
                result_collation: None,
            }),
        });
    }
    ensure!(registry::contains(name), "function {} is not available in-engine", names.join("."));
    registry::validate_arity(name, function.args.len())?;
    bind_signature(name, bind_arguments(function, resolve, depth)?)
}

fn bind_timestamp_format(
    function: &pg::FuncCall,
    resolve: &impl Fn(&Name) -> Result<ColumnRef>,
    depth: usize,
) -> Result<Typed> {
    let [timestamp, format] = function.args.as_slice() else {
        anyhow::bail!("to_char requires a timestamp and a literal format");
    };
    let timestamp = super::bind(timestamp, resolve, depth + 1)?;
    ensure!(timestamp.oid == 1114, "to_char requires timestamp without time zone");
    let format = super::bind(format, resolve, depth + 1)?;
    ensure!(
        matches!(&format.value, Value::Text(pattern) if matches!(pattern.as_str(), "YYYY-MM-DD" | "HH24:MI")),
        "to_char supports only literal YYYY-MM-DD and HH24:MI"
    );
    Ok(Typed {
        oid: 25,
        value: Value::Call(Call {
            operation: registry::Builtin::FormatTimestamp,
            input_oid: 1114,
            arguments: vec![timestamp, format.unknown_text()],
            result_collation: None,
        }),
    })
}

fn bind_utc_timezone(
    function: &pg::FuncCall,
    resolve: &impl Fn(&Name) -> Result<ColumnRef>,
    depth: usize,
) -> Result<Typed> {
    let [zone, timestamp] = function.args.as_slice() else {
        anyhow::bail!("timezone requires a zone and a timestamp input");
    };
    let zone = super::bind(zone, resolve, depth + 1)?;
    ensure!(
        matches!(&zone.value, Value::Text(name) if name.eq_ignore_ascii_case("UTC")),
        "timezone requires a literal UTC zone"
    );
    let timestamp = super::bind(timestamp, resolve, depth + 1)?;
    let oid = match timestamp.oid {
        1114 => 1184,
        1184 => 1114,
        _ => anyhow::bail!("UTC timezone conversion requires timestamp or timestamptz"),
    };
    Ok(Typed {
        oid,
        // The worker's UTC cast shares the same range checks and preserves infinities.
        value: Value::Cast { input: Box::new(timestamp), typmod: None },
    })
}

pub(super) fn jsonb_extraction(document: Typed, mut selector: Typed, text: bool) -> Result<Typed> {
    ensure!(document.oid == 3802, "JSONB extraction requires a jsonb document");
    let input_oid = match selector.oid {
        0 | 25 | 1043 | 705 => {
            selector = selector.unknown_text();
            25
        }
        21 => {
            selector =
                Typed { oid: 23, value: Value::Cast { input: Box::new(selector), typmod: None } };
            23
        }
        23 => 23,
        _ => anyhow::bail!("JSONB extraction requires a text key or integer index"),
    };
    let (oid, operation) = if text {
        (25, registry::Builtin::JsonbExtractText)
    } else {
        (3802, registry::Builtin::JsonbExtract)
    };
    Ok(Typed {
        oid,
        value: Value::Call(Call {
            operation,
            input_oid,
            arguments: vec![document, selector],
            result_collation: None,
        }),
    })
}

pub(super) fn bind_subscript(
    value: &pg::AIndirection,
    resolve: &impl Fn(&Name) -> Result<ColumnRef>,
    depth: usize,
) -> Result<Typed> {
    use crate::compiler::parser::expressions::{node, optional};
    let [index] = value.indirection.as_slice() else {
        anyhow::bail!("only a single text[] subscript is supported");
    };
    let pg_query::NodeEnum::AIndices(index) = node(index)? else {
        anyhow::bail!("only a single text[] subscript is supported");
    };
    ensure!(!index.is_slice && index.lidx.is_none(), "text[] slices are unsupported");
    let input = optional(value.arg.as_deref())?;
    if let pg_query::NodeEnum::FuncCall(call) = node(input)? {
        use crate::compiler::parser::expressions::{builtin_name, names};
        let name = names(&call.funcname)?.0;
        match builtin_name(&name) {
            Some("regexp_match") => {
                let index = super::bind(optional(index.uidx.as_deref())?, resolve, depth + 1)?;
                return bind_channel_capture(call, &index, resolve, depth);
            }
            Some("string_to_array") => {
                let index = super::bind(optional(index.uidx.as_deref())?, resolve, depth + 1)?;
                return bind_delimited_field(call, index, resolve, depth);
            }
            _ => {}
        }
    }
    let array = super::bind(input, resolve, depth + 1)?;
    ensure!(array.oid == 1009, "subscripting requires text[]");
    let index = super::bind(optional(index.uidx.as_deref())?, resolve, depth + 1)?;
    ensure!(matches!(index.oid, 0 | 21 | 23), "text[] subscript requires smallint or integer");
    let index = if index.oid == 21 {
        Typed { oid: 23, value: Value::Cast { input: Box::new(index), typmod: None } }
    } else {
        index
    };
    Ok(Typed {
        oid: 25,
        value: Value::Call(Call {
            operation: registry::Builtin::ArraySubscript,
            input_oid: 1009,
            arguments: vec![array, index],
            result_collation: None,
        }),
    })
}

fn bind_delimited_field(
    call: &pg::FuncCall,
    index: Typed,
    resolve: &impl Fn(&Name) -> Result<ColumnRef>,
    depth: usize,
) -> Result<Typed> {
    crate::compiler::parser::scalar::validate_call(call)?;
    ensure!(
        index.oid == 23 && matches!(index.value, Value::Literal(Some(position)) if position > 0),
        "string_to_array requires a positive integer literal subscript"
    );
    let [input, delimiter] = call.args.as_slice() else {
        anyhow::bail!("string_to_array requires text and a delimiter");
    };
    let input = super::bind(input, resolve, depth + 1)?;
    let delimiter = super::bind(delimiter, resolve, depth + 1)?;
    ensure!(
        matches!(&delimiter.value, Value::Text(value) if !value.is_empty()),
        "string_to_array requires a nonempty literal delimiter"
    );
    let collation = input.derive_collation(&|column| Ok(column.collation))?;
    ensure!(
        matches!(input.oid, 25 | 1043) && collation == Derivation::Explicit(950),
        "string_to_array subscript requires text with explicit pg_catalog C collation"
    );
    Ok(Typed {
        oid: 25,
        value: Value::Call(Call {
            operation: registry::Builtin::DelimitedField,
            input_oid: 25,
            arguments: vec![input, delimiter.unknown_text(), index],
            result_collation: Some(collation),
        }),
    })
}

fn bind_channel_capture(
    call: &pg::FuncCall,
    index: &Typed,
    resolve: &impl Fn(&Name) -> Result<ColumnRef>,
    depth: usize,
) -> Result<Typed> {
    crate::compiler::parser::scalar::validate_call(call)?;
    ensure!(
        matches!(index.value, Value::Literal(Some(2))),
        "regexp_match requires literal capture 2"
    );
    let [input, pattern] = call.args.as_slice() else {
        anyhow::bail!("regexp_match requires text and the literal channel_id pattern");
    };
    let input = super::bind(input, resolve, depth + 1)?;
    let pattern = super::bind(pattern, resolve, depth + 1)?;
    ensure!(
        matches!(&pattern.value, Value::Text(pattern) if pattern == "(&|^)channel_id=([^&]*)"),
        "regexp_match requires the literal channel_id pattern"
    );
    let collation = input.derive_collation(&|column| Ok(column.collation))?;
    ensure!(
        matches!(input.oid, 25 | 1043) && collation == Derivation::Explicit(950),
        "regexp_match capture requires text with explicit pg_catalog C collation"
    );
    Ok(Typed {
        oid: 25,
        value: Value::Call(Call {
            operation: registry::Builtin::ChannelIdCapture,
            input_oid: 25,
            arguments: vec![input],
            result_collation: Some(collation),
        }),
    })
}

fn bind_cardinality_check(
    arguments: &[pg_query::Node],
    resolve: &impl Fn(&Name) -> Result<ColumnRef>,
    depth: usize,
) -> Result<Typed> {
    let [value, multiple] = arguments else {
        anyhow::bail!("missing scalar cardinality operands");
    };
    let value = super::bind(value, resolve, depth + 1)?;
    let multiple = super::bind(multiple, resolve, depth + 1)?;
    let (Value::Column(value), Value::Column(multiple)) = (value.value, multiple.value) else {
        anyhow::bail!("scalar cardinality requires bound columns");
    };
    ensure!(multiple.oid == 16, "invalid scalar cardinality marker");
    Ok(Typed { oid: value.oid, value: Value::Scalar { value, multiple } })
}

fn bind_signature(name: &str, arguments: Vec<Typed>) -> Result<Typed> {
    let types = arguments.iter().map(|value| value.oid).collect::<Vec<_>>();
    let signature = registry::resolve(name, &types)?;
    if matches!(signature.operation, registry::Builtin::Extract | registry::Builtin::DateTrunc) {
        validate_calendar(&arguments, signature)?;
    }
    if matches!(signature.operation, registry::Builtin::Encode | registry::Builtin::Decode) {
        let format = arguments.get(1).context("missing bytea encoding format")?;
        ensure!(format.is_constant(), "function {name} requires a constant hex format");
        ensure!(
            format
                .evaluate(&crate::transaction::Row::new())?
                .is_none_or(|value| value.eq_ignore_ascii_case("hex")),
            "function {name} supports only the hex format"
        );
    }
    let result_collation = if signature.operation.is_ascii_case_conversion() {
        let input = arguments.first().context("missing case conversion input")?;
        let collation = input.derive_collation(&|column| Ok(column.collation))?;
        ensure!(
            matches!(collation.oid()?, 950 | 951),
            "function {name} requires C/POSIX collation"
        );
        Some(collation)
    } else {
        None
    };
    let arguments =
        if matches!(signature.operation, registry::Builtin::Sign | registry::Builtin::Div) {
            arguments.into_iter().map(numeric_argument).collect::<Result<_>>()?
        } else {
            arguments
        };
    let value = Value::Call(Call {
        operation: signature.operation,
        input_oid: if matches!(
            signature.operation,
            registry::Builtin::Extract | registry::Builtin::DateTrunc
        ) {
            signature.inputs[1]
        } else {
            signature.inputs[0]
        },
        arguments,
        result_collation,
    });
    Ok(Typed { oid: signature.result, value })
}
pub(in crate::compiler) fn like_pattern(
    value: &pg_query::Node,
    resolve: &impl Fn(&Name) -> Result<ColumnRef>,
) -> Result<Typed> {
    use crate::compiler::parser::expressions::{names, node};
    use pg_query::NodeEnum;
    if let NodeEnum::FuncCall(call) = node(value)?
        && names(&call.funcname)?.0 == ["pg_catalog", "like_escape"]
    {
        crate::compiler::parser::scalar::validate_call(call)?;
        ensure!(call.args.len() == 2, "LIKE ESCAPE requires two arguments");
        let arguments = call
            .args
            .iter()
            .map(|value| super::operand(value, resolve)?.coerce(25))
            .collect::<Result<Vec<_>>>()?;
        return Ok(Typed {
            oid: 25,
            value: Value::Call(Call {
                operation: registry::Builtin::LikeEscape,
                input_oid: 25,
                arguments,
                result_collation: None,
            }),
        });
    }
    super::operand(value, resolve)?.coerce(25)
}

fn bind_arguments(
    function: &pg::FuncCall,
    resolve: &impl Fn(&Name) -> Result<ColumnRef>,
    depth: usize,
) -> Result<Vec<Typed>> {
    function.args.iter().map(|value| super::bind(value, resolve, depth + 1)).collect()
}

fn numeric_argument(input: Typed) -> Result<Typed> {
    match input.oid {
        0 | 705 => Typed::contextual_literal(input, 1700),
        20 | 21 | 23 => Ok(input.widened_to_numeric()),
        _ => Ok(input),
    }
}

impl Call {
    pub(super) fn is_constant(&self) -> bool {
        // PostgreSQL treats these functions as STABLE during planning.
        !matches!(
            self.operation,
            registry::Builtin::Concat
                | registry::Builtin::ConcatWs
                | registry::Builtin::FormatTimestamp
        ) && self.arguments.iter().all(Typed::is_constant)
    }

    pub(super) fn nullable(&self) -> bool {
        match self.operation {
            registry::Builtin::Concat => false,
            registry::Builtin::ConcatWs => self.arguments.first().is_none_or(Typed::nullable),
            registry::Builtin::Extract
            | registry::Builtin::ArraySubscript
            | registry::Builtin::JsonbExtract
            | registry::Builtin::JsonbExtractText
            | registry::Builtin::FormatTimestamp
            | registry::Builtin::ChannelIdCapture
            | registry::Builtin::DelimitedField => true,
            _ => self.arguments.iter().any(Typed::nullable),
        }
    }

    pub(super) fn evaluate(
        &self,
        rows: (&crate::transaction::Row, &crate::transaction::Row),
    ) -> Result<Option<String>> {
        if self.operation == registry::Builtin::DelimitedField {
            return self.delimited_field(rows);
        }
        if self.operation == registry::Builtin::ChannelIdCapture {
            let input = self.arguments.first().context("missing channel capture input")?;
            return Ok(input.text_pair(rows)?.as_deref().and_then(channel_id));
        }
        if self.operation == registry::Builtin::ArraySubscript {
            let [array, index] = self.arguments.as_slice() else {
                anyhow::bail!("missing text[] subscript operands");
            };
            // PostgreSQL's fetch skips the index when the container is NULL.
            let Some(array) = array.text_pair(rows)? else { return Ok(None) };
            return index
                .text_pair(rows)?
                .map_or(Ok(None), |index| kernels::array_subscript(&array, index.parse()?));
        }
        // Evaluate every argument before strict NULL propagation, as PostgreSQL does.
        let values =
            self.arguments.iter().map(|value| value.text_pair(rows)).collect::<Result<Vec<_>>>()?;
        if !self.operation.is_strict() {
            return kernels::join_text(self.operation, &values);
        }
        let Some(arguments) = values.into_iter().collect::<Option<Vec<_>>>() else {
            return Ok(None);
        };
        kernels::evaluate(self.operation, &arguments, self.input_oid)
    }

    fn delimited_field(
        &self,
        rows: (&crate::transaction::Row, &crate::transaction::Row),
    ) -> Result<Option<String>> {
        let [input, delimiter, index] = self.arguments.as_slice() else {
            anyhow::bail!("missing delimited field operands");
        };
        let Some(input) = input.text_pair(rows)?.filter(|input| !input.is_empty()) else {
            return Ok(None);
        };
        let delimiter = delimiter.text_pair(rows)?.context("missing field delimiter")?;
        let index = index.text_pair(rows)?.context("missing field index")?.parse::<usize>()?;
        let offset = index.checked_sub(1).context("invalid field index")?;
        Ok(input.split(&delimiter).nth(offset).map(str::to_owned))
    }
}

fn channel_id(input: &str) -> Option<String> {
    input.split('&').find_map(|field| field.strip_prefix("channel_id=")).map(str::to_owned)
}

fn validate_calendar(arguments: &[Typed], signature: &registry::Signature) -> Result<()> {
    let field = arguments.first().context("missing calendar field")?;
    ensure!(field.is_constant(), "calendar field must be constant");
    if let Some(field) = field.evaluate(&crate::transaction::Row::new())? {
        crate::temporal::validate_field(
            &field.to_ascii_lowercase(),
            signature.inputs[1],
            signature.operation == registry::Builtin::DateTrunc,
        )?;
    }
    if let Some(zone) = arguments.get(2) {
        ensure!(zone.is_constant(), "date_trunc zone must be constant UTC");
        if let Some(zone) = zone.evaluate(&crate::transaction::Row::new())? {
            ensure!(zone.eq_ignore_ascii_case("UTC"), "date_trunc named zones are unsupported");
        }
    }
    Ok(())
}
