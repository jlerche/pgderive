//! SQL sufficient statistics codec and terminal aggregate finalization.
use super::{aggregate::Linear, relational::Key};
use crate::{
    compiler::partition::{
        Aggregate, Function, Mode, Partition,
        statistics::{count, key_scale, sum, width},
    },
    engine::{
        dataflow::{Project, Statistics},
        value::{Decoded, NativeBudget},
    },
    transaction::Row,
};
use anyhow::{Context, Result, ensure};
use num_bigint::BigInt;
use std::sync::Arc;
mod scalar;
pub(super) use scalar::Scalar;
pub(super) fn operator(spec: &Partition, budget: Arc<NativeBudget>) -> Statistics<Key, Row> {
    let width = width(spec.aggregates.len());
    let codec = super::native::Vector::new("sql-additive-statistics-v3", width, budget);
    let encoded_codec = codec.clone();
    let measured = spec.clone();
    Statistics::with_algebra(
        width,
        move |_, row| measure(&measured, row),
        move |row| decode(row, width, &codec),
        move |_, values| {
            let mut values = values.to_vec();
            if !scalar::normalize(&mut values)? {
                return Ok(None);
            }
            Ok(Some(encoded_codec.retain(scalar::encode_fields(&values)?, &values)?))
        },
    )
}
pub(super) fn measure(spec: &Partition, row: &Row) -> Result<Vec<Scalar>> {
    if let Some(values) = super::distinct_statistics::measure(spec, row)? {
        return Ok(values.into_iter().map(Scalar::Integer).collect());
    }
    let mut values = Vec::with_capacity(width(spec.aggregates.len()));
    values.push(Scalar::Integer(1.into()));
    for aggregate in &spec.aggregates {
        if aggregate.function.distinct_measure() {
            values.extend([Scalar::default(), Scalar::default()]);
            continue;
        }
        if scalar::numeric(aggregate) {
            let value = match super::aggregate::contribution(aggregate, row)? {
                Some(super::aggregate::Contribution::Value(text)) => {
                    Some(crate::numeric::sum::Sum::measure(&text)?)
                }
                _ => None,
            };
            values.push(Scalar::Integer(i32::from(value.is_some()).into()));
            values.push(Scalar::Numeric(value.unwrap_or_default()));
            continue;
        }
        let mut state = Linear::default();
        state.observe(aggregate, row, 1)?;
        values.extend([Scalar::Integer(state.count), Scalar::Integer(state.sum)]);
    }
    Ok(values)
}
fn decode(row: &Row, width: usize, codec: &super::native::Vector) -> Result<Decoded<Vec<Scalar>>> {
    codec.decode(row, |row| scalar::decode_fields(row, width))
}
pub(super) fn validate_count(rows: &BigInt, count: &BigInt) -> Result<()> {
    ensure!(count >= &BigInt::default() && count <= rows, "invalid statistics non-NULL count");
    Ok(())
}

pub(super) fn validate_integer_sum(count: &BigInt, sum: &BigInt) -> Result<()> {
    ensure!(
        count != &BigInt::default() || sum == &BigInt::default(),
        "statistics sum without contributions"
    );
    Ok(())
}

// Decimal integers and compact numeric Sum JSON contain no raw spaces.
pub(super) fn pack(text: String) -> Row {
    [("@statistics".to_owned(), Some(text))].into()
}
pub(super) fn fields(row: &Row, width: usize) -> Result<impl Iterator<Item = &str>> {
    let text = row.get("@statistics").and_then(Option::as_deref).context("missing statistics")?;
    let fields = text.split(' ');
    ensure!(row.len() == 1 && fields.clone().count() == width, "statistics width mismatch");
    Ok(fields)
}

pub(super) fn integer(text: &str) -> Result<BigInt> {
    let value: BigInt = text.parse()?;
    ensure!(value.to_string() == text, "noncanonical integer statistic");
    Ok(value)
}

fn rescale_key(output: &mut Row, aggregate: &Aggregate, sum: &Scalar) -> Result<()> {
    let Scalar::Numeric(sum) = sum else {
        anyhow::bail!("expected numeric key-scale statistic");
    };
    let key = aggregate.argument.as_ref().context("missing retained key column")?;
    let field = output.get_mut(&key.name).context("missing rescaled statistics key")?;
    if let (Some(text), Some(scale)) = (field.as_mut(), sum.display_scale()) {
        let rounding = crate::numeric::Rounding::Nearest;
        let value = crate::numeric::Numeric::parse(text)?;
        *text = value.rounded(i32::try_from(scale)?, rounding)?.text();
    }
    Ok(())
}

pub(super) fn finalize(spec: &Partition, budget: Arc<NativeBudget>) -> Project<Key, Row, Key, Row> {
    let spec = spec.clone();
    let codec = super::native::Vector::new(
        "sql-additive-statistics-v3",
        width(spec.aggregates.len()),
        budget.clone(),
    );
    Project::new(move |key: &Key, row: &Row| {
        let values = decode(row, width(spec.aggregates.len()), &codec)?;
        let Mode::Grouped { keys } = &spec.mode else {
            anyhow::bail!("statistics require grouped mode");
        };
        ensure!(keys.len() == key.len(), "statistics grouping key width mismatch");
        let fields = super::keys::values(key, &budget)?;
        let mut output = keys
            .iter()
            .zip(fields.iter())
            .map(|(column, value)| (column.name.clone(), value.clone()))
            .collect::<Row>();
        for (index, aggregate) in spec.aggregates.iter().enumerate() {
            let count = &values[count(index)];
            let sum = &values[sum(index)];
            if key_scale(aggregate) {
                rescale_key(&mut output, aggregate, sum)?;
                continue;
            }
            let value = match sum {
                Scalar::Numeric(sum) if scalar::numeric(aggregate) => {
                    if matches!(aggregate.function, Function::Average) {
                        sum.average_ratio(count.integer()?)?
                    } else {
                        sum.result(count.integer()?)?
                    }
                }
                Scalar::Integer(sum) if !scalar::numeric(aggregate) => {
                    Linear { count: count.integer()?.clone(), sum: sum.clone() }
                        .result(aggregate)?
                }
                _ => anyhow::bail!("statistics scalar domain mismatch"),
            };
            output.insert(aggregate.field.clone(), value);
        }
        Ok(Some((key.clone(), output)))
    })
}

#[cfg(test)]
mod tests;
