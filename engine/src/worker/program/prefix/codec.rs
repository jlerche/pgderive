use super::{
    super::statistics::{self, Scalar},
    Key,
};
use crate::{
    compiler::partition::{Partition, statistics::field},
    transaction::Row,
};
use anyhow::{Context, Result, ensure};
use num_bigint::BigInt;
pub(super) const fn width(spec: &Partition) -> usize {
    crate::compiler::partition::statistics::width(spec.aggregates.len())
}
pub(super) fn measure(spec: &Partition, row: &Row) -> Result<Vec<BigInt>> {
    statistics::measure(spec, row)?
        .into_iter()
        .map(|value| match value {
            Scalar::Integer(value) => Ok(value),
            Scalar::Numeric(_) => anyhow::bail!("expected integer statistic"),
        })
        .collect()
}
pub(super) fn encode(values: &[BigInt]) -> Row {
    values
        .iter()
        .enumerate()
        .map(|(index, value)| (field(index), Some(value.to_string())))
        .collect()
}
pub(super) fn decode(row: &Row, size: usize) -> Result<Vec<BigInt>> {
    ensure!(row.len() == size, "prefix statistic width mismatch");
    (0..size)
        .map(|index| {
            row.get(&field(index))
                .and_then(Option::as_deref)
                .context("missing prefix statistic")?
                .parse()
                .map_err(Into::into)
        })
        .collect()
}
pub(super) fn validate(values: &[BigInt]) -> Result<()> {
    let rows = values.first().context("missing prefix rows")?;
    ensure!(rows >= &BigInt::default(), "negative prefix rows");
    for pair in values[1..].chunks_exact(2) {
        statistics::validate_count(rows, &pair[0])?;
        statistics::validate_integer_sum(&pair[0], &pair[1])?;
    }
    Ok(())
}
pub(super) fn path(value: u64) -> Vec<(u32, u64)> {
    (0..=64).map(|depth| (depth, mask(value, depth))).collect()
}
const fn mask(value: u64, depth: u32) -> u64 {
    if depth == 0 { 0 } else { value & (u64::MAX << (64 - depth)) }
}
pub(super) fn cover(value: u64) -> Vec<(u32, u64)> {
    let mut nodes = Vec::new();
    for depth in 1..=64 {
        let bit = 1_u64 << (64 - depth);
        if value & bit != 0 {
            nodes.push((depth, mask(value, depth) ^ bit));
        }
    }
    nodes.push((64, value));
    nodes
}
pub(super) fn node(base: &Key, (depth, value): (u32, u64)) -> Key {
    let mut key = base.clone();
    key.push(format!("{depth:02x}:{value:016x}"));
    key
}
