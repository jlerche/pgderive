//! Reversible numeric SUM, including display scales and removable special values.
use super::{LIMIT, Numeric, power};
use anyhow::{Context, Result, ensure};
use num_bigint::BigInt;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Sum {
    coefficient: BigInt,
    scale: u32,
    scales: BTreeMap<u32, BigInt>,
    nan: BigInt,
    positive: BigInt,
    negative: BigInt,
}
impl Sum {
    pub(crate) fn measure(text: &str) -> Result<Self> {
        let mut value = Self::default();
        match Numeric::parse(text)? {
            Numeric::Finite { coefficient, scale } => {
                value.coefficient = coefficient;
                value.scale = scale;
                value.scales.insert(scale, 1.into());
            }
            Numeric::Nan => value.nan = 1.into(),
            Numeric::Infinity => value.positive = 1.into(),
            Numeric::NegativeInfinity => value.negative = 1.into(),
        }
        Ok(value)
    }
    pub(crate) fn add_scaled(&mut self, other: &Self, weight: i64) {
        let scale = self.scale.max(other.scale);
        self.coefficient = &self.coefficient * power(scale - self.scale)
            + &other.coefficient * power(scale - other.scale) * weight;
        self.scale = scale;
        for (scale, count) in &other.scales {
            let total = self.scales.entry(*scale).or_default();
            *total += count * weight;
            if *total == BigInt::default() {
                self.scales.remove(scale);
            }
        }
        self.nan += &other.nan * weight;
        self.positive += &other.positive * weight;
        self.negative += &other.negative * weight;
    }
    pub(crate) fn display_scale(&self) -> Option<u32> {
        self.scales.last_key_value().map(|(scale, _)| *scale)
    }
    pub(crate) fn is_zero(&self) -> bool {
        self.coefficient == BigInt::default()
            && self.scales.is_empty()
            && self.nan == BigInt::default()
            && self.positive == BigInt::default()
            && self.negative == BigInt::default()
    }
    pub(crate) fn has_canonical_scale(&self) -> bool {
        self.scale == self.display_scale().unwrap_or_default()
    }
    pub(crate) fn canonical(&self, count: &BigInt) -> Result<Self> {
        ensure!(usize::try_from(self.scale)? <= LIMIT, "numeric statistic scale exceeds budget");
        let mut total = &self.nan + &self.positive + &self.negative;
        for special in [&self.nan, &self.positive, &self.negative] {
            ensure!(special >= &BigInt::default(), "negative numeric special count");
        }
        for (scale, count) in &self.scales {
            ensure!(usize::try_from(*scale)? <= LIMIT, "numeric statistic scale exceeds budget");
            ensure!(count > &BigInt::default(), "nonpositive numeric scale count");
            total += count;
        }
        ensure!(&total == count, "numeric statistic non-NULL count mismatch");
        ensure!(
            !self.scales.is_empty() || self.coefficient == BigInt::default(),
            "numeric sum without finite inputs"
        );
        let mut result = self.clone();
        result.scale = self.scales.last_key_value().map_or(0, |(scale, _)| *scale);
        result.coefficient = if result.scale >= self.scale {
            &self.coefficient * power(result.scale - self.scale)
        } else {
            let divisor = power(self.scale - result.scale);
            ensure!(
                &self.coefficient % &divisor == BigInt::default(),
                "numeric statistic scale loses precision"
            );
            &self.coefficient / divisor
        };
        Ok(result)
    }
    pub(crate) fn result(&self, count: &BigInt) -> Result<Option<String>> {
        self.value(count)?
            .map(|value| match value {
                Numeric::Finite { coefficient, scale } => {
                    Ok(Numeric::finite(coefficient, scale)?.text())
                }
                other => Ok(other.text()),
            })
            .transpose()
    }
    fn value(&self, count: &BigInt) -> Result<Option<Numeric>> {
        let value = self.canonical(count)?;
        if count == &BigInt::default() {
            return Ok(None);
        }
        if value.nan > BigInt::default()
            || (value.positive > BigInt::default() && value.negative > BigInt::default())
        {
            return Ok(Some(Numeric::Nan));
        }
        if value.positive > BigInt::default() {
            return Ok(Some(Numeric::Infinity));
        }
        if value.negative > BigInt::default() {
            return Ok(Some(Numeric::NegativeInfinity));
        }
        Ok(Some(Numeric::Finite { coefficient: value.coefficient, scale: value.scale }))
    }
    pub(crate) fn average_ratio(&self, count: &BigInt) -> Result<Option<String>> {
        let count_i64 = i64::try_from(count).context("AVG non-NULL count overflow")?;
        Ok(self.value(count)?.map(|sum| format!("{}/{count_i64}", sum.text())))
    }
}

#[cfg(test)]
mod tests;
