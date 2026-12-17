//! Typed reversible scalar folds erased only at the operator registry boundary.
use crate::engine::{
    execution::{
        Limits, charge_contribution, paired_record_size, record_size, weighted_record_size,
    },
    reader::BatchData,
};
use anyhow::{Context, Result, ensure};
use num_bigint::BigInt;
use serde::Serialize;
use std::sync::Arc;

/// Exact signed addition. Intermediate values may contain negative counts;
/// SQL validity and narrowing belong to complete-group finalization.
pub trait Additive:
    Clone + Default + Serialize + serde::de::DeserializeOwned + Send + Sync + 'static
{
    /// Add another scalar multiplied by a signed full-tuple coefficient.
    ///
    /// # Errors
    /// Returns incompatible scalar domains or explicit arithmetic limits.
    fn add_scaled(&mut self, other: &Self, weight: i64) -> Result<()>;
    /// Whether every hidden contribution is zero, including scale/special counts.
    fn is_zero(&self) -> bool;
    /// Out-of-line scalar structure in addition to the serialized payload.
    fn indirect_bytes(&self) -> usize;
    /// Charge a JSON pair of an exactly measured tuple and this scalar.
    /// `tuple_bytes` must be the tuple's canonical JSON encoded length.
    ///
    /// # Errors
    /// Returns serialization or record-capacity failures.
    fn record_size(&self, tuple_bytes: usize, limit: usize) -> Result<usize> {
        paired_record_size(tuple_bytes, self, limit)
    }
}
impl Additive for BigInt {
    fn add_scaled(&mut self, other: &Self, weight: i64) -> Result<()> {
        match weight {
            1 => *self += other,
            -1 => *self -= other,
            _ => *self += other * weight,
        }
        Ok(())
    }
    fn is_zero(&self) -> bool {
        self == &Self::default()
    }
    fn indirect_bytes(&self) -> usize {
        0
    }
    fn record_size(&self, tuple_bytes: usize, limit: usize) -> Result<usize> {
        weighted_record_size(tuple_bytes, self, limit)
    }
}
type Measure<K, V, A> = dyn Fn(&K, &V) -> Result<Vec<A>> + Send + Sync;
type Decode<S, A> = dyn Fn(&S) -> Result<Vec<A>> + Send + Sync;
type Encode<K, S, A> = dyn Fn(&K, Vec<A>) -> Result<Option<S>> + Send + Sync;
pub(super) type FoldState<K, V, S> = Box<dyn Accumulator<K, V, S>>;
pub(super) struct Algebra<K, V, S, A> {
    pub(super) width: usize,
    pub(super) measure: Arc<Measure<K, V, A>>,
    decode: Arc<Decode<S, A>>,
    pub(super) encode: Arc<Encode<K, S, A>>,
}
impl<K: BatchData, V: BatchData, S: BatchData, A: Additive> Algebra<K, V, S, A> {
    pub(super) fn new(
        width: usize,
        measure: impl Fn(&K, &V) -> Result<Vec<A>> + Send + Sync + 'static,
        decode: impl Fn(&S) -> Result<Vec<A>> + Send + Sync + 'static,
        encode: impl Fn(&K, Vec<A>) -> Result<Option<S>> + Send + Sync + 'static,
    ) -> Self {
        Self {
            width,
            measure: Arc::new(measure),
            decode: Arc::new(decode),
            encode: Arc::new(encode),
        }
    }
    pub(super) fn create(self: &Arc<Self>, limits: Limits) -> Result<FoldState<K, V, S>> {
        ensure!((1..=super::MAX_WIDTH).contains(&self.width), "statistics width unsupported");
        Ok(Box::new(Fold {
            algebra: self.clone(),
            values: vec![A::default(); self.width],
            budget: Budget::new(limits),
        }))
    }
}
pub(super) trait Accumulator<K, V, S>: Send {
    fn observe(&mut self, key: &K, row: &V, weight: i64) -> Result<()>;
    fn finish_delta(&mut self, key: &K) -> Result<Option<Delta<K, S>>>;
}
struct Fold<K, V, S, A> {
    algebra: Arc<Algebra<K, V, S, A>>,
    values: Vec<A>,
    budget: Budget,
}
impl<K: BatchData, V: BatchData, S: BatchData, A: Additive> Accumulator<K, V, S>
    for Fold<K, V, S, A>
{
    fn observe(&mut self, key: &K, row: &V, weight: i64) -> Result<()> {
        let values = (self.algebra.measure)(key, row)?;
        ensure!(values.len() == self.values.len(), "statistics measure width mismatch");
        // Equal ordering keys can carry different serialized representatives.
        // Reuse only within this row, across its scalar columns.
        self.budget.key_bytes = None;
        for (column, (total, value)) in self.values.iter_mut().zip(values).enumerate() {
            total.add_scaled(&value, weight)?;
            self.budget.add(key, column, total)?;
        }
        Ok(())
    }
    fn finish_delta(&mut self, key: &K) -> Result<Option<Delta<K, S>>> {
        let before = self.budget.bytes;
        self.budget.finish(key, &self.values)?;
        if self.values.iter().all(Additive::is_zero) {
            self.values.fill(A::default());
            return Ok(None);
        }
        let serialized = usize::try_from(self.budget.bytes - before)?;
        let charge = retained_bytes(&self.values, serialized)?
            .checked_add(size_of::<Pending<K, V, S, A>>() + size_of::<Delta<K, S>>())
            .context("statistics pending charge overflow")?;
        let values = std::mem::replace(&mut self.values, vec![A::default(); self.algebra.width]);
        Ok(Some(Box::new(Pending { algebra: self.algebra.clone(), values, charge })))
    }
}

pub(super) fn retained_bytes<A: Additive>(values: &Vec<A>, serialized: usize) -> Result<usize> {
    let slots =
        values.capacity().checked_mul(size_of::<A>()).context("statistics slot overflow")?;
    values.iter().try_fold(
        serialized.checked_add(slots).context("statistics vector overflow")?,
        |bytes, value| {
            bytes.checked_add(value.indirect_bytes()).context("statistics payload overflow")
        },
    )
}

pub(super) type Delta<K, S> = Box<dyn Finalize<K, S>>;
pub(super) trait Finalize<K, S>: Send {
    fn charge(&self) -> usize;
    fn apply(self: Box<Self>, key: &K, before: Option<&S>) -> Result<Option<S>>;
}
struct Pending<K, V, S, A> {
    algebra: Arc<Algebra<K, V, S, A>>,
    values: Vec<A>,
    charge: usize,
}
impl<K: BatchData, V: BatchData, S: BatchData, A: Additive> Finalize<K, S> for Pending<K, V, S, A> {
    fn charge(&self) -> usize {
        self.charge
    }
    fn apply(mut self: Box<Self>, key: &K, before: Option<&S>) -> Result<Option<S>> {
        if let Some(row) = before {
            let values = (self.algebra.decode)(row)?;
            ensure!(values.len() == self.values.len(), "persisted statistics width mismatch");
            for (total, value) in self.values.iter_mut().zip(values.iter()) {
                total.add_scaled(value, 1)?;
            }
        }
        (self.algebra.encode)(key, self.values)
    }
}

pub(super) struct Budget {
    limits: Limits,
    contributions: usize,
    entries: usize,
    bytes: u64,
    key_bytes: Option<usize>,
}
impl Budget {
    pub(super) const fn new(limits: Limits) -> Self {
        Self { limits, contributions: 0, entries: 0, bytes: 0, key_bytes: None }
    }
    fn add<K: BatchData, A: Additive>(&mut self, key: &K, column: usize, value: &A) -> Result<()> {
        charge_contribution(&mut self.contributions, self.limits.contributions)?;
        self.size(key, column, value)?;
        Ok(())
    }
    fn size<K: BatchData, A: Additive>(
        &mut self,
        key: &K,
        column: usize,
        value: &A,
    ) -> Result<usize> {
        let key_bytes = if let Some(bytes) = self.key_bytes {
            bytes
        } else {
            let bytes = record_size(key, self.limits.record_bytes)?;
            self.key_bytes = Some(bytes);
            bytes
        };
        value.record_size(tuple_size(key_bytes, column)?, self.limits.record_bytes)
    }
    pub(super) fn finish<K: BatchData, A: Additive>(
        &mut self,
        key: &K,
        values: &[A],
    ) -> Result<()> {
        self.key_bytes = None;
        for (column, value) in values.iter().enumerate().filter(|(_, value)| !value.is_zero()) {
            self.entries = self.entries.checked_add(1).context("output entry count overflow")?;
            ensure!(
                self.entries <= self.limits.output_entries,
                crate::engine::execution::CapacityExceeded("output entry limit exceeded")
            );
            let bytes = self.size(key, column, value)?;
            self.bytes = self
                .bytes
                .checked_add(u64::try_from(bytes)?)
                .context("output byte count overflow")?;
            ensure!(
                self.bytes <= self.limits.output_bytes,
                crate::engine::execution::CapacityExceeded("output byte limit exceeded")
            );
        }
        self.key_bytes = None;
        Ok(())
    }
}

fn tuple_size(key_bytes: usize, column: usize) -> Result<usize> {
    let digits = usize::try_from(column.checked_ilog10().map_or(1, |value| value + 1))?;
    key_bytes
        .checked_add(digits)
        .and_then(|bytes| bytes.checked_add(3))
        .context("statistics tuple size overflow")
}

#[cfg(test)]
mod tests;
