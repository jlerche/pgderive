//! Affected-partition transformation against pinned full-tuple bags.
use super::TimedBatch;
use crate::engine::{
    Batch,
    execution::{Consolidator, Limits},
    reader::BatchData,
    trace::TraceSnapshot,
};
use anyhow::{Context, Result, ensure};
use std::sync::Arc;
/// Per-tick record/evaluation work budget shared across affected partitions.
pub struct PartitionWork {
    remaining: usize,
}
impl PartitionWork {
    pub(crate) const fn new(remaining: usize) -> Self {
        Self { remaining }
    }
    #[cfg(test)]
    pub(crate) const fn remaining_for_test(&self) -> usize {
        self.remaining
    }
    /// Charge record visits or scalar aggregate evaluations before doing the work.
    ///
    /// # Errors
    /// Rejects work exceeding the configured complete operator-tick budget.
    pub fn charge(&mut self, amount: usize) -> Result<()> {
        self.remaining = self.remaining.checked_sub(amount).context(
            crate::engine::execution::CapacityExceeded("partition tick work limit exceeded"),
        )?;
        Ok(())
    }
}
pub type WorkOutput<'a, K, V> = (&'a mut PartitionWork, &'a mut Consolidator<(K, V)>);
type PartitionPrior<'a, K, V> = (&'a TraceSnapshot<K, V>, &'a TraceSnapshot<K, V>);
type Transform<K, V> =
    dyn Fn(&K, &Batch<(), V>, &mut PartitionWork) -> Result<Batch<(), V>> + Send + Sync;
/// Pure group transformation, differentiated at each complete input boundary.
///
/// The callback receives row occurrences as weighted full-tuple identities.
/// Callback semantics and codecs must be included in the owning plan revision.
#[derive(Clone)]
pub struct Partition<K: BatchData, V: BatchData> {
    transform: Arc<Transform<K, V>>,
}
impl<K: BatchData, V: BatchData> Partition<K, V> {
    /// Bind a partition evaluator with empty input mapped to empty output.
    /// The supplied callback is never invoked for an empty bag. This contract
    /// enables exact output retention; it is unsuitable for unseeded global aggregates.
    pub fn new_zero_preserving(
        transform: impl Fn(&K, &Batch<(), V>, &mut PartitionWork) -> Result<Batch<(), V>>
        + Send
        + Sync
        + 'static,
    ) -> Self {
        Self {
            transform: Arc::new(move |key, rows, work| {
                if rows.iter().next().is_none() {
                    Batch::from_updates([])
                } else {
                    transform(key, rows, work)
                }
            }),
        }
    }
    pub(crate) async fn accumulate(
        &self,
        input: &TimedBatch<Batch<K, V>>,
        state: PartitionPrior<'_, K, V>,
        limits: Limits,
        resources: WorkOutput<'_, K, V>,
    ) -> Result<()> {
        let (work, updates) = resources;
        let (prior, retained) = state;
        ensure!(prior.time() == retained.time(), "partition prior trace times differ");
        ensure!(prior.time().checked_add(1) == Some(input.time), "out-of-order partition tick");
        limits.check_batch(&input.batch)?;
        let mut entries = input.batch.iter().peekable();
        while let Some(((key, _), _)) = entries.peek().copied() {
            let mut changes = Vec::new();
            while let Some(((_, row), weight)) = entries.next_if(|((other, _), _)| other == key) {
                changes.push((((), row.clone()), *weight));
            }
            let before = read(prior, key, limits, work).await?;
            work.charge(changes.len())?;
            // apply() keeps the incoming representative on equal identities.
            // Preserve the old bag's representative, as exact tree consolidation did.
            let mut after = Batch::from_canonical(changes)?;
            after.apply(&before)?;
            limits.check_batch(&after)?;
            ensure!(
                after.iter().all(|(_, weight)| *weight > 0),
                "negative partition row multiplicity"
            );
            let old_output = read(retained, key, limits, work).await?;
            ensure!(
                before.iter().next().is_some() || old_output.iter().next().is_none(),
                "retained output for empty partition"
            );
            let new_output = (self.transform)(key, &after, work)?;
            for output in [&old_output, &new_output] {
                limits.check_batch(output)?;
                ensure!(
                    output.iter().all(|(_, weight)| *weight > 0),
                    "negative partition output multiplicity"
                );
            }
            work.charge(old_output.iter().count())?;
            work.charge(new_output.iter().count())?;
            drop(before);
            drop(after);
            old_output
                .for_each_owned(|((), value), weight| updates.add((key.clone(), value), -weight))?;
            new_output
                .for_each_owned(|((), value), weight| updates.add((key.clone(), value), weight))?;
        }
        Ok(())
    }
}
async fn read<K: BatchData, V: BatchData>(
    prior: &TraceSnapshot<K, V>,
    key: &K,
    limits: Limits,
    work: &mut PartitionWork,
) -> Result<Batch<(), V>> {
    let mut cursor = prior.key_cursor(key).await?;
    let mut rows = Vec::new();
    let mut bytes = 0_u64;
    while let Some((_, value, weight)) = cursor.current() {
        work.charge(1)?;
        ensure!(weight > 0, "negative prior partition multiplicity");
        ensure!(
            rows.len() < limits.output_entries && rows.len() < limits.contributions,
            crate::engine::execution::CapacityExceeded("partition entry limit exceeded")
        );
        bytes = bytes
            .checked_add(u64::try_from(crate::engine::execution::record_size(
                &(((), value), weight),
                limits.record_bytes,
            )?)?)
            .context("partition byte overflow")?;
        ensure!(
            bytes <= limits.output_bytes,
            crate::engine::execution::CapacityExceeded("partition byte limit exceeded")
        );
        rows.push((((), value.clone()), weight));
        cursor.advance().await?;
    }
    Batch::from_canonical(rows)
}
