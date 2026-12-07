//! Direct group differentiation over pinned cursors and complete signed deltas.
use super::{PartitionWork, TimedBatch};
use crate::engine::{
    Batch,
    execution::Limits,
    reader::{BatchData, Entry},
    trace::{KeyCursor, TraceSnapshot},
};
use anyhow::{Context, Result, ensure};
use std::{borrow::Borrow, future::Future, pin::Pin, sync::Arc};
/// Asynchronous result of one affected group's direct delta evaluation.
pub type GroupFuture<'a, V> = Pin<Box<dyn Future<Output = Result<Batch<(), V>>> + Send + 'a>>;
type Transform<K, V> =
    dyn for<'a> Fn(GroupInput<'a, K, V>, &'a mut PartitionWork) -> GroupFuture<'a, V> + Send + Sync;
type DeltaRows<V> = Arc<Vec<Entry<(), V>>>;
/// Pinned old state and complete changes for one navigation key.
pub struct GroupInput<'a, K: BatchData, V: BatchData> {
    /// Affected navigation key; full values retain independent tuple identity.
    pub key: &'a K,
    /// Complete consolidated changes for this key at this committed boundary.
    pub delta: &'a Batch<(), V>,
    /// Shared resource limits.
    pub limits: Limits,
    prior: &'a TraceSnapshot<K, V>,
}
impl<K: BatchData, V: BatchData> GroupInput<'_, K, V> {
    /// Open old state without materializing the group.
    ///
    /// # Errors
    /// Returns selected-block read, integrity or arithmetic failures.
    pub async fn before(&self) -> Result<GroupCursor<K, V>> {
        Ok(GroupCursor { prior: self.prior.key_cursor(self.key).await?, delta: None, index: 0 })
    }
    /// Overlay the signed tick delta on old state, without rebuilding the old bag.
    /// Changed identities have already passed nonnegative membership validation.
    ///
    /// # Errors
    /// Returns selected-block read, integrity or arithmetic failures.
    pub async fn after(&self) -> Result<GroupCursor<K, V>> {
        Ok(GroupCursor {
            prior: self.prior.key_cursor(self.key).await?,
            delta: Some(self.delta.shared_entries()),
            index: 0,
        })
    }
}
/// Forward-only merge of retained full identities and a bounded tick delta.
#[derive(Clone)]
pub struct GroupCursor<K: BatchData, V: BatchData> {
    prior: KeyCursor<K, V>,
    delta: Option<DeltaRows<V>>,
    index: usize,
}
impl<K: BatchData, V: BatchData> GroupCursor<K, V> {
    /// Read the next nonzero full identity, charging every candidate visited.
    ///
    /// # Errors
    /// Returns read/integrity, resource, negative multiplicity or overflow errors.
    pub async fn next(&mut self, work: &mut PartitionWork) -> Result<Option<(V, i64)>> {
        let mut next = self.clone();
        let row = next.next_inner(work).await?;
        *self = next;
        Ok(row)
    }
    async fn next_inner(&mut self, work: &mut PartitionWork) -> Result<Option<(V, i64)>> {
        loop {
            let old = self.prior.current().map(|(_, value, weight)| (value, weight));
            let changed = self
                .delta
                .as_deref()
                .and_then(|delta| delta.get(self.index))
                .map(|(((), value), weight)| (value, *weight));
            let value =
                old.map(|(value, _)| value).into_iter().chain(changed.map(|row| row.0)).min();
            let Some(value) = value else { return Ok(None) };
            work.charge(1)?;
            let old = old.filter(|(candidate, _)| *candidate == value).map(|(_, weight)| weight);
            let changed =
                changed.filter(|(candidate, _)| *candidate == value).map(|(_, weight)| weight);
            let weight = old.unwrap_or_default().checked_add(changed.unwrap_or_default());
            let row = weight.filter(|&weight| weight > 0).map(|weight| (value.clone(), weight));
            // Reads retain precedence over coefficient errors. Clone only
            // emitted identities before advancing the cursor that pins them.
            if old.is_some() {
                self.prior.advance().await?;
            }
            let weight = weight.context("group coefficient overflow")?;
            self.index += usize::from(changed.is_some());
            ensure!(weight >= 0, "negative group membership");
            if row.is_some() {
                return Ok(row);
            }
        }
    }
}
/// Cursor-based incremental group operator. Callbacks emit Q(new)-Q(old).
/// Every changed identity is validated before callbacks may stop reading early.
#[derive(Clone)]
pub struct Group<K: BatchData, V: BatchData> {
    transform: Arc<Transform<K, V>>,
}
impl<K: BatchData, V: BatchData> Group<K, V> {
    /// Bind a direct incremental evaluator; empty input must map to empty output.
    #[must_use]
    pub fn new(
        transform: impl for<'a> Fn(GroupInput<'a, K, V>, &'a mut PartitionWork) -> GroupFuture<'a, V>
        + Send
        + Sync
        + 'static,
    ) -> Self {
        Self { transform: Arc::new(transform) }
    }
    /// Differentiate affected keys against one old committed boundary.
    ///
    /// # Errors
    /// Rejects clocks, invalid deltas, resource excesses, callback and I/O failures.
    #[cfg(test)]
    pub(crate) async fn evaluate<B: Borrow<Batch<K, V>> + Sync>(
        &self,
        input: &TimedBatch<B>,
        prior: &TraceSnapshot<K, V>,
        limits: Limits,
    ) -> Result<TimedBatch<Batch<K, V>>> {
        let mut work = PartitionWork::new(limits.contributions);
        let mut output = crate::engine::execution::Consolidator::new(limits)?;
        self.accumulate(input, prior, limits, (&mut work, &mut output)).await?;
        Ok(TimedBatch { time: input.time, batch: output.finish_batch()? })
    }
    pub(crate) async fn accumulate<B: Borrow<Batch<K, V>> + Sync>(
        &self,
        input: &TimedBatch<B>,
        prior: &TraceSnapshot<K, V>,
        limits: Limits,
        resources: super::WorkOutput<'_, K, V>,
    ) -> Result<()> {
        let (work, output) = resources;
        ensure!(prior.time().checked_add(1) == Some(input.time), "out-of-order group tick");
        limits.check_batch(input.batch.borrow())?;
        prior.validate_bag_delta(input.batch.borrow()).await?;
        let entries = input.batch.borrow().shared_entries();
        let mut remaining = entries.as_slice();
        while let Some(((key, _), _)) = remaining.first() {
            // Canonical full identities already put every navigation key in one
            // contiguous range. Retain the input instead of rebuilding a map.
            let length = remaining.partition_point(|((candidate, _), _)| candidate == key);
            let (changes, rest) = remaining.split_at(length);
            work.charge(changes.len())?;
            let delta = Batch::from_canonical(
                changes.iter().map(|((_, value), weight)| (((), value.clone()), *weight)).collect(),
            )?;
            let result =
                (self.transform)(GroupInput { key, delta: &delta, prior, limits }, work).await?;
            limits.check_batch(&result)?;
            result
                .for_each_owned(|((), value), weight| output.add((key.clone(), value), weight))?;
            remaining = rest;
        }
        Ok(())
    }
}

#[cfg(test)]
mod storage_tests {
    use super::GroupInput;
    use crate::engine::{
        Batch,
        dataflow::PartitionWork,
        execution::Limits,
        trace::{Run, TraceSnapshot},
    };
    use anyhow::Result;
    use std::sync::Arc;

    #[tokio::test]
    async fn overlays_share_the_canonical_delta() -> Result<()> {
        let delta = Batch::from_updates([(((), String::from("payload")), 2)])?;
        let prior = TraceSnapshot::<i64, String>::empty();
        let input = GroupInput { key: &7, delta: &delta, prior: &prior, limits: Limits::default() };
        let first = input.after().await?;
        let second = input.after().await?;
        let shared = delta.shared_entries();
        assert!(first.delta.as_ref().is_some_and(|rows| Arc::ptr_eq(rows, &shared)));
        assert!(second.delta.as_ref().is_some_and(|rows| Arc::ptr_eq(rows, &shared)));
        Ok(())
    }

    #[tokio::test]
    async fn before_cursors_need_no_delta_storage_and_retry_independently() -> Result<()> {
        let rows = Batch::from_updates([((7, String::from("old")), 2)])?;
        let prior = TraceSnapshot::empty().append_validated(Run::Memory(Arc::new(rows)), 1)?;
        let delta = Batch::from_updates([(((), String::from("new")), 1)])?;
        let input = GroupInput { key: &7, delta: &delta, prior: &prior, limits: Limits::default() };
        let mut cursor = input.before().await?;
        let mut pinned = cursor.clone();
        assert!(cursor.delta.is_none());
        assert!(pinned.delta.is_none());
        assert!(cursor.next(&mut PartitionWork::new(0)).await.is_err());
        let mut work = PartitionWork::new(8);
        assert_eq!(cursor.next(&mut work).await?, Some((String::from("old"), 2)));
        assert_eq!(cursor.next(&mut work).await?, None);
        assert_eq!(pinned.next(&mut work).await?, Some((String::from("old"), 2)));
        assert_eq!(pinned.next(&mut work).await?, None);
        Ok(())
    }
}
