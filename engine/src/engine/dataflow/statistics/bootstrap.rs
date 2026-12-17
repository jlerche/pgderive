//! Bounded raw additive state; SQL encoding occurs only at snapshot completion.
use super::{
    Additive,
    algebra::{Algebra, Budget, retained_bytes},
};
use crate::engine::{
    execution::{CapacityExceeded, Consolidator, Limits, Sealed, paired_record_size, record_size},
    reader::BatchData,
};
use anyhow::{Result, ensure};
use std::{
    collections::{BTreeMap, btree_map::Entry},
    sync::Arc,
};
pub trait SnapshotFold<K: BatchData, V: BatchData, S: BatchData>: Send {
    fn observe(&mut self, key: &K, row: &V, weight: i64) -> Result<()>;
    fn finish(self: Box<Self>) -> Result<Sealed<K, S>>;
}
pub(super) struct Grouped<K: BatchData, V: BatchData, S: BatchData, A: Additive> {
    algebra: Arc<Algebra<K, V, S, A>>,
    groups: BTreeMap<K, Resident<A>>,
    bytes: usize,
    contributions: usize,
    spilled: bool,
    partials: Consolidator<(K, String)>,
    limits: Limits,
    partial_bytes: usize,
}
#[derive(Default)]
struct Resident<A> {
    values: Vec<A>,
    charge: usize,
    key_bytes: usize,
}
impl<A: Additive> Resident<A> {
    fn new(width: usize, key_bytes: usize) -> Self {
        Self { values: vec![A::default(); width], charge: 0, key_bytes }
    }
    fn add(
        &mut self,
        key_bytes: usize,
        measured: Vec<A>,
        weight: i64,
        limits: Limits,
    ) -> Result<()> {
        ensure!(measured.len() == self.values.len(), "statistics measure width mismatch");
        for (total, value) in self.values.iter_mut().zip(measured) {
            total.add_scaled(&value, weight)?;
        }
        // Equal keys can have different encodings. Guard both the incoming and retained key.
        let serialized =
            paired_record_size(self.key_bytes.max(key_bytes), &self.values, limits.record_bytes)?;
        self.charge = retained_bytes(&self.values, serialized)?;
        ensure!(
            self.charge <= limits.resident_bytes,
            CapacityExceeded("snapshot statistic exceeds resident budget")
        );
        Ok(())
    }
}
impl<K: BatchData, V: BatchData, S: BatchData, A: Additive> Grouped<K, V, S, A> {
    pub(super) fn new(algebra: Arc<Algebra<K, V, S, A>>, limits: Limits) -> Result<Self> {
        ensure!((1..=super::MAX_WIDTH).contains(&algebra.width), "statistics width unsupported");
        let partial_bytes = (limits.resident_bytes / 4).min(1024 * 1024).max(limits.record_bytes);
        ensure!(
            partial_bytes < limits.resident_bytes,
            CapacityExceeded("snapshot statistics workspace cannot hold a record and spill buffer")
        );
        let partials = Consolidator::new(Limits {
            resident_bytes: partial_bytes,
            output_entries: limits.contributions,
            output_bytes: limits.scratch_bytes,
            ..limits
        })?;
        Ok(Self {
            algebra,
            groups: BTreeMap::new(),
            bytes: 0,
            contributions: 0,
            spilled: false,
            partials,
            limits: Limits { resident_bytes: limits.resident_bytes - partial_bytes, ..limits },
            partial_bytes,
        })
    }
    fn spill(&mut self) -> Result<()> {
        for (key, group) in std::mem::take(&mut self.groups) {
            self.partials.add((key, serde_json::to_string(&group.values)?), 1)?;
        }
        self.bytes = 0;
        self.spilled = true;
        Ok(())
    }
}
impl<K: BatchData, V: BatchData, S: BatchData, A: Additive> SnapshotFold<K, V, S>
    for Grouped<K, V, S, A>
{
    fn observe(&mut self, key: &K, row: &V, weight: i64) -> Result<()> {
        ensure!(
            self.contributions
                .checked_add(self.algebra.width)
                .is_some_and(|n| n <= self.limits.contributions),
            CapacityExceeded("snapshot statistics contribution limit exceeded")
        );
        self.contributions += self.algebra.width;
        let measured = (self.algebra.measure)(key, row)?;
        let key_bytes = record_size(key, self.limits.record_bytes)?;
        let full = self.groups.len() == self.limits.resident_entries;
        let mut entry = self.groups.entry(key.clone());
        // Keep the slot while the updated group is outside the retained budget.
        let mut group = match &mut entry {
            Entry::Occupied(slot) => std::mem::take(slot.get_mut()),
            Entry::Vacant(_) => Resident::new(self.algebra.width, key_bytes),
        };
        self.bytes -= group.charge;
        group.add(key_bytes, measured, weight, self.limits)?;
        if self.bytes > self.limits.resident_bytes - group.charge
            || (full && matches!(entry, Entry::Vacant(_)))
        {
            let retained_key = match entry {
                Entry::Occupied(slot) => slot.remove_entry().0,
                Entry::Vacant(slot) => slot.into_key(),
            };
            self.spill()?;
            entry = self.groups.entry(retained_key);
        }
        self.bytes += group.charge;
        *entry.or_default() = group;
        Ok(())
    }
    fn finish(mut self: Box<Self>) -> Result<Sealed<K, S>> {
        let mut output =
            Consolidator::new(Limits { resident_bytes: self.partial_bytes, ..self.limits })?;
        let mut budget = Budget::new(self.limits);
        if self.spilled {
            self.spill()?;
            let mut current: Option<(K, Resident<A>)> = None;
            self.partials.finish(|(key, encoded), weight| {
                if current.as_ref().is_some_and(|(prior, _)| *prior != key)
                    && let Some((prior, group)) = current.take()
                {
                    emit(&self.algebra, &mut budget, &mut output, prior, group.values)?;
                }
                let key_bytes = record_size(&key, self.limits.record_bytes)?;
                let (_, group) = current
                    .get_or_insert_with(|| (key, Resident::new(self.algebra.width, key_bytes)));
                group.add(
                    key_bytes,
                    serde_json::from_str(&encoded)?,
                    i64::try_from(weight)?,
                    self.limits,
                )
            })?;
            if let Some((key, group)) = current {
                emit(&self.algebra, &mut budget, &mut output, key, group.values)?;
            }
        } else {
            for (key, group) in self.groups {
                emit(&self.algebra, &mut budget, &mut output, key, group.values)?;
            }
        }
        output.seal()
    }
}

fn emit<K: BatchData, V: BatchData, S: BatchData, A: Additive>(
    algebra: &Algebra<K, V, S, A>,
    budget: &mut Budget,
    output: &mut Consolidator<(K, S)>,
    key: K,
    values: Vec<A>,
) -> Result<()> {
    budget.finish(&key, &values)?;
    if let Some(row) = (algebra.encode)(&key, values)? {
        output.add((key, row), 1)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use crate::engine::{
        dataflow::Statistics,
        execution::Limits,
        reader::{BatchCursor, BatchReader},
    };
    use anyhow::Result;
    use num_bigint::BigInt;
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    #[test]
    fn merged_group_must_fit_the_same_budget_as_each_partial() -> Result<()> {
        use crate::engine::execution::CapacityExceeded;
        use anyhow::Context as _;
        let operator = Statistics::new(
            1,
            |value: &i64| Ok(vec![BigInt::from(*value)]),
            |value| Ok(vec![BigInt::from(*value)]),
            |_: &i64, totals| Ok(Some(i64::try_from(&totals[0])?)),
        );
        // One digit fits exactly. Alternating keys forces the 9 and 1 into different partials.
        let one = serde_json::to_vec(&(1, [BigInt::from(9)]))?.len() + size_of::<BigInt>();
        let limits = Limits { record_bytes: 512, resident_bytes: 512 + one, ..Limits::default() };
        let merge = |first| {
            let mut fold = operator.snapshot_fold(limits)?;
            fold.observe(&1, &first, 1)?;
            fold.observe(&2, &1, 1)?;
            fold.observe(&1, &1, 1)?;
            fold.finish()
        };
        assert_eq!(merge(8)?.len(), 2);
        let error = merge(9).err().context("oversized merged group accepted")?;
        let failure =
            error.downcast_ref::<CapacityExceeded>().context("expected capacity error")?;
        assert_eq!(failure.0, "snapshot statistic exceeds resident budget");
        Ok(())
    }

    #[tokio::test]
    async fn raw_partial_spills_merge_before_any_finalization() -> Result<()> {
        let calls = Arc::new(AtomicUsize::new(0));
        let encoded = calls.clone();
        let operator = Statistics::with_measure(
            2,
            |_: &i64, v: &i64| Ok(vec![BigInt::from(1), BigInt::from(*v)]),
            |_: &String| Ok(vec![BigInt::from(0); 2]),
            move |_: &i64, v: Vec<BigInt>| {
                encoded.fetch_add(1, Ordering::SeqCst);
                Ok(Some(format!("{}:{}", v[0], v[1])))
            },
        );
        let limits = Limits {
            resident_bytes: 1024,
            resident_entries: 2,
            record_bytes: 512,
            spill_runs: 2,
            output_entries: 1000,
            ..Limits::default()
        };
        let mut fold = operator.snapshot_fold(limits)?;
        for n in 0..1000 {
            fold.observe(&(n % 100), &1, 1)?;
        }
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        let output = fold.finish()?;
        let mut cursor = output.cursor().await?;
        for key in 0..100 {
            assert_eq!(cursor.current(), Some((&key, &"10:10".to_owned(), 1)));
            cursor.advance().await?;
        }
        assert!(cursor.current().is_none());
        assert_eq!(calls.load(Ordering::SeqCst), 100);
        Ok(())
    }
}
