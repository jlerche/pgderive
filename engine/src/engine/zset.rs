use super::weights::Accumulator;
use anyhow::{Context, Result, ensure};
use std::sync::{Arc, OnceLock};

/// A consolidated collection identified by complete tuples and signed weights.
#[derive(Debug, Clone)]
pub struct ZSet<T: Ord> {
    entries: Arc<Vec<(T, i64)>>,
    max_weight: u64,
    pub(super) sizing: Arc<OnceLock<super::batch_size::BatchSize>>,
}

/// Incremental canonical validation without a final whole-batch scan.
pub struct CanonicalBuilder<T: Ord> {
    entries: Vec<(T, i64)>,
    max_weight: u64,
}
impl<T: Ord> CanonicalBuilder<T> {
    pub(crate) const fn new() -> Self {
        Self { entries: Vec::new(), max_weight: 0 }
    }
    fn check(previous: Option<&T>, row: &(T, i64)) -> Result<()> {
        ensure!(row.1 != 0, "zero canonical weight");
        ensure!(previous.is_none_or(|previous| previous < &row.0), "noncanonical batch order");
        Ok(())
    }
    pub(crate) fn push(&mut self, row: (T, i64)) -> Result<()> {
        Self::check(self.entries.last().map(|row| &row.0), &row)?;
        self.max_weight = self.max_weight.max(row.1.unsigned_abs());
        self.entries.push(row);
        Ok(())
    }
    pub(crate) fn finish(self) -> ZSet<T> {
        ZSet {
            entries: Arc::new(self.entries),
            max_weight: self.max_weight,
            sizing: Arc::new(OnceLock::new()),
        }
    }
    fn from_entries(entries: Vec<(T, i64)>) -> Result<Self> {
        let mut previous = None;
        let mut max_weight = 0;
        for row in &entries {
            Self::check(previous, row)?;
            previous = Some(&row.0);
            max_weight = max_weight.max(row.1.unsigned_abs());
        }
        Ok(Self { entries, max_weight })
    }
}

impl<T: Ord> PartialEq for ZSet<T> {
    fn eq(&self, other: &Self) -> bool {
        self.entries == other.entries
    }
}
impl<T: Ord> Eq for ZSet<T> {}
impl<T: Ord> Default for ZSet<T> {
    fn default() -> Self {
        Self { entries: Arc::new(Vec::new()), max_weight: 0, sizing: Arc::new(OnceLock::new()) }
    }
}

impl<T: Ord + Clone> ZSet<T> {
    /// Consolidate updates, dropping zero weights.
    ///
    /// # Errors
    /// Returns an error on weight overflow.
    pub fn from_updates(updates: impl IntoIterator<Item = (T, i64)>) -> Result<Self> {
        let mut weights = Accumulator::default();
        for (tuple, weight) in updates {
            weights.add(tuple, weight);
        }
        Self::from_accumulator(weights)
    }

    /// Adopt already consolidated rows without rebuilding an exact accumulator.
    /// This boundary checks ordering and nonzero coefficients, never infers them.
    pub(crate) fn from_canonical(entries: Vec<(T, i64)>) -> Result<Self> {
        Ok(CanonicalBuilder::from_entries(entries)?.finish())
    }

    fn finalized(entries: Vec<(T, i64)>) -> Self {
        let max_weight = entries.iter().map(|(_, weight)| weight.unsigned_abs()).max().unwrap_or(0);
        Self { entries: Arc::new(entries), max_weight, sizing: Arc::new(OnceLock::new()) }
    }
    pub(crate) const fn max_weight(&self) -> u64 {
        self.max_weight
    }

    /// Iterate in deterministic tuple order.
    #[must_use]
    pub fn iter(&self) -> impl DoubleEndedIterator<Item = (&T, &i64)> + ExactSizeIterator + Clone {
        self.entries.iter().map(|(tuple, weight)| (tuple, weight))
    }

    pub(crate) fn key_range(
        &self,
        below: impl Fn(&T) -> bool,
        through: impl Fn(&T) -> bool,
    ) -> impl Iterator<Item = (&T, &i64)> {
        let start = self.entries.partition_point(|(tuple, _)| below(tuple));
        let rest = &self.entries[start..];
        let end = rest.partition_point(|(tuple, _)| through(tuple));
        rest[..end].iter().map(|(tuple, weight)| (tuple, weight))
    }

    // Only finalized, sorted, unique, nonzero entries can reach cursor storage.
    pub(super) fn shared_entries(&self) -> Arc<Vec<(T, i64)>> {
        Arc::clone(&self.entries)
    }

    /// Consume rows without rebuilding their container; copy only shared identities.
    pub(crate) fn for_each_owned(self, mut visit: impl FnMut(T, i64) -> Result<()>) -> Result<()> {
        match Arc::try_unwrap(self.entries) {
            Ok(entries) => entries.into_iter().try_for_each(|(tuple, weight)| visit(tuple, weight)),
            Err(entries) => {
                entries.iter().try_for_each(|(tuple, weight)| visit(tuple.clone(), *weight))
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn weight(&self, tuple: &T) -> i64 {
        self.entries
            .binary_search_by(|entry| entry.0.cmp(tuple))
            .map_or(0, |position| self.entries[position].1)
    }

    pub(crate) fn accumulate_weights(&self, delta: &Self, totals: &mut [num_bigint::BigInt]) {
        let mut position = 0;
        for ((tuple, _), total) in delta.iter().zip(totals) {
            position = super::search::advance(&self.entries, position, |row| row.0 < *tuple);
            if let Some((found, weight)) = self.entries.get(position)
                && found == tuple
            {
                *total += *weight;
            }
        }
    }

    /// Integrate one delta atomically, retaining the original state on error.
    ///
    /// # Errors
    /// Returns an error on weight overflow.
    pub fn apply(&mut self, delta: &Self) -> Result<()> {
        if delta.entries.is_empty() {
            return Ok(());
        }
        if self.entries.is_empty() {
            self.clone_from(delta);
            return Ok(());
        }
        let next = merge_canonical(&self.entries, &delta.entries)?;
        self.max_weight = next.iter().map(|(_, weight)| weight.unsigned_abs()).max().unwrap_or(0);
        self.entries = Arc::new(next);
        self.sizing = Arc::new(OnceLock::new());
        Ok(())
    }

    pub(super) fn from_accumulator(weights: Accumulator<T>) -> Result<Self> {
        Ok(Self::finalized(weights.finish()?))
    }
}

// Both inputs are already canonical: each complete identity occurs once per
// slice, so checked addition narrows exactly one final combined coefficient.
pub(super) fn merge_canonical<T: Ord + Clone>(
    prior: &[(T, i64)],
    delta: &[(T, i64)],
) -> Result<Vec<(T, i64)>> {
    let mut prior = prior.iter().peekable();
    let mut next = Vec::with_capacity(prior.len().max(delta.len()));
    for (tuple, weight) in delta {
        while let Some(entry) = prior.next_if(|entry| &entry.0 < tuple) {
            next.push(entry.clone());
        }
        let weight = prior.next_if(|entry| &entry.0 == tuple).map_or(Ok(*weight), |entry| {
            entry.1.checked_add(*weight).context("Z-set weight overflow")
        })?;
        if weight != 0 {
            next.push((tuple.clone(), weight));
        }
    }
    next.extend(prior.cloned());
    Ok(next)
}

#[cfg(test)]
mod tests {
    use super::merge_canonical;
    use crate::engine::{Batch, BatchBuilder};
    use anyhow::Result;
    #[test]
    fn consuming_entries_moves_unique_identities_and_copies_only_shared_rows() -> Result<()> {
        use std::sync::atomic::{AtomicUsize, Ordering};
        static CLONES: AtomicUsize = AtomicUsize::new(0);
        #[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
        struct Counted(i64);
        impl Clone for Counted {
            fn clone(&self) -> Self {
                CLONES.fetch_add(1, Ordering::Relaxed);
                Self(self.0)
            }
        }
        let batch = super::ZSet::from_updates([(Counted(1), -2), (Counted(2), 3)])?;
        CLONES.store(0, Ordering::Relaxed);
        let mut rows = Vec::new();
        batch.for_each_owned(|tuple, weight| {
            rows.push((tuple, weight));
            Ok(())
        })?;
        assert_eq!(CLONES.load(Ordering::Relaxed), 0);
        let batch = super::ZSet::from_canonical(rows)?;
        let pinned = batch.clone();
        let mut visited = 0;
        batch.for_each_owned(|_, _| {
            visited += 1;
            Ok(())
        })?;
        assert_eq!(visited, 2);
        assert_eq!(CLONES.load(Ordering::Relaxed), 2);
        assert_eq!(
            pinned.iter().map(|(value, weight)| (value.0, *weight)).collect::<Vec<_>>(),
            [(1, -2), (2, 3)]
        );
        pinned.for_each_owned(|_, _| Ok(()))?;
        assert_eq!(CLONES.load(Ordering::Relaxed), 2);
        Ok(())
    }
    #[test]
    fn empty_integration_reuses_canonical_storage() -> Result<()> {
        let delta = Batch::from_updates([((1, String::from("payload")), -3)])?;
        let mut state = Batch::default();
        state.apply(&delta)?;
        assert!(std::sync::Arc::ptr_eq(&state.entries, &delta.entries));
        assert!(std::sync::Arc::ptr_eq(&state.sizing, &delta.sizing));
        assert_eq!(state.max_weight(), 3);
        let before = state.clone();
        state.apply(&Batch::default())?;
        assert!(std::sync::Arc::ptr_eq(&state.entries, &before.entries));
        assert!(std::sync::Arc::ptr_eq(&state.sizing, &before.sizing));
        state.apply(&Batch::from_updates([((1, String::from("payload")), 3)])?)?;
        assert_eq!(state, Batch::default());
        assert_eq!(delta, before);
        Ok(())
    }
    #[test]
    fn canonical_merge_matches_exact_accumulation_for_signed_full_tuples() -> Result<()> {
        for before in [i64::MIN, -1, 0, 1, i64::MAX] {
            for delta in [i64::MIN, -1, 0, 1, i64::MAX] {
                let prior = Batch::from_updates([((1, 1), before), ((1, 2), -1), ((2, 3), 3)])?;
                let added = Batch::from_updates([((1, 1), delta), ((1, 2), 1), ((1, 4), -2)])?;
                let mut oracle = BatchBuilder::default();
                oracle.extend(&prior);
                oracle.extend(&added);
                let expected = oracle.finish();
                let actual = merge_canonical(&prior.shared_entries(), &added.shared_entries());
                assert_eq!(actual.is_ok(), expected.is_ok());
                if let (Ok(rows), Ok(expected)) = (actual, expected) {
                    assert_eq!(Batch::from_canonical(rows)?, expected);
                }
            }
        }
        Ok(())
    }
}
