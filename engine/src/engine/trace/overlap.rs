//! Cross-tier consolidation for balanced overlapping logical runs.
use super::Run;
use crate::engine::reader::BatchData;
use anyhow::{Context as _, Result};

struct Cohort<'a, K> {
    rows: usize,
    bounds: Option<(&'a K, &'a K)>,
}
impl<K: BatchData, V: BatchData> Run<K, V> {
    pub(super) fn row_count(&self) -> usize {
        match self {
            Self::Object(batch) => batch.row_count(),
            Self::Memory(batch) => batch.iter().len(),
        }
    }
    pub(super) fn key_bounds(&self) -> Option<(&K, &K)> {
        match self {
            Self::Object(batch) => batch.key_bounds(),
            Self::Memory(batch) => {
                let mut rows = batch.iter();
                let ((first, _), _) = rows.next()?;
                let last = rows.next_back().map_or(first, |((key, _), _)| key);
                Some((first, last))
            }
        }
    }
}
fn describe<K: BatchData, V: BatchData>(runs: &[Run<K, V>]) -> Result<Cohort<'_, K>> {
    let mut rows = 0_usize;
    let mut bounds: Option<(&K, &K)> = None;
    for run in runs {
        let count = run.row_count();
        rows = rows.checked_add(count).context("overlap cohort row count overflow")?;
        if let Some((first, last)) = run.key_bounds() {
            bounds = Some(
                bounds.map_or((first, last), |(lower, upper)| (lower.min(first), upper.max(last))),
            );
        }
    }
    Ok(Cohort { rows, bounds })
}
fn balanced<K>(cohorts: &[Cohort<'_, K>], mut selected: Vec<usize>) -> Result<(Vec<usize>, usize)> {
    selected.sort_unstable_by_key(|&index| (cohorts[index].rows, index));
    let mut total = selected.iter().try_fold(0_usize, |total, index| {
        total.checked_add(cohorts[*index].rows).context("overlap row budget overflow")
    })?;
    // Wait for peers to balance a dominant base. Until then, only merge
    // smaller groups to avoid rewriting nearly the same inputs twice.
    let mut ceiling = usize::MAX;
    while selected.len() >= 4 {
        let rows = cohorts[selected[selected.len() - 1]].rows;
        if rows > total / 2 {
            ceiling = rows / 2;
        } else if total <= ceiling {
            return Ok((selected, total));
        }
        selected.pop();
        total -= rows;
    }
    Ok((Vec::new(), 0))
}
pub(super) fn select<K: BatchData, V: BatchData>(
    runs: &[Run<K, V>],
    counts: &[usize],
) -> Result<Option<Vec<bool>>> {
    let mut cohorts = Vec::with_capacity(counts.len());
    super::visit_cohorts(runs, counts, |_, group| {
        cohorts.push(describe(group)?);
        Ok(())
    })?;
    let mut best = Vec::new();
    let mut best_rows = usize::MAX;
    for anchor in cohorts.iter().filter_map(|cohort| cohort.bounds.map(|bounds| bounds.0)) {
        let selected = cohorts
            .iter()
            .enumerate()
            .filter(|(_, cohort)| cohort.bounds.is_some_and(|(a, b)| a <= anchor && anchor <= b))
            .map(|(index, _)| index)
            .collect();
        let (selected, rows) = balanced(&cohorts, selected)?;
        if selected.len() > best.len() || (selected.len() == best.len() && rows < best_rows) {
            best = selected;
            best_rows = rows;
        }
    }
    Ok((!best.is_empty()).then(|| (0..counts.len()).map(|index| best.contains(&index)).collect()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::Batch;
    use std::sync::Arc;
    fn run(key: i64, rows: i64) -> Result<Run<i64, i64>> {
        Ok(Run::Memory(Arc::new(Batch::from_updates((0..rows).map(|v| ((key, v), 1)))?)))
    }
    #[test]
    fn cross_tier_history_is_balanced_without_inferring_unique_values() -> Result<()> {
        let runs = [1, 2, 4, 6].map(|rows| run(0, rows)).into_iter().collect::<Result<Vec<_>>>()?;
        assert_eq!(select(&runs, &[1; 4])?, Some(vec![true; 4]));
        let disjoint = (0..4).map(|key| run(key, 2)).collect::<Result<Vec<_>>>()?;
        assert!(select(&disjoint, &[1; 4])?.is_none());
        Ok(())
    }
    #[test]
    fn dominant_base_is_excluded_and_multipack_cohorts_remain_atomic() -> Result<()> {
        let runs =
            [1024, 1, 1, 1, 1].map(|rows| run(0, rows)).into_iter().collect::<Result<Vec<_>>>()?;
        assert_eq!(select(&runs, &[1; 5])?, Some(vec![false, true, true, true, true]));
        assert!(select(&runs[..4], &[1; 4])?.is_none());
        let packs = (0..8).map(|_| run(0, 1)).collect::<Result<Vec<_>>>()?;
        assert!(select(&packs, &[6, 1, 1])?.is_none());
        assert_eq!(select(&packs, &[2, 2, 2, 2])?, Some(vec![true; 4]));
        assert!(select(&packs, &[2, 2]).is_err());
        Ok(())
    }
    #[test]
    fn near_balance_waits_for_peers_without_blocking_smaller_groups() -> Result<()> {
        let runs = [16, 5, 3, 2, 2, 1, 3]
            .map(|rows| run(0, rows))
            .into_iter()
            .collect::<Result<Vec<_>>>()?;
        assert!(select(&runs[..5], &[1; 5])?.is_none());
        assert_eq!(select(&runs[..6], &[1; 6])?, Some(vec![false, false, true, true, true, true]));
        assert_eq!(select(&runs, &[1; 7])?, Some(vec![true; 7]));
        Ok(())
    }
    #[test]
    fn empty_runs_are_not_overlapping_and_sparse_envelopes_are_conservative() -> Result<()> {
        let empty = (0..4).map(|_| run(0, 0)).collect::<Result<Vec<_>>>()?;
        assert!(select(&empty, &[1; 4])?.is_none());
        let sparse = (0..4)
            .map(|i| {
                Ok(Run::Memory(Arc::new(Batch::from_updates([((i, i), 1), ((100 + i, i), 1)])?)))
            })
            .collect::<Result<Vec<_>>>()?;
        assert_eq!(select(&sparse, &[1; 4])?, Some(vec![true; 4]));
        Ok(())
    }
}
