//! Size-tiered logical runs; a multipack upload remains one run across restart.
use super::{Run, TraceSnapshot};
use crate::engine::{Batch, reader::BatchData};
use anyhow::{Context, Result};
use std::sync::Arc;

const TIER_FAN_IN: usize = 8;

impl<K: BatchData, V: BatchData> TraceSnapshot<K, V> {
    pub(super) async fn flush_tier(
        &self,
        writer: &crate::engine::dataflow::Arrangement<K, V>,
        delta: Batch<K, V>,
    ) -> Result<Self> {
        let mut runs = self
            .runs
            .iter()
            .filter(|run| matches!(run, Run::Object(_)))
            .cloned()
            .collect::<Vec<_>>();
        let mut cohorts = self.cohorts.clone();
        let changed = delta.iter().next().is_some();
        if changed {
            runs.push(Run::Memory(Arc::new(delta)));
            cohorts.push(1);
        }
        let selected =
            if changed { select_tier(&runs, &cohorts)? } else { vec![false; cohorts.len()] };
        let selected = super::window::restrict(&runs, &cohorts, &selected)?;
        let mut admitted = selected.clone();
        let (parts, merging) = super::ranges::select(&runs, &cohorts, &mut admitted).await?;
        let objects = merging.iter().filter(|r| matches!(r, Run::Object(_))).count();
        let output = if merging.is_empty() {
            Vec::new()
        } else {
            let subset = Self::from_runs(merging, self.generation, self.time)?;
            let compacted = match subset.compact_with(writer).await {
                Ok(compacted) => compacted,
                Err(error) if error.is::<super::merged::CoefficientOverflow>() => {
                    crate::engine::execution::service::escalation(true);
                    return writer.compact(self).await;
                }
                Err(error) => return Err(error),
            };
            compacted.runs
        };
        // A capped rewrite that did not reduce physical fan-in leaves
        // the same peers eligible again. Freeze their remaining fragments
        // together until new work accumulates.
        let frozen = if output.len() >= objects { &selected } else { &admitted };
        let (mut retained, mut retained_cohorts) =
            super::ranges::retain(parts, &cohorts, frozen, writer).await?;
        if !output.is_empty() {
            retained_cohorts.push(output.len());
            retained.extend(output);
        }
        if retained.len() > 128 {
            crate::engine::execution::service::escalation(false);
            return writer.compact(self).await;
        }
        let generation = self.generation.checked_add(1).context("trace generation overflow")?;
        let mut next = Self::from_runs(retained, generation, self.time)?;
        next.cohorts = retained_cohorts;
        next.logical_cache.clone_from(&self.logical_cache);
        Ok(next)
    }
}

fn select_tier<K: BatchData, V: BatchData>(
    runs: &[Run<K, V>],
    cohorts: &[usize],
) -> Result<Vec<bool>> {
    if let Some(selected) = super::overlap::select(runs, cohorts)? {
        return Ok(selected);
    }
    let mut tiers = Vec::with_capacity(cohorts.len());
    let mut counts = vec![0_usize; usize::try_from(usize::BITS)?];
    super::visit_cohorts(runs, cohorts, |_, cohort| {
        let rows = cohort.iter().try_fold(0_usize, |total, run| {
            let rows = run.row_count();
            total.checked_add(rows).context("flush row count overflow")
        })?;
        // Empty results have a real immutable root. Charge one scheduling unit
        // rather than rejecting valid empty arrangements or calling ilog2(0).
        let tier = usize::try_from(rows.max(1).ilog2())?;
        counts[tier] += 1;
        tiers.push(tier);
        Ok(())
    })?;
    let selected = counts.iter().position(|count| *count >= TIER_FAN_IN);
    Ok(tiers.into_iter().map(|tier| Some(tier) == selected).collect())
}
