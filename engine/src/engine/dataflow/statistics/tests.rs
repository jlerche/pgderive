use super::Statistics;
use crate::engine::{
    Batch,
    dataflow::{Arrangement, TimedBatch},
    execution::Limits,
};
use anyhow::{Result, ensure};
use num_bigint::BigInt;
use object_store::memory::InMemory;
use std::{collections::BTreeMap, sync::Arc};
type Value = (i64, Option<i64>);
type Aggregate = Statistics<Option<i64>, Value, Vec<i64>>;
fn aggregate() -> Aggregate {
    Statistics::with_measure(
        3,
        |_, row: &Value| {
            Ok(vec![
                BigInt::from(1),
                BigInt::from(i64::from(row.1.is_some())),
                BigInt::from(row.1.unwrap_or_default()),
            ])
        },
        |state: &Vec<i64>| Ok(state.iter().copied().map(BigInt::from).collect()),
        |_, values| {
            ensure!(values[0] >= BigInt::default(), "negative group count");
            let values =
                values.iter().cloned().map(i64::try_from).collect::<Result<Vec<_>, _>>()?;
            Ok((values[0] != 0).then_some(values))
        },
    )
}
#[tokio::test]
async fn ordered_and_spilled_statistics_match_independent_group_state() -> Result<()> {
    let writer = Arrangement::new(Arc::new(InMemory::new()), "ordered-stats".into(), 4)?;
    let mut state = writer.empty();
    let mut source = BTreeMap::new();
    let operator = aggregate();
    for time in 1_i64..=32 {
        let mut changes = Vec::new();
        let id = time % 11;
        if let Some(old) = source.remove(&id) {
            changes.push((old, -1));
        }
        if time % 5 != 0 {
            let row = (
                (time % 4 != 0).then_some(time % 3),
                (id, (time % 3 != 0).then_some(time % 17 - 8)),
            );
            source.insert(id, row);
            changes.push((row, 1));
        }
        let input = TimedBatch { time: u64::try_from(time)?, batch: Batch::from_updates(changes)? };
        let ordered = operator.evaluate(&input, &state, Limits::default()).await?;
        let spilled = operator
            .evaluate(&input, &state, Limits { resident_entries: 1, ..Limits::default() })
            .await?;
        assert_eq!(ordered.batch, spilled.batch);
        state = writer.stage(&state, &ordered).await?;
        let mut oracle = BTreeMap::<Option<i64>, Vec<i64>>::new();
        for (key, (_, value)) in source.values() {
            let total = oracle.entry(*key).or_insert_with(|| vec![0; 3]);
            total[0] += 1;
            total[1] += i64::from(value.is_some());
            total[2] += value.unwrap_or_default();
        }
        assert_eq!(
            state.materialize().await?,
            Batch::from_updates(oracle.into_iter().map(|row| (row, 1)))?
        );
    }
    Ok(())
}
#[tokio::test]
async fn ordered_statistics_keep_contribution_and_intermediate_output_limits() -> Result<()> {
    let writer = Arrangement::new(Arc::new(InMemory::new()), "ordered-limits".into(), 4)?;
    let input = TimedBatch { time: 1, batch: Batch::from_updates([((Some(0), (1, Some(2))), 1)])? };
    let operator = aggregate();
    for limits in [
        Limits { contributions: 1, ..Limits::default() },
        Limits { output_entries: 2, ..Limits::default() },
    ] {
        assert!(operator.evaluate(&input, &writer.empty(), limits).await.is_err());
    }
    let output = operator
        .evaluate(&input, &writer.empty(), Limits { scratch_bytes: 1, ..Limits::default() })
        .await?;
    assert_eq!(output.batch, Batch::from_updates([((Some(0), vec![1, 1, 2]), 1)])?);
    Ok(())
}

#[tokio::test]
async fn queued_statistics_preserve_oracle_and_cumulative_limits() -> Result<()> {
    let writer = Arrangement::new(Arc::new(InMemory::new()), "queued-stats".into(), 4)?;
    let input = TimedBatch {
        time: 1,
        batch: Batch::from_updates((0..32_i64).map(|key| ((Some(key), (key, Some(key))), 1)))?,
    };
    let expected = Batch::from_updates((0..32_i64).map(|key| ((Some(key), vec![1, 1, key]), 1)))?;
    for entries in [1, 4096] {
        let output = aggregate()
            .evaluate(
                &input,
                &writer.empty(),
                Limits { resident_entries: entries, ..Limits::default() },
            )
            .await?;
        assert_eq!(output.batch, expected);
        for limits in [
            Limits { contributions: 64, ..Limits::default() },
            Limits { output_entries: 64, ..Limits::default() },
        ] {
            assert!(aggregate().evaluate(&input, &writer.empty(), limits).await.is_err());
        }
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn metadata_preparation_is_bounded_and_cancelled_groups_do_no_reads() -> Result<()> {
    use crate::engine::{
        reader::{BlockCache, ObjectBatch},
        tests::store::Store,
        trace::{Run, TraceSnapshot},
    };
    use std::sync::atomic::Ordering;
    let mut store = Store::unpaced();
    store.read_delay = std::time::Duration::from_millis(20);
    let store = Arc::new(store);
    let initial = Batch::from_updates((0..512_i64).map(|key| ((Some(key), vec![1, 1, key]), 1)))?;
    let root = ObjectBatch::write(store.clone(), &initial, "metadata-stats", 1).await?;
    let input = TimedBatch {
        time: 2,
        batch: Batch::from_updates((0..32_i64).map(|n| ((Some(n * 16), (n, Some(1))), 1)))?,
    };
    let expected = Batch::from_updates((0..32_i64).flat_map(|n| {
        let key = n * 16;
        [((Some(key), vec![1, 1, key]), -1), ((Some(key), vec![2, 2, key + 1]), 1)]
    }))?;
    for entries in [1, 64] {
        let mut cache = BlockCache::new(16 * 1024 * 1024, 512);
        // Force genuinely cold metadata jobs independently of window retention.
        cache.disable_index_retention();
        let cache = Arc::new(cache);
        let object =
            ObjectBatch::open_with_cache(store.clone(), root.clone(), "metadata-stats", cache)
                .await?;
        let prior = TraceSnapshot::empty().append_runs_validated(vec![Run::Object(object)], 1)?;
        store.read_peak.store(0, Ordering::SeqCst);
        let output = aggregate()
            .evaluate(&input, &prior, Limits { resident_entries: entries, ..Limits::default() })
            .await?;
        assert_eq!(output.batch, expected);
        let peak = store.read_peak.load(Ordering::SeqCst);
        assert!(peak <= crate::engine::reader::READ_CONCURRENCY.min(entries));
        if entries > 1 {
            assert!(peak > 1);
        }
        let cancelled = TimedBatch {
            time: 2,
            batch: Batch::from_updates((0..32_i64).flat_map(|n| {
                [((Some(n * 16), (0, Some(3))), -1), ((Some(n * 16), (1, Some(3))), 1)]
            }))?,
        };
        let before = store.reads.load(Ordering::SeqCst);
        assert_eq!(
            aggregate().evaluate(&cancelled, &prior, Limits::default()).await?.batch,
            Batch::default()
        );
        assert_eq!(store.reads.load(Ordering::SeqCst), before);
    }
    Ok(())
}

#[tokio::test]
async fn ordered_statistics_coalesce_past_the_first_pin_budget() -> Result<()> {
    use crate::engine::{
        reader::{BlockCache, ObjectBatch},
        tests::store::Store,
        trace::{Run, TraceSnapshot},
    };
    use std::sync::atomic::Ordering;
    let store = Arc::new(Store::unpaced());
    let initial = Batch::from_updates((0..4096_i64).map(|k| ((Some(k), vec![1, 1, k * k]), 1)))?;
    let root = ObjectBatch::write(store.clone(), &initial, "waves", 128).await?;
    let keys = (0..4096_i64).step_by(128);
    let input = TimedBatch {
        time: 2,
        batch: Batch::from_updates(keys.clone().map(|k| ((Some(k), (k, Some(1))), 1)))?,
    };
    let expected = Batch::from_updates(keys.flat_map(|k| {
        [((Some(k), vec![1, 1, k * k]), -1), ((Some(k), vec![2, 2, k * k + 1]), 1)]
    }))?;
    let mut reads = Vec::new();
    // A partially consumed metadata group can span the next pin boundary.
    // Refilling its free slots should match a single group of all keys.
    for entries in [1, 16, 64] {
        // Two aligned 4 KiB windows fit at a time. The full request spans many.
        let cache = Arc::new(BlockCache::new(32 * 1024, 64));
        let object =
            ObjectBatch::open_with_cache(store.clone(), root.clone(), "waves", cache).await?;
        let prior = TraceSnapshot::empty().append_runs_validated(vec![Run::Object(object)], 1)?;
        let before = store.reads.load(Ordering::SeqCst);
        let output = aggregate()
            .evaluate(&input, &prior, Limits { resident_entries: entries, ..Limits::default() })
            .await?;
        assert_eq!(output.batch, expected);
        reads.push(store.reads.load(Ordering::SeqCst) - before);
    }
    assert!(reads[2] > 1 && reads[2] + 1 < reads[0], "{reads:?}");
    assert_eq!(reads[1], reads[2], "{reads:?}");
    Ok(())
}
