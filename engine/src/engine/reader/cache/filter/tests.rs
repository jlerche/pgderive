use super::{Bloom, Filters};
use crate::engine::{
    Batch,
    dataflow::{Arrangement, Statistics, TimedBatch},
    execution::Limits,
    reader::{BlockCache, ObjectBatch, cache::range::Mode},
    tests::store::Store,
};
use anyhow::{Context as _, Result};
use num_bigint::BigInt;
use std::{
    sync::{Arc, atomic::Ordering},
    time::Instant,
};

fn digest<T: serde::Serialize + 'static>(
    schema: &str,
    hash: &str,
    (first, last): (&T, &T),
    rows: usize,
    max_weight: u64,
) -> Result<super::Identity> {
    Ok(super::scoped::<T>(schema, super::fingerprint(hash, first, last, rows, max_weight)?))
}
fn value(key: i64, count: i64) -> String {
    format!("{count}:{}", format!("{key:016x}").repeat(16))
}
fn operator() -> Statistics<i64, i64, String> {
    Statistics::with_measure(
        1,
        |_, v: &i64| Ok(vec![BigInt::from(*v)]),
        |v: &String| {
            Ok(vec![BigInt::from(v.split(':').next().context("missing count")?.parse::<i64>()?)])
        },
        |k, v| Ok(Some(value(*k, i64::try_from(v[0].clone())?))),
    )
}
async fn sparse(rows: i64, filtered: bool) -> Result<Vec<serde_json::Value>> {
    let store = Arc::new(Store::unpaced());
    let mut cache = BlockCache::new(16 * 1024 * 1024, 64);
    if !filtered {
        cache.filters = Arc::new(Filters::new(0, 0));
    }
    let cache = Arc::new(cache);
    let writer =
        Arrangement::new(store.clone(), "wide-sparse".into(), 4096)?.with_cache(cache.clone());
    let base = Batch::from_updates((0..rows).map(|key| ((key, value(key, 0)), 1)))?;
    let mut trace = writer.empty().append_runs_validated(writer.upload_flush(&base).await?, 1)?;
    let mut values = vec![0_i64; usize::try_from(rows)?];
    for time in 1..=16_i64 {
        let mut changes = Vec::new();
        for n in 0..1024_i64 {
            let key = (n * 8191 + time * 127) % rows;
            let count = &mut values[usize::try_from(key)?];
            changes.extend([((key, value(key, *count)), -1), ((key, value(key, *count + 1)), 1)]);
            *count += 1;
        }
        trace = trace.append_runs_validated(
            writer.upload_flush(&Batch::from_updates(changes)?).await?,
            u64::try_from(time + 1)?,
        )?;
    }
    let keys = (0..256_i64).map(|n| (n * 9973 + 13) % rows).collect::<Vec<_>>();
    let input = TimedBatch {
        time: trace.time() + 1,
        batch: Batch::from_updates(keys.iter().map(|k| ((*k, 1_i64), 1)))?,
    };
    let expected = Batch::from_updates(
        keys.iter()
            .map(|k| {
                let v = values[usize::try_from(*k)?];
                Ok([((*k, value(*k, v)), -1), ((*k, value(*k, v + 1)), 1)])
            })
            .collect::<Result<Vec<_>>>()?
            .into_iter()
            .flatten(),
    )?;
    let operator = operator();
    let mut report = Vec::new();
    for iteration in 0..4 {
        let before = cache.stats()?;
        let reads = store.reads.load(Ordering::SeqCst);
        let bytes = store.range_bytes.load(Ordering::SeqCst);
        let puts = store.puts.load(Ordering::SeqCst);
        let started = Instant::now();
        let output = operator.evaluate(&input, &trace, Limits::default()).await?;
        let ns = started.elapsed().as_nanos();
        assert_eq!(output.batch, expected);
        assert_eq!(store.puts.load(Ordering::SeqCst), puts);
        let after = cache.stats()?;
        report.push(serde_json::json!({"rows":rows,"filtered":filtered,"iteration":iteration,"ns":ns,
            "decoded_bytes":after.decoded_bytes-before.decoded_bytes,"decoded_rows":after.decoded_rows-before.decoded_rows,
            "reads":store.reads.load(Ordering::SeqCst)-reads,"read_bytes":store.range_bytes.load(Ordering::SeqCst)-bytes,
            "filter_rejections":after.filter_rejections-before.filter_rejections,"filter_bytes":after.filter_bytes}));
    }
    Ok(report)
}
#[tokio::test]
#[ignore = "explicit paired sparse point-probe growth measurement"]
async fn sparse_statistics_growth() -> Result<()> {
    for rows in [2000, 32_000, 128_000, 262_144] {
        for filtered in [false, true] {
            for report in sparse(rows, filtered).await? {
                println!("{report}");
            }
        }
    }
    Ok(())
}
#[test]
fn bloom_has_no_false_negatives_with_collisions_and_duplicate_keys() -> Result<()> {
    let rows = (0..1000_i64).map(|k| ((k, k), 1)).collect::<Vec<_>>();
    let mut bloom = Bloom::new(&rows)?;
    for key in 0..1000_i64 {
        assert!(bloom.contains(Bloom::hash(&key))?);
    }
    assert!(
        (1000_i64..2000).filter(|k| bloom.contains(Bloom::hash(k)).unwrap_or(true)).count() < 100
    );
    assert_eq!(bloom.bits.len(), 10_000_usize.div_ceil(64));
    let mut positives = 0;
    for key in 1000_i64..101_000 {
        positives += usize::from(bloom.contains(Bloom::hash(&key))?);
    }
    assert!(positives < 1000, "{positives} false positives in 100,000 absent keys");
    bloom.bits.fill(u64::MAX);
    for key in 0..2000_i64 {
        assert!(bloom.contains(Bloom::hash(&key))?);
    }
    Ok(())
}

#[tokio::test]
async fn exclusions_survive_page_eviction_without_changing_weighted_identity() -> Result<()> {
    let store = Arc::new(Store::unpaced());
    let cache = Arc::new(BlockCache::new(64 * 1024, 1));
    let batch =
        Batch::from_updates([((2_i64, 0_i64), 1), ((4, -1), 2), ((4, 9), -3), ((20, 0), 1)])?;
    let root = ObjectBatch::write(store.clone(), &batch, "weighted", 1000).await?;
    let object =
        ObjectBatch::<i64, i64>::open_with_cache(store.clone(), root, "weighted", cache.clone())
            .await?;
    object.read(0).await?;
    cache.insert("other", "eviction".into(), Arc::new(vec![((100_i64, 0_i64), 1)]), 16)?;
    let reads = store.reads.load(Ordering::SeqCst);
    assert_eq!(object.tuple_weight(&(3, 0)).await?, 0);
    assert_eq!(store.reads.load(Ordering::SeqCst), reads);
    assert!(cache.stats()?.filter_rejections > 0);
    assert_eq!(object.tuple_weight(&(4, -1)).await?, 2);
    assert_eq!(object.tuple_weight(&(4, 9)).await?, -3);
    assert_eq!(object.tuple_weight(&(4, 999)).await?, 0);
    let trace = Arrangement::new(store, "weighted".into(), 1000)?.empty().append_runs_validated(
        vec![
            crate::engine::trace::Run::Object(object.clone()),
            crate::engine::trace::Run::Object(object),
        ],
        1,
    )?;
    let mut cursor = trace.key_cursor(&4).await?;
    assert_eq!(cursor.current(), Some((&4, &-1, 4)));
    cursor.advance().await?;
    assert_eq!(cursor.current(), Some((&4, &9, -6)));
    cursor.advance().await?;
    assert!(cursor.current().is_none());
    Ok(())
}
#[tokio::test]
async fn generated_filters_keep_decoded_pages_out_of_uploads() -> Result<()> {
    let store = Arc::new(Store::unpaced());
    let cache = Arc::new(BlockCache::new(8192, 1));
    let staged = BlockCache::output(cache.clone());
    let rows = Batch::from_updates((0..6_i64).map(|i| ((i * 10, i), -2)))?;
    let mut object =
        ObjectBatch::write_resident(store.clone(), &rows, "staged", (None, 2), staged.clone())
            .await?;
    assert_eq!(staged.stats()?.entries, 0);
    assert_eq!(object.read(0).await?.len(), 2);
    assert_eq!(staged.stats()?.entries, 0);
    assert_eq!(staged.stats()?.filter_entries, 3);
    assert_eq!(cache.stats()?.filter_entries, 0);
    staged.promote()?;
    object.share_cache(cache.clone());
    let reads = store.reads.load(Ordering::SeqCst);
    for key in [25, 45] {
        assert_eq!(object.tuple_weight(&(key, 0)).await?, 0);
    }
    assert_eq!(store.reads.load(Ordering::SeqCst), reads);
    assert_eq!(cache.stats()?.filter_rejections, 2);
    assert_eq!(object.tuple_weight(&(50, 5)).await?, -2);
    Ok(())
}

#[tokio::test]
async fn rejected_page_metadata_cannot_seed_or_reuse_an_exclusion() -> Result<()> {
    let store = Arc::new(Store::unpaced());
    let cache = Arc::new(BlockCache::new(64 * 1024, 1));
    let batch = Batch::from_updates([((2_i64, 0_i64), 1), ((20, 0), 1)])?;
    let root = ObjectBatch::write(store.clone(), &batch, "metadata", 1000).await?;
    let mut object =
        ObjectBatch::<i64, i64>::open_with_cache(store, root, "metadata", cache.clone()).await?;
    object.test_block_mut(0)?.rows += 1;
    assert!(object.tuple_weight(&(3, 0)).await.is_err());
    assert_eq!(cache.stats()?.filter_entries, 0);
    object.test_block_mut(0)?.rows -= 1;
    object.read(0).await?;
    assert_eq!(object.tuple_weight(&(3, 0)).await?, 0);
    object.test_block_mut(0)?.rows += 1;
    assert!(object.tuple_weight(&(3, 0)).await.is_err());
    Ok(())
}
#[test]
fn filter_cache_budgets_evict_safely() -> Result<()> {
    let cache = BlockCache::new(4096, 1);
    for key in 0..100_i64 {
        cache.insert("s", key.to_string(), Arc::new(vec![((key, ()), 1)]), 16)?;
        let stats = cache.stats()?;
        assert!(stats.filter_bytes <= 1024 && stats.filter_entries <= 16);
    }
    assert!(cache.filters.enabled());
    assert!(!BlockCache::new(0, 1).filters.enabled());
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn cold_source_validation_overlaps_pages_without_extra_gets() -> Result<()> {
    let mut store = Store::unpaced();
    store.read_delay = std::time::Duration::from_millis(20);
    let store = Arc::new(store);
    let batch = Batch::from_updates((0..64_i64).map(|key| ((key, key), key % 7 - 3)))?;
    let reference = ObjectBatch::write(store.clone(), &batch, "concurrent-weights", 1).await?;
    let object =
        ObjectBatch::<i64, i64>::open(store.clone(), reference, "concurrent-weights").await?;
    let cache = object.cache.clone();
    let delta = Batch::from_updates((0..64_i64).step_by(2).map(|key| ((key, key), 1)))?;
    let trace = crate::engine::trace::TraceSnapshot::empty()
        .append_runs_validated(vec![crate::engine::trace::Run::Object(object)], 1)?;
    let before = store.reads.load(Ordering::SeqCst);
    let cache_before = cache.stats()?;
    store.read_peak.store(0, Ordering::SeqCst);
    trace
        .validate_bag_delta(&Batch::from_updates(delta.iter().map(|(tuple, _)| (*tuple, 4)))?)
        .await?;
    let after = cache.stats()?;
    let expected = delta.iter().filter(|(tuple, _)| batch.weight(tuple) != 0).count();
    assert_eq!(
        after.foreground_io.gets - cache_before.foreground_io.gets,
        u64::try_from(expected)?
    );
    assert_eq!(
        store.reads.load(Ordering::SeqCst) - before,
        expected + usize::try_from(after.index_reads - cache_before.index_reads)?
    );

    assert!(store.read_peak.load(Ordering::SeqCst) > 1);
    assert!(store.read_peak.load(Ordering::SeqCst) <= crate::engine::reader::READ_CONCURRENCY);
    Ok(())
}
#[tokio::test(start_paused = true)]
async fn cold_statistics_overlap_keys_without_extra_gets() -> Result<()> {
    for entries in [1, 4096] {
        let mut store = Store::unpaced();
        store.read_delay = std::time::Duration::from_millis(20);
        let store = Arc::new(store);
        let cache = Arc::new(BlockCache::new(16 * 1024 * 1024, 256));
        let mut trace = crate::engine::trace::TraceSnapshot::empty();
        for key in 0..16_i64 {
            let reference = ObjectBatch::write(
                store.clone(),
                &Batch::from_updates([((key, value(key, 0)), 1)])?,
                "cold-statistics",
                1,
            )
            .await?;
            let data = ObjectBatch::open_with_cache(
                store.clone(),
                reference,
                "cold-statistics",
                cache.clone(),
            )
            .await?;
            trace = trace.append_validated(
                crate::engine::trace::Run::Object(data),
                u64::try_from(key + 1)?,
            )?;
        }
        let input = TimedBatch {
            time: trace.time() + 1,
            batch: Batch::from_updates((0..16_i64).map(|key| ((key, 1_i64), 1)))?,
        };
        let before = store.reads.load(Ordering::SeqCst);
        store.read_peak.store(0, Ordering::SeqCst);
        let started = tokio::time::Instant::now();
        let output = operator()
            .evaluate(&input, &trace, Limits { resident_entries: entries, ..Limits::default() })
            .await?;
        assert_eq!(
            output.batch,
            Batch::from_updates(
                (0..16_i64).flat_map(|key| [((key, value(key, 0)), -1), ((key, value(key, 1)), 1)])
            )?
        );
        assert_eq!(store.reads.load(Ordering::SeqCst) - before, 16);
        let peak = store.read_peak.load(Ordering::SeqCst);
        assert!(peak <= crate::engine::reader::READ_CONCURRENCY);
        if entries == 1 {
            assert_eq!(peak, 1);
            assert!(started.elapsed() >= std::time::Duration::from_millis(320));
        } else {
            assert!(peak > 1);
            assert!(started.elapsed() < std::time::Duration::from_millis(160));
        }
    }
    Ok(())
}

#[tokio::test]
async fn cancelled_statistics_never_prefetch_unreadable_prior() -> Result<()> {
    let store = Arc::new(Store::unpaced());
    let root = ObjectBatch::write(
        store.clone(),
        &Batch::from_updates([((0_i64, value(0, 0)), 1)])?,
        "cancelled",
        1,
    )
    .await?;
    let data = ObjectBatch::<i64, String>::open_with_cache(
        store.clone(),
        root,
        "cancelled",
        Arc::new(BlockCache::new(16 * 1024 * 1024, 256)),
    )
    .await?;
    crate::engine::tests::store::corrupt_block(store.as_ref(), &data, 0).await?;
    let trace = crate::engine::trace::TraceSnapshot::empty()
        .append_runs_validated(vec![crate::engine::trace::Run::Object(data)], 1)?;
    let input = TimedBatch {
        time: 2,
        batch: Batch::from_updates([((0, 1_i64), 2), ((0, 2), -1), ((1, 1), 1), ((2, 1), 1)])?,
    };
    let reads = store.reads.load(Ordering::SeqCst);
    let output = operator().evaluate(&input, &trace, Limits::default()).await?;
    assert_eq!(output.batch, Batch::from_updates([((1, value(1, 1)), 1), ((2, value(2, 1)), 1)])?);
    assert_eq!(store.reads.load(Ordering::SeqCst), reads);
    Ok(())
}
#[tokio::test(start_paused = true)]
async fn failed_and_cancelled_prefetch_preserve_heads_and_retry() -> Result<()> {
    use crate::engine::trace::{Run, TraceSnapshot};
    use object_store::{ObjectStoreExt as _, path::Path};
    let mut store = Store::unpaced();
    store.read_delay = std::time::Duration::from_millis(20);
    let store = Arc::new(store);
    let cache = Arc::new(BlockCache::new(16 * 1024 * 1024, 256));
    let mut objects = Vec::new();
    for key in [7_i64, 9, 10] {
        let root = ObjectBatch::write(
            store.clone(),
            &Batch::from_updates([((key, key), 2)])?,
            "prefetch-retry",
            1,
        )
        .await?;
        objects.push(
            ObjectBatch::<i64, i64>::open_with_cache(
                store.clone(),
                root,
                "prefetch-retry",
                cache.clone(),
            )
            .await?,
        );
    }
    let trace = TraceSnapshot::empty().append_runs_validated(
        vec![
            Run::Object(objects[0].clone()),
            Run::Object(objects[0].clone()),
            Run::Object(objects[1].clone()),
            Run::Object(objects[2].clone()),
        ],
        1,
    )?;
    let mut probes = trace.probes();
    assert_eq!(probes.cursor(&7).await?.current(), Some((&7, &7, 4)));
    let path = Path::from(objects[1].block_range(0).await?.context("missing retry page")?.0);
    let bytes = store.get(&path).await?.bytes().await?;
    store.delete(&path).await?;
    assert!(probes.prefetch(&[&9, &10]).await.is_err());
    assert_eq!(probes.cursor(&7).await?.current(), Some((&7, &7, 4)));
    store.put(&path, bytes.into()).await?;
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(5), probes.prefetch(&[&9, &10]))
            .await
            .is_err()
    );
    assert_eq!(probes.cursor(&7).await?.current(), Some((&7, &7, 4)));
    let _read_ahead = probes.prefetch(&[&9, &10]).await?;
    assert_eq!(probes.cursor(&9).await?.current(), Some((&9, &9, 2)));
    assert_eq!(store.read_active.load(Ordering::SeqCst), 0);
    Ok(())
}

#[test]
fn clock_eviction_work_is_amortized_and_replacements_remain_bounded() -> Result<()> {
    let filters = Filters::new(16 * 1024 * 1024, 256);
    let id = |key: i64| digest("clock", &key.to_string(), (&(key, key), &(key, key)), 1, 1);
    for key in 0..4096_i64 {
        filters.remember("clock", &key.to_string(), &[((key, key), 1)])?;
        assert!(filters.contains(&id(key)?, &key)?);
    }
    assert_eq!(filters.stats()?.1, 4096);
    for key in 4096..4608_i64 {
        filters.remember("clock", &key.to_string(), &[((key, key), 1)])?;
    }
    let (bytes, entries, _, steps) = filters.stats()?;
    assert!(bytes <= 4 * 1024 * 1024);
    assert_eq!(entries, 4096);
    assert!((512..=4608).contains(&steps));
    for key in 4096..4608_i64 {
        let identity = id(key)?;
        filters.insert_shared(identity, Arc::new(Bloom::new(&[((key, key), 1)])?))?;
    }
    assert_eq!(filters.stats()?.1, 4096);
    Ok(())
}

#[test]
fn promotion_preserves_admission_order_across_duplicate_pages() -> Result<()> {
    let staged = Filters::new(64 * 1024, 1);
    let mut parent = Filters::new(64 * 1024, 1);
    parent.entries = 2;
    let id = |key| (std::any::TypeId::of::<i64>(), [key; 32]);
    for key in [3, 1, 3, 2] {
        staged.insert_shared(id(key), Arc::new(Bloom::new(&[((key, ()), 1)])?))?;
    }
    staged.promote(&parent)?;
    assert_eq!(staged.stats()?.1, 0);
    let state = parent.state.lock().map_err(|_| anyhow::anyhow!("poisoned"))?;
    assert!(state.entries.keys().copied().eq([id(1), id(2)]));
    assert_eq!(state.entries.len(), 2);
    drop(state);
    Ok(())
}

mod growth;

#[tokio::test]
async fn held_probe_heads_reference_synopses_before_clock_pressure() -> Result<()> {
    let store = Arc::new(Store::unpaced());
    let mut cache = BlockCache::new(64 * 1024, 1);
    cache.filters = Arc::new(Filters {
        capacity: None,
        bytes: 64 * 1024,
        entries: 2,
        state: std::sync::Mutex::default(),
    });
    let cache = Arc::new(cache);
    let input = Batch::from_updates([((2_i64, 0_i64), 1), ((4, 0), 1)])?;
    let reference = ObjectBatch::write(store.clone(), &input, "a-held", 4096).await?;
    let object =
        ObjectBatch::<i64, i64>::open_with_cache(store, reference, "a-held", cache.clone()).await?;
    let leaf = object.leaf(0).await?;
    let encoded = serde_json::to_vec(&leaf)?;
    let held = super::identity("a-held", &leaf)?;
    assert!(leaf.fingerprint.get().is_some());
    assert_ne!(held, super::identity("other", &leaf)?);
    assert_eq!(encoded, serde_json::to_vec(&leaf)?);
    let trace = crate::engine::trace::TraceSnapshot::empty()
        .append_runs_validated(vec![crate::engine::trace::Run::Object(object)], 1)?;
    let mut probes = trace.probes();
    assert_eq!(probes.cursor(&2).await?.current(), Some((&2, &0, 1)));
    cache.insert("z-cold", "cold".into(), Arc::new(vec![((100_i64, 0_i64), 1)]), 16)?;
    let _prepared = probes.prepare_key(3, 128 * 1024).await?;
    cache.insert("zz-pressure", "pressure".into(), Arc::new(vec![((200_i64, 0_i64), 1)]), 16)?;
    let state = cache.filters.state.lock().map_err(|_| anyhow::anyhow!("filter lock poisoned"))?;
    assert!(state.entries.contains_key(&held));
    assert!(!state.entries.contains_key(&digest(
        "z-cold",
        "cold",
        (&(100_i64, 0_i64), &(100, 0)),
        1,
        1
    )?));
    assert_eq!(state.rejected, 1);
    drop(state);
    Ok(())
}

#[test]
fn exclusion_digest_binds_even_wide_tuple_fences() -> Result<()> {
    for text in ["quoted\"\nλ".to_owned(), "x".repeat(4 * 1024 * 1024)] {
        let rows = vec![((7_i64, text), -3_i64)];
        let filters = Filters::new(4096, 1);
        filters.remember("a", "bc", &rows)?;
        let row = &rows[0].0;
        assert!(filters.verified(&digest("a", "bc", (row, row), 1, 3)?)?);
        assert!(!filters.verified(&digest("ab", "c", (row, row), 1, 3)?)?);
        assert!(!filters.verified(&digest("a", "bc", (row, row), 1, 2)?)?);
        assert!(!filters.verified(&digest("a", "bc", (row, &(8, String::new())), 1, 3)?)?);
    }
    Ok(())
}

#[tokio::test]
async fn verified_point_head_reuses_bytes_and_preserves_spanning_values() -> Result<()> {
    use crate::engine::trace::{Run, TraceSnapshot};
    let store = Arc::new(Store::unpaced());
    let cache = Arc::new(BlockCache::new(64 * 1024, 1));
    let batch = Batch::from_updates(
        (0..66_i64).map(|n| (((n / 3) * 2, n), if n % 2 == 0 { 2 } else { -3 })),
    )?;
    let object =
        ObjectBatch::write_resident(store, &batch, "spans", (None, 64), cache.clone()).await?;
    // Start with a fully decoded second page. Crossing the boundary
    // must reuse it without decoding the first page again.
    object.read(1).await?;
    let block = object.leaf(0).await?.block;
    assert!(cache.peek::<i64, i64>("spans", &block.hash)?.is_none());
    {
        let mut state =
            cache.filters.state.lock().map_err(|_| anyhow::anyhow!("filter lock poisoned"))?;
        // Force every absent key through the same verified-page search.
        for entry in state.entries.values_mut() {
            Arc::make_mut(&mut entry.bloom).bits.fill(u64::MAX);
        }
    }
    let mut corrupt = object.clone();
    corrupt.test_block_mut(0)?.max_weight += 1;
    let trace = TraceSnapshot::empty().append_runs_validated(vec![Run::Object(corrupt)], 1)?;
    assert!(trace.key_cursor(&2).await.is_err());
    let trace = TraceSnapshot::empty().append_runs_validated(vec![Run::Object(object)], 1)?;
    let mut probes = trace.probes();
    let before = cache.stats()?;
    assert!(probes.cursor(&3).await?.current().is_none());
    let loaded = cache.stats()?;
    assert!(loaded.decoded_bytes > before.decoded_bytes);
    assert!(loaded.live_bytes > before.live_bytes);
    assert!(loaded.pins >= before.pins + 2);
    assert!((1..64).contains(&(loaded.decoded_rows - before.decoded_rows)));
    for key in [20, 2, 42] {
        let mut cursor = probes.cursor(&key).await?;
        for n in key / 2 * 3..key / 2 * 3 + 3 {
            assert_eq!(cursor.current(), Some((&key, &n, if n % 2 == 0 { 2 } else { -3 })));
            cursor.advance().await?;
        }
        assert!(cursor.current().is_none());
    }
    assert_eq!(cache.stats()?.decoded_bytes, loaded.decoded_bytes);
    drop(probes);
    let released = cache.stats()?;
    assert_eq!(released.live_bytes, before.live_bytes);
    assert_eq!(released.pins, before.pins);
    Ok(())
}

#[tokio::test]
async fn indexed_lookup_rejects_an_oversized_pin() -> Result<()> {
    use crate::engine::trace::{Run, TraceSnapshot};
    let pool = crate::engine::capacity::Pool::new(1024, 1024)?;
    let cache = Arc::new(
        BlockCache::new(8192, 1)
            .with_capacity(Some((pool.tenant("small"), pool.tenant("small"))))?,
    );
    let batch = Batch::from_updates((0..128_i64).map(|n| ((n, n), 1)))?;
    let object = ObjectBatch::write_resident(
        Arc::new(Store::unpaced()),
        &batch,
        "small",
        (None, 128),
        cache.clone(),
    )
    .await?;
    assert_eq!(cache.stats()?.filter_entries, 1);
    let trace = TraceSnapshot::empty().append_runs_validated(vec![Run::Object(object)], 1)?;
    let error = trace.key_cursor(&47).await.err().context("expected oversized index")?;
    assert!(error.is::<crate::engine::execution::CapacityExceeded>());
    assert!(cache.stats()?.decoded_rows < 128);
    assert_eq!(cache.stats()?.live_bytes, 0);
    Ok(())
}

#[tokio::test]
async fn full_reads_reject_uncredited_pins() -> Result<()> {
    let pool = crate::engine::capacity::Pool::new(1024, 1024)?;
    let cache = Arc::new(
        BlockCache::new(8192, 1)
            .with_capacity(Some((pool.tenant("small"), pool.tenant("small"))))?,
    );
    let batch = Batch::from_updates((0..128_i64).map(|n| ((n, n), 1)))?;
    let mut object = ObjectBatch::write_resident(
        Arc::new(Store::unpaced()),
        &batch,
        "small",
        (None, 128),
        cache.clone(),
    )
    .await?;
    for reader in [BlockCache::scan(cache.clone()), BlockCache::output(cache.clone()), cache] {
        object.share_cache(reader.clone());
        let error = object.read(0).await.err().context("expected oversized page")?;
        assert!(error.is::<crate::engine::execution::CapacityExceeded>());
        assert_eq!(reader.stats()?.entries, 0);
        assert_eq!(reader.stats()?.live_bytes, 0);
    }
    Ok(())
}

#[tokio::test]
async fn compact_hits_validate_metadata_after_filter_eviction() -> Result<()> {
    use crate::engine::reader::object::Page;
    let store = Arc::new(Store::unpaced());
    let cache = Arc::new(BlockCache::new(64 * 1024, 1));
    let rows = [((2_i64, 4_i64), -2), ((2, 9), 3), ((5, 7), 1)];
    let root =
        ObjectBatch::write(store.clone(), &Batch::from_updates(rows)?, "compact", 64).await?;
    let mut object =
        ObjectBatch::<i64, i64>::open_with_cache(store.clone(), root, "compact", cache.clone())
            .await?;
    let leaf = object.leaf(0).await?;
    assert!(matches!(object.load(&leaf, Mode::Point).await?, Page::Full(_)));
    let before = cache.stats()?;
    assert_eq!(before.filter_entries, 1);
    cache.filters.reclaim();
    let reads = store.reads.load(Ordering::SeqCst);
    assert!(matches!(object.load(&leaf, Mode::Point).await?, Page::Indexed(_)));
    assert_eq!(object.read(0).await?.as_slice(), rows);
    let after = cache.stats()?;
    assert_eq!(after.hits, before.hits + 2);
    assert_eq!(after.decoded_bytes, before.decoded_bytes);
    assert_eq!(after.decoded_rows, before.decoded_rows + 3);
    assert_eq!(after.pins, 0);
    object.test_block_mut(0)?.max_weight += 1;
    assert!(object.load(&object.leaf(0).await?, Mode::Point).await.is_err());
    assert!(object.read(0).await.is_err());
    assert_eq!(store.reads.load(Ordering::SeqCst), reads);
    Ok(())
}

#[tokio::test]
async fn rejected_compact_admission_charges_only_the_returned_rows() -> Result<()> {
    let store = Arc::new(Store::unpaced());
    let batch = Batch::from_updates((0..128_i64).map(|n| ((n, n), 1)))?;
    let root = ObjectBatch::write(store.clone(), &batch, "one", 128).await?;
    let measure = Arc::new(BlockCache::new(0, 0));
    let mut object =
        ObjectBatch::<i64, i64>::open_with_cache(store, root, "one", measure.clone()).await?;
    let rows = object.read(0).await?;
    let charge = measure.stats()?.live_bytes;
    let pool = crate::engine::capacity::Pool::new(charge, charge)?;
    let cache = Arc::new(
        BlockCache::new(1024, 1).with_capacity(Some((pool.tenant("one"), pool.tenant("one"))))?,
    );
    object.share_cache(cache.clone());
    let leaf = object.leaf(0).await?;
    let page = object.load(&leaf, Mode::Point).await?;
    assert_eq!(cache.stats()?.entries, 0);
    assert_eq!(cache.stats()?.live_bytes, charge);
    assert!(matches!(page, crate::engine::reader::object::Page::Full(hit) if hit == rows));
    Ok(())
}
