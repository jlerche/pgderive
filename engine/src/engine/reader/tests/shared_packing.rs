//! Shared payload addressing preserves independent integrity and bounded output.
use super::*;
use crate::engine::{
    Batch,
    tests::store::{Store, corrupt_block},
};
use anyhow::{Context as _, Result};
use futures_util::{StreamExt as _, TryStreamExt as _, stream};
use object_store::ObjectStore as _;
use std::sync::{Arc, atomic::Ordering};

#[tokio::test(flavor = "current_thread")]
async fn shared_pack_damage_is_confined_to_the_authenticated_arrangement_range() -> Result<()> {
    let store = Arc::new(Store::unpaced());
    let batches =
        [Batch::from_updates([((1_i64, 2_i64), -3)])?, Batch::from_updates([((7, 8), 4)])?];
    let roots =
        packing::scope(store.clone(), None, 2, async {
            stream::iter(batches.iter().enumerate().map(|(index, batch)| {
            let store = store.clone();
            async move { ObjectBatch::write(store, batch, &format!("schema-{index}"), 16).await }
        })).buffered(2).collect::<Vec<_>>().await.into_iter().collect::<Result<Vec<_>>>()
        })
        .await?;
    assert_eq!(store.puts.load(Ordering::SeqCst), 3);
    let first = ObjectBatch::<i64, i64>::open(store.clone(), roots[0].clone(), "schema-0").await?;
    let second = ObjectBatch::<i64, i64>::open(store.clone(), roots[1].clone(), "schema-1").await?;
    let first_range = first.block_range(0).await?.context("missing first range")?;
    let second_range = second.block_range(0).await?.context("missing second range")?;
    assert_eq!(first_range.0, second_range.0);
    assert!(first_range.1.end <= second_range.1.start);
    corrupt_block(store.as_ref(), &first, 0).await?;
    assert!(first.cursor().await.is_err());
    assert_eq!(second.cursor().await?.current(), Some((&7, &8, 4)));
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn shared_large_writers_split_payloads_without_losing_rows() -> Result<()> {
    let store = Arc::new(Store::unpaced());
    let batches = (0..2)
        .map(|side| {
            Batch::from_updates((0..10_000).map(|key| {
                let value = (0..16)
                    .map(|part| format::hash(format!("{side}-{key}-{part}").as_bytes()))
                    .collect::<String>();
                ((key, value), if key % 2 == 0 { 2 } else { -1 })
            }))
        })
        .collect::<Result<Vec<_>>>()?;
    let roots = packing::scope(store.clone(), None, 2, async {
        let work = batches.iter().map(|batch| {
            let store = store.clone();
            async move {
                ObjectBatch::write_stream(
                    store,
                    &mut batch.cursor().await?,
                    "large-shared",
                    WriteLimits::default(),
                )
                .await
            }
        });
        stream::iter(work)
            .buffered(2)
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<Result<Vec<_>>>()
    })
    .await?;
    for (batch, references) in batches.iter().zip(roots) {
        let mut actual = Vec::new();
        for reference in references {
            let object =
                ObjectBatch::<i32, String>::open(store.clone(), reference, "large-shared").await?;
            let mut cursor = object.cursor().await?;
            while let Some((key, value, weight)) = cursor.current() {
                actual.push(((*key, value.clone()), weight));
                cursor.advance().await?;
            }
        }
        assert_eq!(Batch::from_updates(actual)?, *batch);
    }
    let objects = store.list(None).try_collect::<Vec<_>>().await?;
    let packs = objects
        .iter()
        .filter(|object| object.location.as_ref().starts_with("pgderive/pack/"))
        .collect::<Vec<_>>();
    assert!(packs.len() > 2);
    let limit = u64::try_from(format::TARGET_OBJECT_BYTES)?;
    assert!(packs.iter().all(|object| object.size <= limit));
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn shared_upload_budget_exhaustion_survives_restart_without_more_requests() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let ledger = directory.path().join("class-a.json");
    let batch = Batch::from_updates([((1_i64, 2_i64), 1)])?;
    for attempt in 0..2 {
        let store = crate::storage::budgeted_test_store(ledger.clone(), 1)?;
        let objects: Arc<dyn object_store::ObjectStore> = store.clone();
        let result = packing::scope(objects.clone(), None, 2, async {
            let (left, right) = tokio::join!(
                ObjectBatch::write(objects.clone(), &batch, "budget-left", 16),
                ObjectBatch::write(objects.clone(), &batch, "budget-right", 16),
            );
            Ok((left?, right?))
        })
        .await;
        let error = result.err().context("expected shared upload budget exhaustion")?;
        assert!(crate::storage::operation_budget_exhausted(&error), "attempt {attempt}: {error:#}");
        let saved: serde_json::Value = serde_json::from_slice(&std::fs::read(&ledger)?)?;
        assert_eq!(saved["used"], 1);
        assert_eq!(saved["remaining"], 0);
        assert_eq!(saved["puts"], 1);
        assert_eq!(saved["listing_pages"], 0);
        let service = store.service_stats()?.context("missing request instrumentation")?;
        if attempt == 0 {
            assert!(service.foreground.write_requested_bytes > 0);
        } else {
            assert_eq!(service.foreground.write_requested_bytes, 0);
            assert_eq!(service.foreground.written_bytes, 0);
        }
        let retained = store.page("", None, 100).await;
        // Even inventory is blocked before a remote request can exceed capacity.
        let error = retained.err().context("expected blocked listing")?;
        assert!(crate::storage::operation_budget_exhausted(&error.into()));
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn shared_upload_warms_both_offsets_only_in_its_namespace() -> Result<()> {
    let store = Arc::new(Store::unpaced());
    let cache = Arc::new(BlockCache::new(64 * 1024, 1));
    let namespace = Some("pgderive/upload-v1/packed");
    let a = Batch::from_updates([((1_i64, 2_i64), -3)])?;
    let b = Batch::from_updates([((3_i64, 4_i64), 5)])?;
    let (left, right) = packing::scope(store.clone(), namespace, 2, async {
        tokio::try_join!(
            ObjectBatch::write_resident(store.clone(), &a, "left", (namespace, 1), cache.clone()),
            ObjectBatch::write_resident(store.clone(), &b, "right", (namespace, 1), cache.clone())
        )
    })
    .await?;
    let first = left.leaf(0).await?;
    let second = right.leaf(0).await?;
    assert_eq!(first.pack, second.pack);
    assert_eq!(first.block.length, second.block.offset);
    let mut foreign = first.pack.clone();
    foreign.path = format!("pgderive/upload-v1/other/pgderive/pack/{}", foreign.digest());
    assert!(cache.ranges.resident_block(&foreign, &first.block.range()?)?.is_none());
    cache.insert("pressure", "other".into(), Arc::new(vec![((0_i64, 0_i64), 1)]), 16)?;
    let reads = store.reads.load(Ordering::SeqCst);
    assert_eq!(left.read(0).await?, a.shared_entries());
    assert_eq!(right.read(0).await?, b.shared_entries());
    assert_eq!(store.reads.load(Ordering::SeqCst), reads);
    Ok(())
}

#[test]
fn upload_charges_follow_capacity_and_survive_partial_byte_clones() -> Result<()> {
    use crate::engine::capacity::Pool;
    let pool = Pool::new(32, 24)?;
    let alice = pool.tenant("a");
    let held =
        bytes::Bytes::from_owner(packing::Payload::fixture(Some(alice.clone()), &[1, 2], 16)?);
    let slice = held.slice(..1);
    drop(held);
    assert_eq!(pool.stats()?.used, 16);
    assert!(packing::Payload::fixture(Some(alice.clone()), &[0; 9], 9).is_err());
    let second = packing::Payload::fixture(Some(pool.tenant("b")), &[0; 16], 16)?;
    assert!(packing::Payload::fixture(Some(alice.clone()), &[0; 1], 1).is_err());
    assert_eq!(pool.stats()?.peak, 32);
    drop((slice, second));
    let mut pack = packing::Payload::new(Some(alice));
    assert!(pack.try_append(&[0; 8])?);
    assert!(pack.try_append(&[1; 5])?);
    assert_eq!(pool.stats()?.used, 16);
    assert!(!pack.try_append(&[2; 4])?);
    assert_eq!(pack.len(), 13);
    drop(pack);
    assert_eq!(pool.stats()?.used, 0);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn shared_upload_pressure_or_cancellation_releases_sibling_charges() -> Result<()> {
    use crate::engine::capacity::Pool;
    for limit in [15, 16] {
        let store = Arc::new(Store::new(None));
        let remote: Arc<dyn object_store::ObjectStore> = store.clone();
        let pool = Pool::new(limit, limit)?;
        let make = || packing::Payload::fixture(Some(pool.tenant("a")), &[0; 4], 4);
        let upload = packing::scope(remote.clone(), None, 2, async {
            tokio::try_join!(packing::put(&remote, make()?), packing::put(&remote, make()?))
        });
        if limit == 15 {
            let (left, right) = upload.await?;
            assert_eq!((left.1, right.1), (0, 0));
            assert_eq!(store.puts.load(Ordering::SeqCst), 2);
            drop((left, right));
        } else {
            assert!(
                tokio::time::timeout(std::time::Duration::from_millis(1), upload).await.is_err()
            );
            assert_eq!(store.puts.load(Ordering::SeqCst), 1);
            assert_eq!(pool.stats()?.peak, 16);
        }
        // The in-memory store may retain successful PUT bodies.
        drop((remote, store));
        assert_eq!(pool.stats()?.used, 0);
    }
    Ok(())
}

#[tokio::test]
async fn oversized_upload_fails_before_data_or_empty_root_put() -> Result<()> {
    use crate::engine::{capacity::Pool, execution::CapacityExceeded};
    let store = Arc::new(Store::unpaced());
    let pool = Pool::new(1, 1)?;
    let mut cache = BlockCache::new(4096, 1);
    cache.upload = Some(pool.tenant("small"));
    let output = BlockCache::output(Arc::new(cache));
    for batch in [Batch::default(), Batch::from_updates([((1_i64, 2_i64), 1)])?] {
        let err = ObjectBatch::write_resident(
            store.clone(),
            &batch,
            "budget",
            (None, 16),
            output.clone(),
        )
        .await
        .err()
        .context("expected upload rejection")?;
        assert!(err.is::<CapacityExceeded>());
        assert_eq!(store.puts.load(Ordering::SeqCst), 0);
        assert_eq!(pool.stats()?.used, 0);
    }
    Ok(())
}

#[test]
fn required_growth_distinguishes_oversize_from_contention() -> Result<()> {
    use crate::engine::{capacity::Pool, execution::CapacityExceeded};
    for limit in [12, 24] {
        let pool = Pool::new(limit, limit)?;
        let frame = || packing::Payload::fixture(Some(pool.tenant("a")), &[0; 5], 5);
        let mut first = frame()?;
        let second = frame()?;
        // Ten bytes of inputs need a sixteen-byte replacement.
        assert!(!first.try_append(&second)?);
        let error = first.merge(second).err().context("expected pressure")?;
        assert_eq!(error.is::<CapacityExceeded>(), limit < 16);
        assert_eq!(first.len(), 5);
        assert_eq!(pool.stats()?.used, 5);
    }
    Ok(())
}

#[test]
fn compression_reserves_full_output_before_encoding() -> Result<()> {
    use crate::engine::{capacity::Pool, execution::CapacityExceeded};
    let input = [7; 16384];
    let bound = zstd::zstd_safe::compress_bound(input.len());
    let small = Pool::new(bound, bound - 1)?;
    let rejected = packing::Payload::new(Some(small.tenant("a"))).compress(&input);
    assert!(rejected.err().context("expected upload limit")?.is::<CapacityExceeded>());
    assert_eq!(small.stats()?.peak, 0);

    let pool = Pool::new(bound, bound)?;
    let writer = packing::Payload::new(Some(pool.tenant("a")));
    let frame = writer.compress(&input)?;
    assert_eq!(&*frame, zstd::bulk::compress(&input, 6)?);
    assert_eq!(pool.stats()?.used, bound);
    assert!(writer.compress(&input).is_err());
    drop(frame);
    assert_eq!(pool.stats()?.used, 0);
    Ok(())
}

#[tokio::test]
async fn relocation_skips_unfunded_copies_and_releases_partial_misses() -> Result<()> {
    use crate::engine::{capacity::Pool, reader::format::Pack};
    let pool = Pool::new(8192, 8192)?;
    let mut writer = packing::Payload::new(Some(pool.tenant("a")));
    let cache = BlockCache::new(64 * 1024, 16);
    let pack = Pack { path: "test".into(), bytes: 8192 };
    assert!(!writer.append_resident(&cache.ranges, &pack, &(0..8192))?);
    assert_eq!(pool.stats()?.peak, 0);
    cache.ranges.warm(&pack, &[1; 8192]).await?;
    assert!(writer.append_resident(&cache.ranges, &pack, &(0..8192))?);
    assert_eq!(pool.stats()?.used, 8192);
    assert_eq!(&*writer, &[1; 8192]);
    let before = cache.stats()?.scan_io.requested_bytes;
    assert!(!writer.append_resident(&cache.ranges, &pack, &(0..1))?);
    assert_eq!(cache.stats()?.scan_io.requested_bytes, before);
    drop(writer);
    assert_eq!(pool.stats()?.used, 0);
    let mut writer = packing::Payload::fixture(Some(pool.tenant("a")), &[7], 8192)?;
    // The pack has room across the cache boundary, but no scratch credit.
    assert!(writer.append_resident(&cache.ranges, &pack, &(4095..4097))?);
    assert_eq!(&*writer, &[7, 1, 1]);
    cache.invalidate_block(&pack, &(4096..8192))?;
    assert!(!writer.append_resident(&cache.ranges, &pack, &(4095..4097))?);
    assert_eq!(&*writer, &[7, 1, 1]);
    drop(writer);
    assert_eq!(pool.stats()?.used, 0);
    Ok(())
}
