use super::WriteLimits;
use crate::engine::{
    Batch,
    dataflow::Arrangement,
    reader::{BatchReader, BlockCache, ObjectBatch},
    trace::{Manifest, TraceSnapshot},
};
use anyhow::{Context as _, Result};
use object_store::{ObjectStore, ObjectStoreExt, memory::InMemory, path::Path};
use std::sync::Arc;

#[tokio::test]
async fn streamed_roots_preserve_full_identity_and_enforce_each_budget() -> Result<()> {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let schema = "i64-pair-v1";
    let batch = Batch::from_updates(
        (0..40).map(|value| ((value / 10, value), if value % 2 == 0 { 2 } else { -3 })),
    )?;
    let limits = WriteLimits {
        block_bytes: 128,
        block_rows: 3,
        index_bytes: 1024,
        index_blocks: 1,
        output_roots: 32,
    };
    let roots =
        ObjectBatch::write_stream(store.clone(), &mut batch.cursor().await?, schema, limits)
            .await?;
    assert!(roots.len() > 1);
    let mut actual = Vec::new();
    for root in &roots {
        assert!(store.head(&Path::from(root.path())).await?.size <= 1024);
        let object = ObjectBatch::<i64, i64>::open(store.clone(), root.clone(), schema).await?;
        assert_eq!(object.block_count(), 1);
        for block in &object.test_blocks().await? {
            assert!(block.length <= 128);
            assert!(block.rows <= 3);
        }
        let mut cursor = object.cursor().await?;
        while let Some((key, value, weight)) = cursor.current() {
            actual.push(((*key, *value), weight));
            cursor.advance().await?;
        }
    }
    assert_eq!(Batch::from_updates(actual)?, batch);
    let too_few = WriteLimits { output_roots: 1, ..limits };
    let resident = ObjectBatch::write_stream_resident(
        store.clone(),
        &mut batch.cursor().await?,
        schema,
        (None, limits),
        Arc::new(BlockCache::new(0, 0)),
    )
    .await?;
    assert!(resident.iter().map(ObjectBatch::reference).eq(&roots));
    let limited = ObjectBatch::write_stream_resident(
        store.clone(),
        &mut batch.cursor().await?,
        schema,
        (None, too_few),
        Arc::new(BlockCache::new(0, 0)),
    )
    .await;
    assert!(
        matches!(limited, Err(error) if error.is::<crate::engine::execution::CapacityExceeded>())
    );
    assert!(
        ObjectBatch::write_stream(store.clone(), &mut batch.cursor().await?, schema, too_few)
            .await
            .is_err()
    );
    let too_small = WriteLimits { block_bytes: 3, ..limits };
    assert!(
        ObjectBatch::write_stream(store.clone(), &mut batch.cursor().await?, schema, too_small)
            .await
            .is_err()
    );
    let no_fence = WriteLimits { index_bytes: 32, ..limits };
    assert!(
        ObjectBatch::write_stream(store, &mut batch.cursor().await?, schema, no_fence)
            .await
            .is_err()
    );
    Ok(())
}
#[tokio::test]
async fn full_trace_compaction_consolidates_before_physical_splitting() -> Result<()> {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let schema = "exact-i64-v1";
    let positive = Batch::from_updates([((1, 1), i64::MAX), ((1, 2), 1)])?;
    let negative = Batch::from_updates([((1, 1), -i64::MAX)])?;
    let a = ObjectBatch::write(store.clone(), &positive, schema, 1).await?;
    let b = ObjectBatch::write(store.clone(), &negative, schema, 1).await?;
    let prior = TraceSnapshot::<i64, i64>::reopen(
        store.clone(),
        Manifest {
            version: 2,
            time: 1,
            generation: 1,
            cohorts: vec![3],
            objects: vec![a.clone(), a, b],
        },
        schema,
        Arc::new(crate::engine::reader::BlockCache::new(0, 0)),
    )
    .await?;
    let pinned = prior.clone();
    let compacted = Arrangement::<i64, i64>::new(store, schema.into(), 1)?.compact(&prior).await?;
    assert_eq!(compacted.time(), 1);
    assert_eq!(compacted.generation(), 2);
    assert_eq!(
        compacted.materialize().await?,
        Batch::from_updates([((1, 1), i64::MAX), ((1, 2), 2)])?
    );
    assert_eq!(pinned.materialize().await?, compacted.materialize().await?);
    assert_eq!(compacted.run_count(), 1);
    Ok(())
}

#[tokio::test]
async fn reachability_preserves_shared_blocks_and_rejects_corrupt_roots() -> Result<()> {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let batch = Batch::from_updates([((1_i64, 2_i64), 3)])?;
    let a = ObjectBatch::write(store.clone(), &batch, "schema-a", 1).await?;
    let b = ObjectBatch::write(store.clone(), &batch, "schema-b", 1).await?;
    assert_ne!(a.path(), b.path());
    let children = a.dependencies(&store).await?;
    assert_eq!(children, b.dependencies(&store).await?);
    assert_eq!(children.len(), 1);
    store.delete(&Path::from(a.path())).await?;
    assert!(a.dependencies(&store).await.is_err());
    assert_eq!(b.dependencies(&store).await?, children);
    let path = Path::from(b.path());
    let mut bytes = store.get(&path).await?.bytes().await?.to_vec();
    bytes[0] ^= 1;
    store.put(&path, bytes.into()).await?;
    assert!(b.dependencies(&store).await.is_err());
    Ok(())
}

#[tokio::test]
async fn closed_namespace_deletes_cannot_hit_recreated_equal_content() -> Result<()> {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let batch = Batch::from_updates([((1_i64, 2_i64), 3)])?;
    let old = ObjectBatch::write_namespaced(
        store.clone(),
        &batch,
        "i64-pair-v1",
        ("pgderive/upload-v1/old-1", 1),
    )
    .await?;
    let new = ObjectBatch::write_namespaced(
        store.clone(),
        &batch,
        "i64-pair-v1",
        ("pgderive/upload-v1/new-2", 1),
    )
    .await?;
    assert_ne!(old.path(), new.path());
    let old_blocks = old.dependencies(&store).await?;
    let new_blocks = new.dependencies(&store).await?;
    assert_ne!(old_blocks, new_blocks);
    for path in old_blocks {
        store.delete(&Path::from(path)).await?;
    }
    store.delete(&Path::from(old.path())).await?;
    let object = ObjectBatch::<i64, i64>::open(store.clone(), new.clone(), "i64-pair-v1").await?;
    let mut cursor = object.cursor().await?;
    assert_eq!(cursor.current(), Some((&1, &2, 3)));
    cursor.advance().await?;
    assert!(cursor.current().is_none());
    assert_eq!(object.block_range(0).await?.map(|(path, _)| path), new_blocks.first().cloned());
    let roots = ObjectBatch::write_stream_namespaced(
        store.clone(),
        &mut batch.cursor().await?,
        "i64-pair-v1",
        ("pgderive/upload-v1/stream-3", WriteLimits::default()),
    )
    .await?;
    let streamed = ObjectBatch::<i64, i64>::open(store, roots[0].clone(), "i64-pair-v1").await?;
    assert_eq!(streamed.cursor().await?.current(), Some((&1, &2, 3)));
    Ok(())
}

#[tokio::test]
async fn borrowed_spans_share_decodes_preserve_restrictions_and_stream_objects() -> Result<()> {
    use crate::engine::reader::{BlockCache, Cursor};
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let batch = Batch::from_updates((0..12).map(|n| ((n / 4, n), 1)))?;
    let root = ObjectBatch::write(store.clone(), &batch, "span-v1", 3).await?;
    let cache = Arc::new(BlockCache::new(4096, 16));
    let object =
        ObjectBatch::<i64, i64>::open_with_cache(store.clone(), root, "span-v1", cache.clone())
            .await?;
    let first = object.cursor().await?;
    let second = object.cursor().await?;
    assert_eq!(first.current_span().as_ptr(), second.current_span().as_ptr());
    assert_eq!(cache.stats()?.pins, 2);
    let page = object.key_page(&1).await?.ok_or_else(|| anyhow::anyhow!("missing key"))?;
    let mut restricted = Cursor::object_key_page(
        Arc::new(object.clone()),
        &crate::engine::reader::KeyIdentity::new(&1)?,
        &page,
        None,
    )
    .await?
    .context("missing restricted page")?;
    assert!(restricted.current_span().iter().all(|row| row.0.0 == 1));
    restricted.advance_span().await?;
    assert_eq!(restricted.current_span(), &[((1, 6), 1), ((1, 7), 1)]);
    restricted.advance_span().await?;
    assert!(restricted.current().is_none());
    let roots = ObjectBatch::write_stream(
        store.clone(),
        &mut object.cursor().await?,
        "span-v1",
        WriteLimits::default(),
    )
    .await?;
    let restored = TraceSnapshot::<i64, i64>::reopen(
        store,
        Manifest { version: 2, time: 0, generation: 0, cohorts: vec![roots.len()], objects: roots },
        "span-v1",
        Arc::new(BlockCache::new(0, 0)),
    )
    .await?;
    assert_eq!(restored.materialize().await?, batch);
    Ok(())
}

#[tokio::test]
async fn shared_decode_rechecks_fences_and_failed_span_load_retains_position() -> Result<()> {
    use crate::engine::reader::BlockCache;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let batch = Batch::from_updates([((1_i64, 1_i64), 1), ((2, 2), 1)])?;
    let root = ObjectBatch::write(store.clone(), &batch, "span-errors-v1", 1).await?;
    let object = ObjectBatch::<i64, i64>::open_with_cache(
        store.clone(),
        root,
        "span-errors-v1",
        Arc::new(BlockCache::new(4096, 8)),
    )
    .await?;
    let mut cursor = object.cursor().await?;
    let mut wrong = object.clone();
    wrong.test_block_mut(0)?.rows += 1;
    assert!(wrong.cursor().await.is_err());
    let path = Path::from(
        object
            .block_range(1)
            .await?
            .map(|(path, _)| path)
            .ok_or_else(|| anyhow::anyhow!("missing block"))?,
    );
    let original = store.get(&path).await?.bytes().await?;
    // The first read may prefetch valid compressed bytes for the next page.
    // Force that target cold before injecting the storage failure.
    let leaf = object.leaf(1).await?;
    let block = &leaf.block;
    object.cache.ranges.invalidate(&leaf.pack, &(block.offset..block.offset + block.length))?;
    store.put(&path, b"bad".to_vec().into()).await?;
    assert!(cursor.advance_span().await.is_err());
    assert_eq!(cursor.current(), Some((&1, &1, 1)));
    store.put(&path, original.into()).await?;
    cursor.advance_span().await?;
    assert_eq!(cursor.current(), Some((&2, &2, 1)));
    Ok(())
}

#[tokio::test]
async fn merged_spans_stop_before_overlap_and_compaction_preserves_weights() -> Result<()> {
    use crate::engine::reader::{BatchCursor, BlockCache};
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let left = Batch::from_updates([((1_i64, 1_i64), 2), ((2, 2), 3), ((4, 4), -1)])?;
    let right = Batch::from_updates([((2_i64, 2_i64), -3), ((3, 3), 5), ((5, 5), 1)])?;
    let roots = vec![
        ObjectBatch::write(store.clone(), &left, "merge-span-v1", 3).await?,
        ObjectBatch::write(store.clone(), &right, "merge-span-v1", 3).await?,
    ];
    let prior = TraceSnapshot::<i64, i64>::reopen(
        store.clone(),
        Manifest { version: 2, time: 0, generation: 0, cohorts: vec![roots.len()], objects: roots },
        "merge-span-v1",
        Arc::new(BlockCache::new(4096, 8)),
    )
    .await?;
    let mut cursor = prior.cursor().await?;
    assert_eq!(cursor.current_span(), Some(&[((1, 1), 2)][..]));
    cursor.advance_span().await?;
    assert_eq!(cursor.current(), Some((&3, &3, 5)));
    assert_eq!(cursor.current_span(), Some(&[((3, 3), 5)][..]));
    let compacted =
        Arrangement::<i64, i64>::new(store, "merge-span-v1".into(), 3)?.compact(&prior).await?;
    assert_eq!(
        compacted.materialize().await?,
        Batch::from_updates([((1, 1), 2), ((3, 3), 5), ((4, 4), -1), ((5, 5), 1)])?
    );
    Ok(())
}

#[tokio::test]
async fn failed_merged_span_load_keeps_consolidated_position_for_retry() -> Result<()> {
    use crate::engine::reader::{BatchCursor, BlockCache};
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let batch = Batch::from_updates([((1_i64, 1_i64), 2), ((2, 2), 3)])?;
    let root = ObjectBatch::write(store.clone(), &batch, "span-retry-v1", 1).await?;
    let cache = Arc::new(BlockCache::new(4096, 8));
    let object = ObjectBatch::<i64, i64>::open_with_cache(
        store.clone(),
        root.clone(),
        "span-retry-v1",
        cache.clone(),
    )
    .await?;
    let path = Path::from(
        object
            .block_range(1)
            .await?
            .map(|(path, _)| path)
            .ok_or_else(|| anyhow::anyhow!("missing block"))?,
    );
    let prior = TraceSnapshot::<i64, i64>::reopen(
        store.clone(),
        Manifest { version: 2, time: 0, generation: 0, cohorts: vec![1], objects: vec![root] },
        "span-retry-v1",
        cache,
    )
    .await?;
    let mut cursor = prior.cursor().await?;
    assert_eq!(cursor.current_span(), Some(&[((1, 1), 2)][..]));
    let original = store.get(&path).await?.bytes().await?;
    // The first read may prefetch valid compressed bytes for the next page.
    // Force that target cold before injecting the storage failure.
    let leaf = object.leaf(1).await?;
    let block = &leaf.block;
    object.cache.ranges.invalidate(&leaf.pack, &(block.offset..block.offset + block.length))?;
    store.put(&path, b"bad".to_vec().into()).await?;
    assert!(cursor.advance_span().await.is_err());
    assert_eq!(cursor.current(), Some((&1, &1, 2)));
    assert_eq!(cursor.current_span(), Some(&[((1, 1), 2)][..]));
    store.put(&path, original.into()).await?;
    cursor.advance_span().await?;
    assert_eq!(cursor.current(), Some((&2, &2, 3)));
    Ok(())
}

#[tokio::test]
async fn writer_moves_pending_boundary_identity_and_validates_across_flushes() -> Result<()> {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mut writer =
        super::Writer::new(&store, "writer-boundaries", (None, WriteLimits::default()), None)?;
    writer.push(((0_i64, "first".to_owned()), 1)).await?;
    assert!(writer.previous.is_none());
    assert!(writer.push(((0, "first".to_owned()), 1)).await.is_err());
    assert!(writer.push(((0, "earlier".to_owned()), 1)).await.is_err());
    let last = "last".to_owned();
    let address = last.as_ptr().addr();
    writer.push(((0, last), 1)).await?;
    writer.flush_block().await?;
    let previous = writer.previous.as_ref().context("missing flushed boundary")?;
    assert_eq!(previous.1.as_ptr().addr(), address);
    assert!(writer.rows.is_empty());
    assert!(writer.push(((0, "last".to_owned()), 1)).await.is_err());
    writer.flush_root().await?;
    assert!(writer.push(((0, "last".to_owned()), 1)).await.is_err());
    writer.push(((1, "next".to_owned()), 1)).await?;
    assert!(writer.previous.is_none());
    assert!(writer.push(((0, "later".to_owned()), 1)).await.is_err());
    let roots = writer.finish(&store).await?.0;
    assert_eq!(roots.len(), 2);
    Ok(())
}

#[tokio::test]
async fn writer_reuse_validates_pending_rows_and_then_supplies_the_boundary() -> Result<()> {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mut leaves = Vec::new();
    for key in [4_i64, 6] {
        let reference = ObjectBatch::write(
            store.clone(),
            &Batch::from_updates([((key, "reused".to_owned()), 1)])?,
            "writer-reuse-boundaries",
            1,
        )
        .await?;
        let object =
            ObjectBatch::<i64, String>::open(store.clone(), reference, "writer-reuse-boundaries")
                .await?;
        leaves.push(object.leaf(0).await?);
    }
    let mut writer = super::Writer::new(
        &store,
        "writer-reuse-boundaries",
        (None, WriteLimits::default()),
        None,
    )?;
    writer.push(((5_i64, "pending".to_owned()), 1)).await?;
    assert!(writer.reuse(leaves.remove(0)).await.is_err());
    assert_eq!(writer.rows.len(), 1);
    writer.reuse(leaves.remove(0)).await?;
    assert!(writer.push(((6, "reused".to_owned()), 1)).await.is_err());
    writer.push(((7, "following".to_owned()), 1)).await?;
    let roots = writer.finish(&store).await?.0;
    assert_eq!(roots.len(), 1);
    Ok(())
}
