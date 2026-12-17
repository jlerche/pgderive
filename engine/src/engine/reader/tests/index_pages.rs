use crate::engine::{
    Batch,
    reader::{BatchReader as _, BlockCache, ObjectBatch, ObjectRef, WriteLimits, index::FANOUT},
    tests::store::Store,
};
use anyhow::{Context as _, Result};
use object_store::{ObjectStoreExt as _, path::Path};
use std::sync::Arc;

#[tokio::test]
async fn cold_key_selection_descends_once_and_preserves_spanning_keys() -> Result<()> {
    use crate::engine::reader::Cursor;
    let store = Arc::new(Store::unpaced());
    let boundary = i64::try_from(3 * FANOUT)?;
    let batch = Batch::from_updates(
        (0..3 * boundary).map(|n| (((n / boundary) * 2, n), if n % 2 == 0 { 2 } else { -1 })),
    )?;
    let reference = ObjectBatch::write(store.clone(), &batch, "single-descent", 1).await?;
    // A positive one-byte budget also disables index-frame retention.
    let cache = Arc::new(BlockCache::new(1, 1));
    let object =
        ObjectBatch::<i64, i64>::open_with_cache(store, reference, "single-descent", cache.clone())
            .await?;
    assert!(object.head.is_none());
    let depth = object.index.node.as_ref().context("missing root")?.depth;
    assert!(depth > 0);
    let before = cache.stats()?.index_reads;
    // Key 1 falls between two leaf pages. The uncached parent alone proves
    // absence for a point, an inclusive range and a full-tuple validation.
    assert!(object.key_page(&1).await?.is_none());
    assert!(Cursor::object_range(object.clone(), &1, &1).await?.is_none());
    assert!(object.next_weight_page(&[&(1, 70), &(1, boundary - 1)], &mut 0).await?.is_none());
    assert_eq!(cache.stats()?.index_reads - before, 3);
    let before = cache.stats()?.index_reads;
    let page = object.key_page(&2).await?.context("missing spanning key")?;
    assert_eq!(cache.stats()?.index_reads - before, u64::try_from(depth + 1)?);
    let before = cache.stats()?.index_reads;
    let mut position = 0;
    let weight = object
        .next_weight_page(&[&(1, 70), &(1, boundary - 1), &(2, boundary)], &mut position)
        .await?
        .context("missing weight page")?;
    assert_eq!(weight.range, 2..3);
    assert_eq!(object.read_page(&weight.selected).await?[0], ((2, boundary), 2));
    assert_eq!(cache.stats()?.index_reads - before, u64::try_from(depth + 1)?);
    let start = boundary + i64::try_from(FANOUT)? - 11;
    let offset = usize::try_from(start)?;
    let extent = object.slice(offset..offset + 33).await?;
    let before = cache.stats()?.index_reads;
    let first = extent.key_page(&2).await?.context("missing extent key")?;
    assert_eq!(first.ordinal, 0);
    assert_eq!(first.leaf.block.first, (2, start));
    assert_eq!(cache.stats()?.index_reads - before, u64::try_from(depth + 1)?);
    let mut cursor = Cursor::object_key_page(Arc::new(object.clone()), &2, &page, None)
        .await?
        .context("missing cursor")?;
    let mut rows = Vec::new();
    while let Some((key, value, weight)) = cursor.current() {
        rows.push(((*key, *value), weight));
        cursor.advance().await?;
    }
    assert_eq!(
        Batch::from_updates(rows)?,
        Batch::from_updates(
            (boundary..2 * boundary).map(|n| ((2, n), if n % 2 == 0 { 2 } else { -1 })),
        )?
    );
    for absent in [-1, 1, 3, 5, 7] {
        assert!(object.key_page(&absent).await?.is_none());
    }
    Ok(())
}

#[tokio::test]
async fn growing_indexes_keep_only_bounded_metadata_and_preserve_navigation() -> Result<()> {
    let store = Arc::new(Store::unpaced());
    let remote: Arc<dyn object_store::ObjectStore> = store.clone();
    let cache = Arc::new(BlockCache::new(256 * 1024, 2));
    let mut root_charges = Vec::new();
    for rows in [128_i64, 2048] {
        let batch = Batch::from_updates(
            (0..rows).map(|key| ((key / 3, key), if key % 2 == 0 { 2 } else { -1 })),
        )?;
        let reference = ObjectBatch::write(store.clone(), &batch, "index-growth", 1).await?;
        let object = ObjectBatch::<i64, i64>::open_with_cache(
            store.clone(),
            reference,
            "index-growth",
            cache.clone(),
        )
        .await?;
        assert!(object.index.pack.is_some());
        assert!(object.head.is_none());
        let copy = object.clone();
        assert!(Arc::ptr_eq(&copy.index, &object.index));
        assert!(std::ptr::eq(copy.reference(), object.reference()));
        root_charges.push(object.resident_index_bytes()?);
        for key in (0..rows).step_by(31) {
            assert_eq!(
                object.tuple_weight(&(key / 3, key)).await?,
                if key % 2 == 0 { 2 } else { -1 }
            );
            assert_eq!(object.tuple_weight(&(key / 3, rows + key)).await?, 0);
            let stats = cache.stats()?;
            assert!(stats.index_bytes <= 64 * 1024 && stats.index_entries <= 2);
        }
        let mut cursor = object.cursor().await?;
        cursor.seek_key(&(rows / 6)).await?;
        assert_eq!(cursor.current().map(|(key, _, _)| *key), Some(rows / 6));
        let dependencies = object.reference().dependencies(&remote).await?;
        assert_eq!(dependencies.len(), 2);
    }
    assert!(root_charges.iter().all(|bytes| *bytes < 4096));
    Ok(())
}

#[tokio::test]
async fn authenticated_index_frames_reject_corruption_and_retry_safely() -> Result<()> {
    let mut backend = Store::unpaced();
    backend.read_delay = std::time::Duration::from_millis(5);
    let store = Arc::new(backend);
    let remote: Arc<dyn object_store::ObjectStore> = store.clone();
    let batch = Batch::from_updates((0..256_i64).map(|key| ((key, key), 1)))?;
    let reference = ObjectBatch::write(store.clone(), &batch, "index-corrupt", 1).await?;
    let object =
        ObjectBatch::<i64, i64>::open(store.clone(), reference.clone(), "index-corrupt").await?;
    let pack = object.index.pack.as_ref().context("missing index pack")?;
    let path = Path::from(pack.path.clone());
    let original = store.get(&path).await?.bytes().await?;
    let mut corrupt = original.to_vec();
    *corrupt.first_mut().context("empty index pack")? ^= 1;
    store.put(&path, corrupt.into()).await?;
    // Opening verifies only the authenticated root node, not unrelated leaf pages.
    let cold =
        ObjectBatch::<i64, i64>::open(store.clone(), reference.clone(), "index-corrupt").await?;
    assert!(cold.tuple_weight(&(0, 0)).await.is_err());
    assert!(reference.dependencies(&remote).await.is_err());
    store.put(&path, original.into()).await?;
    assert_eq!(cold.tuple_weight(&(0, 0)).await?, 1);
    cold.cache.index.clear_encoded();
    let reads = cold.cache.stats()?.index_reads;
    let clone = cold.clone();
    let (left, right) = tokio::join!(cold.tuple_weight(&(70, 70)), clone.tuple_weight(&(71, 71)));
    assert_eq!((left?, right?), (1, 1));
    assert_eq!(cold.cache.stats()?.index_reads - reads, 1);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn batched_index_misses_read_exact_neighbors_and_retry_after_cancellation() -> Result<()> {
    use crate::engine::reader::{index::Node, index_batch};
    use futures_util::future::try_join_all;
    use std::{sync::atomic::Ordering, time::Duration};

    let mut backend = Store::unpaced();
    backend.read_delay = Duration::from_millis(10);
    let store = Arc::new(backend);
    let batch = Batch::from_updates((0..256_i64).map(|key| ((key, key), 1)))?;
    let reference = ObjectBatch::write(store.clone(), &batch, "batch-index", 1).await?;
    let object = ObjectBatch::<i64, i64>::open(store.clone(), reference, "batch-index").await?;
    let root = object.index.node.as_ref().context("missing root")?;
    let head = object.node(root).await?;
    let Node::Branch(children) = head.as_ref() else { anyhow::bail!("expected branch") };
    let pack = object.index.pack.as_ref().context("missing pack")?;
    let pages = [&children[1], &children[3], &children[0]];
    let read =
        || {
            index_batch(try_join_all(pages.map(|address| {
                object.cache.read_index(&object.store, pack, (address, vec![]), true)
            })))
        };
    let nodes = || index_batch(try_join_all(pages.map(|address| object.node(address))));
    assert!(tokio::time::timeout(Duration::from_millis(1), nodes()).await.is_err());
    assert_eq!(store.read_active.load(Ordering::SeqCst), 0);
    let path = Path::from(pack.path.clone());
    let original = store.get(&path).await?.bytes().await?;
    let mut damaged = original.to_vec();
    damaged[usize::try_from(children[1].offset)?] ^= 1;
    store.put(&path, damaged.into()).await?;
    assert!(read().await.is_err());
    store.put(&path, original.into()).await?;
    object.cache.index.clear_encoded();
    let before = object.cache.stats()?;
    let frames = read().await?;
    let after = object.cache.stats()?;
    assert_eq!(after.index_reads - before.index_reads, 2);
    assert_eq!(
        after.index_read_bytes - before.index_read_bytes,
        pages.iter().map(|p| p.length).sum::<u64>()
    );
    for (frame, page) in frames.iter().zip(pages) {
        assert_eq!(crate::engine::reader::format::hash(frame), page.hash);
    }
    assert_eq!(tokio::time::timeout(Duration::from_secs(1), nodes()).await??.len(), pages.len());
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn batched_descent_authenticates_each_skipped_sibling_before_reuse() -> Result<()> {
    use crate::engine::reader::{index::Node, index_batch};
    use tokio::time::{Duration, timeout};

    let store = Arc::new(Store::unpaced());
    // Probe gaps inside leaf frames so each lookup needs exactly one child.
    let rows = i64::try_from(FANOUT * FANOUT)?;
    let batch = Batch::from_updates((0..rows).map(|key| ((2 * key, key), 1)))?;
    let reference = ObjectBatch::write(store.clone(), &batch, "siblings", 1).await?;
    let open = || ObjectBatch::<i64, i64>::open(store.clone(), reference.clone(), "siblings");
    let object = open().await?;
    let head = object.node(object.index.node.as_ref().context("missing root")?).await?;
    let Node::Branch(children) = head.as_ref() else { anyhow::bail!("expected branch") };
    let pages = children
        .windows(4)
        .find(|p| p[1].length + p[2].length < p[0].length + p[3].length)
        .context("missing neighbors")?;
    let gap = |i: usize| pages[i].first.0 + 1;
    let keys = [gap(0), gap(3)];
    let path = Path::from(object.index.pack.as_ref().context("missing index pack")?.path.clone());
    let original = store.get(&path).await?.bytes().await?;
    let mut damaged = original.to_vec();
    damaged[usize::try_from(pages[1].offset)?] ^= 1;
    store.put(&path, damaged.into()).await?;
    for corrupt in [true, false] {
        let cold = open().await?;
        let before = cold.cache.stats()?;
        let second = async {
            // Force a cooperative suspension between the two misses.
            while tokio::task::coop::has_budget_remaining() {
                tokio::task::consume_budget().await;
            }
            tokio::task::consume_budget().await;
            cold.key_page(&keys[1]).await
        };
        let probes =
            index_batch(async { tokio::try_join!(biased; cold.key_page(&keys[0]), second) });
        let (first, last) = Box::pin(timeout(Duration::from_secs(1), probes)).await??;
        assert!(first.is_none() && last.is_none());
        let after = cold.cache.stats()?;
        assert_eq!(after.index_reads - before.index_reads, 1);
        assert_eq!(
            after.index_read_bytes - before.index_read_bytes,
            pages.iter().map(|p| p.length).sum::<u64>()
        );
        assert!(cold.key_page(&gap(2)).await?.is_none());
        assert_eq!(cold.cache.stats()?.index_reads, after.index_reads);
        assert_eq!(cold.key_page(&gap(1)).await.is_err(), corrupt);
        assert_eq!(cold.cache.stats()?.index_reads - after.index_reads, u64::from(corrupt));
        store.put(&path, original.clone().into()).await?;
    }
    Ok(())
}

#[tokio::test]
async fn failed_index_page_load_preserves_cursor_position() -> Result<()> {
    use crate::engine::reader::index::Node;
    let store = Arc::new(Store::unpaced());
    let batch = Batch::from_updates((0..256_i64).map(|key| ((key, key), 1)))?;
    let reference = ObjectBatch::write(store.clone(), &batch, "index-cursor", 1).await?;
    let object = ObjectBatch::<i64, i64>::open(store.clone(), reference, "index-cursor").await?;
    let address = object.index.node.as_ref().context("missing index root")?;
    let node = object
        .cache
        .index
        .get::<(i64, i64)>(&address.hash, address.length)?
        .context("missing cached root")?;
    let Node::Branch(children) = node.node() else {
        anyhow::bail!("expected index branch");
    };
    let offset = usize::try_from(children.get(1).context("missing next index leaf")?.offset)?;
    let path = Path::from(object.index.pack.as_ref().context("missing index pack")?.path.clone());
    let original = store.get(&path).await?.bytes().await?;
    let mut cursor = object.cursor().await?;
    let last = i64::try_from(FANOUT - 1)?;
    let next = last + 1;
    for _ in 0..last {
        cursor.advance().await?;
    }
    assert_eq!(cursor.current(), Some((&last, &last, 1)));
    let mut corrupt = original.to_vec();
    *corrupt.get_mut(offset).context("missing next leaf byte")? ^= 1;
    store.put(&path, corrupt.into()).await?;
    object.cache.index.clear_encoded();
    assert!(cursor.advance().await.is_err());
    assert_eq!(cursor.current(), Some((&last, &last, 1)));
    store.put(&path, original.into()).await?;
    cursor.advance().await?;
    assert_eq!(cursor.current(), Some((&next, &next, 1)));
    Ok(())
}

#[tokio::test]
async fn wide_fences_remain_supported_without_resident_full_index() -> Result<()> {
    let store = Arc::new(Store::unpaced());
    let batch = Batch::from_updates((0..32_i64).map(|key| ((key, "x".repeat(10 * 1024)), 1)))?;
    let reference = ObjectBatch::write(store.clone(), &batch, "wide-index", 1).await?;
    let object = ObjectBatch::<i64, String>::open(store, reference, "wide-index").await?;
    assert!(object.head.is_none());
    assert_eq!(object.tuple_weight(&(17, "x".repeat(10 * 1024))).await?, 1);
    Ok(())
}

#[tokio::test]
async fn foreign_selected_metadata_cannot_bypass_validation_through_head_reuse() -> Result<()> {
    use crate::engine::reader::Cursor;
    let store = Arc::new(Store::unpaced());
    let batch = Batch::from_updates([((1_i64, 2_i64), 3)])?;
    let root = ObjectBatch::write(store.clone(), &batch, "selected-owner", 1).await?;
    let first =
        ObjectBatch::<i64, i64>::open(store.clone(), root.clone(), "selected-owner").await?;
    let page = first.key_page(&1).await?.context("missing selected page")?;
    let head = Cursor::object_key_page(Arc::new(first), &1, &page, None)
        .await?
        .context("missing reusable head")?;
    let other = ObjectBatch::<i64, i64>::open(store, root, "selected-owner").await?;
    assert!(Cursor::object_key_page(Arc::new(other), &1, &page, Some(&head)).await.is_err());
    assert_eq!(head.current(), Some((&1, &2, 3)));
    Ok(())
}

#[tokio::test]
async fn opaque_gc_and_typed_readers_agree_on_inline_struct_field_order() -> Result<()> {
    #[derive(
        Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
    )]
    struct Record {
        z: i64,
        a: String,
    }
    let store = Arc::new(Store::unpaced());
    let remote: Arc<dyn object_store::ObjectStore> = store.clone();
    let row = Record { z: 7, a: "field order".into() };
    let batch = Batch::from_updates([((1_i64, row.clone()), 2)])?;
    let reference = ObjectBatch::write(store.clone(), &batch, "inline-record", 1).await?;
    let object =
        ObjectBatch::<i64, Record>::open(store, reference.clone(), "inline-record").await?;
    assert!(object.index.pack.is_none());
    assert_eq!(reference.dependencies(&remote).await?.len(), 1);
    assert_eq!(object.tuple_weight(&(1, row)).await?, 2);
    Ok(())
}

#[tokio::test]
async fn coarse_fences_exclude_unrelated_runs_without_index_io() -> Result<()> {
    let store = Arc::new(Store::unpaced());
    let batch = Batch::from_updates((100..356_i64).map(|key| ((key / 2, key), 1)))?;
    let root = ObjectBatch::write(store.clone(), &batch, "coarse-index", 1).await?;
    let mut cache = BlockCache::new(0, 0);
    cache.disable_index_retention();
    let cache = Arc::new(cache);
    let object =
        ObjectBatch::<i64, i64>::open_with_cache(store, root, "coarse-index", cache.clone())
            .await?;
    let before = cache.stats()?.index_reads;
    for key in [0, 49, 178, 1000] {
        assert!(object.key_page(&key).await?.is_none());
        assert_eq!(object.tuple_weight(&(key, -1)).await?, 0);
    }
    let tuples = [(0, 0), (49, 99), (178, 356), (1000, 2000)];
    let tuples = tuples.iter().collect::<Vec<_>>();
    let mut position = 0;
    assert!(object.next_weight_page(&tuples, &mut position).await?.is_none());
    assert_eq!(cache.stats()?.index_reads, before);
    // Inclusive boundaries retain every value of the same navigation key.
    assert!(object.key_page(&50).await?.is_some());
    assert_eq!(object.tuple_weight(&(50, 100)).await?, 1);
    assert_eq!(object.tuple_weight(&(50, 101)).await?, 1);
    assert!(object.key_page(&177).await?.is_some());
    assert_eq!(object.tuple_weight(&(177, 354)).await?, 1);
    assert_eq!(object.tuple_weight(&(177, 355)).await?, 1);
    Ok(())
}

#[tokio::test]
async fn generated_index_frames_authenticate_qualified_locations_and_cold_reopen_is_independent()
-> Result<()> {
    let store = Arc::new(Store::unpaced());
    let cache = Arc::new(BlockCache::new(4 * 1024 * 1024, 128));
    let input = Batch::from_updates((0..256_i64).map(|key| ((key, key * 2), 1)))?;
    let object = ObjectBatch::write_resident(
        store.clone(),
        &input,
        "qualified-index-warm",
        (Some("pgderive/upload/index-warm"), 1),
        cache.clone(),
    )
    .await?;
    assert!(object.index.pack.is_some());
    assert!(cache.stats()?.index_encoded_bytes > 0);
    let mut pack = object.index.pack.clone().context("missing generated index pack")?;
    pack.path = object.reference().child_path(&pack.path);
    let other = ObjectBatch::write_resident(
        store.clone(),
        &input,
        "qualified-index-warm",
        (Some("pgderive/upload/index-other"), 1),
        cache.clone(),
    )
    .await?;
    let before = cache.stats()?.index_reads;
    let root = object.index.node.as_ref().context("missing index address")?;
    let left = cache.read_index(&object.store, &pack, (root, vec![]), true).await?;
    pack = other.index.pack.clone().context("missing other pack")?;
    pack.path = other.reference().child_path(&pack.path);
    let other_root = other.index.node.as_ref().context("missing other address")?;
    assert_ne!(root.hash, other_root.hash);
    let right = cache.read_index(&other.store, &pack, (other_root, vec![]), true).await?;
    assert!(!Arc::ptr_eq(&left, &right));
    for key in [0_i64, 31, 128, 255] {
        assert_eq!(object.tuple_weight(&(key, key * 2)).await?, 1);
    }
    assert_eq!(cache.stats()?.index_reads, before);
    let cold_cache = Arc::new(BlockCache::new(4 * 1024 * 1024, 128));
    let cold = ObjectBatch::<i64, i64>::open_with_cache(
        store,
        object.reference().clone(),
        "qualified-index-warm",
        cold_cache.clone(),
    )
    .await?;
    assert!(cold_cache.stats()?.index_reads > 0);
    let mut cursor = cold.cursor().await?;
    for key in 0..256_i64 {
        assert_eq!(cursor.current(), Some((&key, &(key * 2), 1)));
        cursor.advance().await?;
    }
    assert!(cursor.current().is_none());
    Ok(())
}

// Exercise trees beyond the default 4,096 blocks without splitting the root.
async fn single_row_blocks(
    store: Arc<Store>,
    batch: &Batch<i64, i64>,
    schema: &str,
) -> Result<ObjectRef> {
    let limits = WriteLimits {
        block_rows: 1,
        index_blocks: 8192,
        output_roots: 1,
        ..WriteLimits::default()
    };
    ObjectBatch::write_stream(store, &mut batch.cursor().await?, schema, limits)
        .await?
        .pop()
        .context("missing root")
}

#[tokio::test]
async fn full_scans_leave_foreground_index_admission_and_geometry_unchanged() -> Result<()> {
    let store = Arc::new(Store::unpaced());
    let input = Batch::from_updates((0..8192_i64).map(|key| ((key, key * 2), 1)))?;
    let root = single_row_blocks(store.clone(), &input, "scan-index").await?;
    let cache = Arc::new(BlockCache::new(256 * 1024, 2));
    let mut object =
        ObjectBatch::<i64, i64>::open_with_cache(store, root, "scan-index", cache.clone()).await?;
    let before = cache.stats()?;
    object.cache = BlockCache::scan(cache.clone());
    let mut cursor = object.cursor().await?;
    for key in 0..8192_i64 {
        assert_eq!(cursor.current(), Some((&key, &(key * 2), 1)));
        cursor.advance().await?;
    }
    assert!(cursor.current().is_none());
    let after = cache.stats()?;
    assert_eq!(after.index_bytes, before.index_bytes);
    assert_eq!(after.index_entries, before.index_entries);
    assert!(after.index_reads > before.index_reads);
    let pack = object.index.pack.as_ref().context("missing paged index")?;
    // Each sequential leaf window plus, at most, one separate copy of
    // branch frames that overlap the final leaf window.
    assert!(after.index_read_bytes - before.index_read_bytes <= 2 * pack.bytes);
    assert!(
        after.index_reads - before.index_reads < 512,
        "{} metadata reads",
        after.index_reads - before.index_reads
    );
    let active = cursor.object_cache().context("missing active cursor cache")?;
    assert!(!Arc::ptr_eq(active, &object.cache));
    let scan = active.stats()?;
    assert!(scan.index_decoded_bytes > 0);
    assert!(scan.index_encoded_bytes > 0);
    assert!(scan.index_decoded_bytes <= 256 * 1024);
    assert!(scan.index_entries <= 17);
    assert!(scan.index_encoded_bytes <= 260 * 1024);
    assert!(scan.index_encoded_entries <= 1);
    Ok(())
}

#[tokio::test]
async fn warmed_typed_nodes_do_not_accept_a_wrong_authenticated_frame_length() -> Result<()> {
    let store = Arc::new(Store::unpaced());
    let input = Batch::from_updates((0..128_i64).map(|key| ((key, key), 1)))?;
    let reference = ObjectBatch::write(store.clone(), &input, "typed-length", 1).await?;
    let object = ObjectBatch::<i64, i64>::open(store, reference, "typed-length").await?;
    assert_eq!(object.tuple_weight(&(0, 0)).await?, 1);
    let root = object.node(object.index.node.as_ref().context("missing root")?).await?;
    let crate::engine::reader::index::Node::Branch(children) = root.as_ref() else {
        anyhow::bail!("expected branch");
    };
    let mut wrong = children.first().context("missing child")?.clone();
    wrong.rows += 1;
    let reads = object.cache.stats()?.index_reads;
    assert!(object.node(&wrong).await.is_err_and(|e| e.to_string().contains("context mismatch")));
    assert_eq!(object.cache.stats()?.index_reads, reads);
    let mut malformed = object.clone();
    let mut root = object.index.as_ref().clone();
    let address = root.node.as_mut().context("missing typed root")?;
    address.length = address.length.checked_sub(1).context("empty root frame")?;
    malformed.index = Arc::new(root);
    assert!(malformed.tuple_weight(&(0, 0)).await.is_err());
    assert_eq!(object.tuple_weight(&(0, 0)).await?, 1);
    Ok(())
}

#[tokio::test]
async fn prepared_pages_recheck_synopses_learned_after_metadata_selection() -> Result<()> {
    use crate::engine::reader::Cursor;
    let store = Arc::new(Store::unpaced());
    let input = Batch::from_updates([((2_i64, 0_i64), 1), ((4, 0), 1)])?;
    let root = ObjectBatch::write(store.clone(), &input, "late-synopsis", 4096).await?;
    let cache = Arc::new(BlockCache::new(64 * 1024, 1));
    let object =
        ObjectBatch::<i64, i64>::open_with_cache(store, root, "late-synopsis", cache.clone())
            .await?;
    let selected = object.key_page(&3).await?.context("missing prepared page")?;
    object.read(0).await?;
    cache.insert("other", "evict".into(), Arc::new(vec![((10_i64, 0_i64), 1)]), 16)?;
    let before = cache.stats()?;
    assert!(
        Cursor::object_key_page(Arc::new(object.clone()), &3, &selected, None).await?.is_none()
    );
    let after = cache.stats()?;
    assert_eq!(after.decoded_bytes, before.decoded_bytes);
    assert_eq!(after.foreground_io.gets, before.foreground_io.gets);
    assert_eq!(after.filter_rejections, before.filter_rejections + 1);
    assert!(object.key_page(&3).await?.is_none());
    let present = object.key_page(&4).await?.context("missing present page")?;
    assert!(Cursor::object_key_page(Arc::new(object), &4, &present, None).await?.is_some());
    Ok(())
}

#[tokio::test]
async fn prepared_extents_keep_bounded_fences_across_cache_rebinding() -> Result<()> {
    let store = Arc::new(Store::unpaced());
    let batch = Batch::from_updates((0..2048_i64).map(|n| ((n, n), 1)))?;
    let reference = ObjectBatch::write(store.clone(), &batch, "extent-fences", 1).await?;
    let object = ObjectBatch::<i64, i64>::open(store.clone(), reference, "extent-fences").await?;
    let mut extent = object.slice(32..40).await?;
    extent.prepare_extent().await?;
    assert!(extent.span.as_ref().context("missing span")?.pages.is_some());
    extent.share_cache(Arc::new(BlockCache::new(1, 1)));
    let before = store.reads.load(std::sync::atomic::Ordering::SeqCst);
    assert!(extent.key_page(&36).await?.is_some());
    assert_eq!(
        extent
            .select_page(crate::engine::reader::object::Seek::From(&36))
            .await?
            .context("missing extent page")?
            .ordinal,
        4
    );
    for ordinal in 0..8 {
        assert_eq!(extent.leaf(ordinal).await?.block.first.0, 32 + i64::try_from(ordinal)?);
    }
    assert_eq!(store.reads.load(std::sync::atomic::Ordering::SeqCst), before);
    let wide = Batch::from_updates((0..64_i64).map(|n| ((n, "x".repeat(2048)), 1)))?;
    let root = ObjectBatch::write(store.clone(), &wide, "wide-fences", 1).await?;
    let object = ObjectBatch::<i64, String>::open(store, root, "wide-fences").await?;
    let mut extent = object.slice(1..9).await?;
    extent.prepare_extent().await?;
    assert!(extent.span.as_ref().context("missing wide span")?.pages.is_none());
    Ok(())
}

#[tokio::test]
async fn navigation_fanout_boundaries_preserve_signed_cold_scans() -> Result<()> {
    let fanout = i64::try_from(FANOUT)?;
    for rows in
        [16, 17, 32, 33, fanout, fanout + 1, 257, 1024, 1025, fanout * fanout, fanout * fanout + 1]
    {
        let store = Arc::new(Store::unpaced());
        let batch =
            Batch::from_updates((0..rows).map(|n| ((n / 3, n), if n % 2 == 0 { -2 } else { 3 })))?;
        let root = single_row_blocks(store.clone(), &batch, "fanout-boundary").await?;
        let inline = rows <= 33;
        assert_eq!(
            store.puts.load(std::sync::atomic::Ordering::SeqCst),
            if inline { 2 } else { 3 }
        );
        let remote: Arc<dyn object_store::ObjectStore> = store.clone();
        assert_eq!(root.dependencies(&remote).await?.len(), if inline { 1 } else { 2 });
        let reads = store.reads.load(std::sync::atomic::Ordering::SeqCst);
        let object = ObjectBatch::<i64, i64>::open_with_cache(
            store.clone(),
            root,
            "fanout-boundary",
            Arc::new(BlockCache::new(1, 1)),
        )
        .await?;
        assert_eq!(object.index.pack.is_none(), inline);
        let depth = object.index.node.as_ref().context("missing index root")?.depth;
        assert_eq!(depth, usize::from(rows > fanout) + usize::from(rows > fanout * fanout));
        if inline {
            assert_eq!(store.reads.load(std::sync::atomic::Ordering::SeqCst) - reads, 1);
        }
        let mut cursor = object.cursor().await?;
        let mut actual = Vec::new();
        while let Some((key, value, weight)) = cursor.current() {
            actual.push(((*key, *value), weight));
            cursor.advance().await?;
        }
        assert_eq!(Batch::from_updates(actual)?, batch);
        assert_eq!(
            object.tuple_weight(&((rows - 1) / 3, rows - 1)).await?,
            if (rows - 1) % 2 == 0 { -2 } else { 3 }
        );
    }
    Ok(())
}

#[tokio::test]
async fn paged_collection_requires_complete_authenticated_frames_for_the_whole_root() -> Result<()>
{
    use crate::catalog::{GcCache, GcLimits};
    use crate::engine::execution::{Workspaces, service};
    use std::sync::atomic::Ordering;
    let store = Arc::new(Store::unpaced());
    let remote: Arc<dyn object_store::ObjectStore> = store.clone();
    let rows = Batch::from_updates((0..128_i64).map(|key| ((key, key), 1)))?;
    let object = ObjectBatch::write_resident(
        remote.clone(),
        &rows,
        "gc-frames",
        (Some("pgderive/upload/origin"), 1),
        Arc::new(BlockCache::new(1024 * 1024, 4096)),
    )
    .await?;
    assert!(object.index.pack.is_some());
    let extent = object.slice(8..16).await?;
    let limits = GcLimits::default();
    let roots = vec![extent.reference().clone()];
    let expected = GcCache::default().mark_snapshot(&remote, roots.clone(), limits).await?;
    assert_eq!(expected.len(), 3);
    let before = store.reads.load(Ordering::SeqCst);
    let mut cache = GcCache::default();
    cache.seed(&remote, limits, std::iter::once(&extent)).await?;
    assert_eq!(cache.mark_snapshot(&remote, roots.clone(), limits).await?, expected);
    assert_eq!(store.reads.load(Ordering::SeqCst), before);

    let mut wrong = object.clone();
    let pack = Arc::make_mut(&mut wrong.index).pack.as_mut().context("no index pack")?;
    pack.path = format!("pgderive/pack/{}", "0".repeat(64));
    assert!(wrong.resident_dependencies(&remote).await.is_err());
    let other = object.slice(16..24).await?;
    // Reopen the root into an empty frame cache. Leave only the first child cold,
    // so reverse-order traversal must visit the other children before missing.
    object.cache.index.reclaim();
    let reopened = ObjectBatch::<i64, i64>::open_with_cache(
        remote.clone(),
        object.reference().clone(),
        "gc-frames",
        object.cache.clone(),
    )
    .await?;
    for key in (i64::try_from(FANOUT)?..128).step_by(FANOUT) {
        reopened.key_page(&key).await?.context("missing key")?;
    }
    let before = store.reads.load(Ordering::SeqCst);
    let mut cold = GcCache::default();
    let pool = Arc::new(Workspaces::new(2)?);
    let (one, single) =
        service::scope(pool.clone(), cold.seed(&remote, limits, std::iter::once(&extent))).await;
    one?;
    let (two, repeated) =
        service::scope(pool, cold.seed(&remote, limits, [&extent, &other].into_iter())).await;
    two?;
    assert!(single.work_bytes > 0);
    assert_eq!(repeated.work_bytes, single.work_bytes);
    assert_eq!(cold.resident_bytes(), 0);
    assert_eq!(cold.mark_snapshot(&remote, roots, limits).await?, expected);
    assert_eq!(store.reads.load(Ordering::SeqCst) - before, 2);
    Ok(())
}
