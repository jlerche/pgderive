use super::{CacheConfig, EncodedCache};
use crate::engine::reader::format::hash;
use anyhow::{Result, bail};
use std::time::Duration;

fn fixture() -> Result<(tempfile::TempDir, CacheConfig)> {
    let directory = tempfile::tempdir()?;
    let settings = CacheConfig {
        directory: Some(directory.path().into()),
        memory_bytes: 1024 * 1024,
        disk_bytes: 64 * 1024 * 1024,
    };
    Ok((directory, settings))
}

#[tokio::test]
async fn disk_reopen_integrity_and_exclusive_shutdown() -> Result<()> {
    let (_directory, settings) = fixture()?;
    let cache = settings.open_with_capacity(None, None).await?;
    assert!(settings.open_with_capacity(None, None).await.is_err());
    let payload = vec![42; 1024];
    let digest = hash(&payload);
    assert_eq!(settings.reservation()?, 2_621_440);
    let mut oversized = settings.clone();
    oversized.memory_bytes = usize::MAX;
    assert!(oversized.reservation().is_err());
    cache.insert("oversized", &vec![0; super::IO_BYTES]);
    assert!(!cache.may_contain("oversized"));
    cache.insert(&digest, &payload);
    assert_eq!(cache.get(&digest).await, Some(payload.clone()));
    cache.insert(&hash(&[1]), &[0]);
    assert!(cache.get(&hash(&[1])).await.is_none());
    assert!(cache.get(&hash(&[2])).await.is_none());
    // No explicit close: the directory lease must survive asynchronous drop.
    drop(cache);
    let reopened = reopen(&settings).await?;
    assert_eq!(reopened.scan(&digest).await, Some(payload.clone()));
    assert_eq!(reopened.cache.memory().entries(), 0);
    assert_eq!(reopened.get(&digest).await, Some(payload));
    reopened.cache.close().await?;
    drop(reopened);
    let mut invalid = settings;
    invalid.memory_bytes = super::IO_BYTES - 1;
    if invalid.open_with_capacity(None, None).await.is_ok() {
        bail!("accepted invalid cache limits");
    }
    Ok(())
}

#[tokio::test]
async fn large_entries_cannot_overcommit_the_smallest_memory_tier() -> Result<()> {
    let (_directory, mut settings) = fixture()?;
    settings.memory_bytes = super::IO_BYTES;
    let cache = settings.open_with_capacity(None, None).await?;
    for byte in 0..16 {
        let payload = vec![byte; 192 * 1024];
        let digest = hash(&payload);
        cache.insert(&digest, &payload);
        assert_eq!(cache.get(&digest).await, Some(payload));
        assert!(cache.cache.memory().usage() <= settings.memory_bytes);
    }
    cache.cache.close().await?;
    Ok(())
}

#[tokio::test]
async fn disk_hit_never_masks_missing_or_corrupt_durable_state() -> Result<()> {
    use crate::engine::{
        Batch,
        reader::{BatchReader as _, BlockCache, ObjectBatch},
        trace::{Manifest, TraceSnapshot},
    };
    use object_store::{ObjectStore, ObjectStoreExt as _, memory::InMemory, path::Path};
    use std::sync::Arc;
    let (_directory, settings) = fixture()?;
    let encoded = Arc::new(settings.open_with_capacity(None, None).await?);
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let batch = Batch::from_updates([((1_i64, "payload".repeat(100)), 3)])?;
    let reference = ObjectBatch::write(store.clone(), &batch, "cache-fixture", 1).await?;
    let child = reference.dependencies(&store).await?[0].clone();
    let original = store.get(&Path::from(child.clone())).await?.bytes().await?;
    let cache = Arc::new(BlockCache::with_encoded(0, 0, Some(encoded.clone())));
    let object = ObjectBatch::<i64, String>::open_with_cache(
        store.clone(),
        reference.clone(),
        "cache-fixture",
        cache,
    )
    .await?;
    assert_eq!(object.cursor().await?.current().map(|(_, _, weight)| weight), Some(3));
    drop(object);
    encoded.cache.close().await?;
    drop(encoded);
    let encoded = Arc::new(reopen(&settings).await?);
    let cache = Arc::new(BlockCache::with_encoded(0, 0, Some(encoded.clone())));
    let object = ObjectBatch::<i64, String>::open_with_cache(
        store.clone(),
        reference.clone(),
        "cache-fixture",
        cache.clone(),
    )
    .await?;
    store.delete(&Path::from(child.clone())).await?;
    // Decoded retention is disabled, so this must come from the reopened disk cache.
    assert_eq!(object.cursor().await?.current().map(|(_, _, weight)| weight), Some(3));
    let manifest = Manifest { time: 0, generation: 0, cohorts: vec![1], objects: vec![reference] };
    assert!(
        TraceSnapshot::<i64, String>::reopen(
            store.clone(),
            manifest.clone(),
            "cache-fixture",
            cache.clone()
        )
        .await
        .is_err()
    );
    store.put(&Path::from(child.clone()), vec![0; original.len()].into()).await?;
    assert!(
        TraceSnapshot::<i64, String>::reopen(
            store.clone(),
            manifest.clone(),
            "cache-fixture",
            cache.clone()
        )
        .await
        .is_err()
    );
    store.put(&Path::from(child), original.into()).await?;
    assert!(
        TraceSnapshot::<i64, String>::reopen(store, manifest, "cache-fixture", cache).await.is_ok()
    );
    encoded.cache.close().await?;
    Ok(())
}

async fn reopen(settings: &CacheConfig) -> Result<EncodedCache> {
    reopen_scoped(settings, None).await
}
async fn reopen_scoped(settings: &CacheConfig, namespace: Option<&str>) -> Result<EncodedCache> {
    Ok(tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            if let Ok(cache) = settings.open_with_capacity(None, namespace.map(str::to_owned)).await
            {
                return cache;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?)
}

#[tokio::test]
async fn shared_upload_seeds_every_encoded_block_without_a_read_back() -> Result<()> {
    use crate::engine::{
        Batch,
        reader::{BlockCache, ObjectBatch, packing},
        tests::store::Store,
    };
    use std::sync::{Arc, atomic::Ordering};
    let (_directory, settings) = fixture()?;
    let encoded = Arc::new(settings.open_with_capacity(None, Some("tenant".into())).await?);
    let cache = Arc::new(BlockCache::with_encoded(0, 0, Some(encoded.clone())));
    let store = Arc::new(Store::unpaced());
    let a = Batch::from_updates([((1_i64, 2_i64), -3)])?;
    let b = Batch::from_updates([((3_i64, 4_i64), 5), ((7, 8), -1)])?;
    let (left, right) = packing::scope(store.clone(), None, 2, async {
        tokio::try_join!(
            ObjectBatch::write_resident(store.clone(), &a, "left", (None, 1), cache.clone()),
            ObjectBatch::write_resident(store.clone(), &b, "right", (None, 1), cache.clone())
        )
    })
    .await?;
    assert_eq!(left.leaf(0).await?.pack, right.leaf(1).await?.pack);
    let reads = store.reads.load(Ordering::SeqCst);
    assert_eq!(left.read(0).await?, a.shared_entries());
    assert_eq!(right.read(0).await?.as_slice(), &[((3, 4), 5)]);
    assert_eq!(right.read(1).await?.as_slice(), &[((7, 8), -1)]);
    assert_eq!(store.reads.load(Ordering::SeqCst), reads);
    assert!(cache.stats()?.foreground_io.requested_bytes > 0);
    encoded.cache.close().await?;
    Ok(())
}

#[tokio::test]
async fn point_prefetch_respects_encoded_cache_without_redundant_object_reads() -> Result<()> {
    use crate::engine::{
        Batch,
        reader::{BatchReader as _, BlockCache, ObjectBatch},
        tests::store::Store,
        trace::{Run, TraceSnapshot},
    };
    use std::sync::{Arc, atomic::Ordering};
    let (_directory, settings) = fixture()?;
    let encoded = Arc::new(settings.open_with_capacity(None, None).await?);
    let store = Arc::new(Store::unpaced());
    let reference = ObjectBatch::write(
        store.clone(),
        &Batch::from_updates([((1_i64, 7_i64), 1), ((2, 8), 1)])?,
        "prefetch-encoded",
        1,
    )
    .await?;
    let warm = ObjectBatch::<i64, i64>::open_with_cache(
        store.clone(),
        reference.clone(),
        "prefetch-encoded",
        Arc::new(BlockCache::with_encoded(0, 0, Some(encoded.clone()))),
    )
    .await?;
    let mut cursor = warm.cursor().await?;
    cursor.advance().await?;
    let repacked = ObjectBatch::write(
        store.clone(),
        &Batch::from_updates([((0_i64, 6_i64), 1), ((1, 7), 1), ((2, 8), 1)])?,
        "prefetch-encoded",
        1,
    )
    .await?;
    assert_ne!(repacked, reference);
    let cold = ObjectBatch::<i64, i64>::open_with_cache(
        store.clone(),
        repacked,
        "prefetch-encoded",
        Arc::new(BlockCache::with_encoded(16 * 1024 * 1024, 256, Some(encoded.clone()))),
    )
    .await?;
    let trace = TraceSnapshot::empty().append_validated(Run::Object(cold), 1)?;
    let reads = store.reads.load(Ordering::SeqCst);
    let mut probes = trace.probes();
    let _read_ahead = probes.prefetch(&[&1, &2]).await?;
    assert_eq!(probes.cursor(&1).await?.current(), Some((&1, &7, 1)));
    assert_eq!(probes.cursor(&2).await?.current(), Some((&2, &8, 1)));
    assert_eq!(store.reads.load(Ordering::SeqCst), reads);
    encoded.cache.close().await?;
    Ok(())
}

#[tokio::test]
async fn persisted_cache_reuse_never_crosses_tenant_or_catalog_scope() -> Result<()> {
    let (_directory, settings) = fixture()?;
    let bytes = vec![42; 1024];
    let digest = hash(&bytes);
    let alice = reopen_scoped(&settings, Some("alice/catalog-a")).await?;
    alice.insert(&digest, &bytes);
    assert!(alice.may_contain(&digest));
    alice.cache.close().await?;
    drop(alice);
    for namespace in ["bob/catalog-b", "alice/catalog-b"] {
        let foreign = reopen_scoped(&settings, Some(namespace)).await?;
        assert!(foreign.get(&digest).await.is_none());
        foreign.cache.close().await?;
        drop(foreign);
    }
    let alice = reopen_scoped(&settings, Some("alice/catalog-a")).await?;
    assert_eq!(alice.get(&digest).await, Some(bytes));
    alice.cache.close().await?;
    Ok(())
}

#[tokio::test]
async fn packed_index_reuses_encoded_frames_and_repairs_corrupt_hits() -> Result<()> {
    use crate::engine::{
        Batch,
        reader::{BlockCache, ObjectBatch},
        tests::store::Store,
    };
    use std::sync::Arc;
    let (_directory, settings) = fixture()?;
    let store = Arc::new(Store::unpaced());
    let input = Batch::from_updates((0..32_i64).map(|key| ((key, "x".repeat(1024)), 1)))?;
    let encoded = Arc::new(settings.open_with_capacity(None, None).await?);
    let cache = Arc::new(BlockCache::with_encoded(16 * 1024 * 1024, 256, Some(encoded.clone())));
    let object =
        ObjectBatch::write_resident(store.clone(), &input, "disk-index", (None, 1), cache).await?;
    assert!(object.index.pack.is_some());
    let remote: Arc<dyn object_store::ObjectStore> = store.clone();
    assert_eq!(object.cache.stats()?.index_encoded_entries, 0);
    let dependencies = object.reference().dependencies(&remote).await?;
    let pool = crate::engine::capacity::Pool::new(1, 1)?;
    let mut constrained = object.clone();
    constrained.share_cache(Arc::new(
        BlockCache::with_encoded(1, 1, Some(encoded.clone()))
            .with_capacity(Some((pool.tenant("gc"), pool.tenant("gc"))))?,
    ));
    assert!(constrained.resident_dependencies(&remote).await?.is_none());
    assert_eq!(constrained.reference().dependencies(&remote).await?, dependencies);
    drop(constrained);
    assert_eq!(object.resident_dependencies(&remote).await?, Some(dependencies.clone()));
    let reference = object.reference().clone();
    drop(object);
    encoded.cache.close().await?;
    drop(encoded);
    let encoded = Arc::new(reopen(&settings).await?);
    let cache = Arc::new(BlockCache::with_encoded(1, 1, Some(encoded.clone())));
    let mut object = ObjectBatch::<i64, String>::open_with_cache(
        store,
        reference,
        "disk-index",
        BlockCache::scan(cache.clone()),
    )
    .await?;
    assert_eq!(object.read(31).await?.as_slice(), &[((31, "x".repeat(1024)), 1)]);
    assert_eq!(object.resident_dependencies(&remote).await?, Some(dependencies));
    assert_eq!(encoded.cache.memory().entries(), 0);
    assert_eq!(cache.stats()?.scan_io.gets, 0);
    object.share_cache(cache.clone());
    assert_eq!(object.leaf(31).await?.block.first, (31, "x".repeat(1024)));
    assert!(cache.stats()?.index_requested_bytes > 0);
    assert_eq!(cache.stats()?.index_reads, 0);
    let Some(root) = &object.index.node else { bail!("missing index") };
    encoded.insert(&root.hash, b"corrupt");
    assert!(object.resident_dependencies(&remote).await?.is_none());
    encoded.insert(&root.hash, b"corrupt");
    assert_eq!(object.leaf(31).await?.block.first, (31, "x".repeat(1024)));
    assert_eq!(cache.stats()?.index_reads, 1);
    assert!(encoded.get(&root.hash).await.is_some());
    encoded.cache.close().await?;
    Ok(())
}

#[tokio::test]
async fn sibling_uploads_share_disk_staging_across_memory_eviction() -> Result<()> {
    let (_directory, mut settings) = fixture()?;
    settings.memory_bytes = super::IO_BYTES;
    let cache = settings.open_with_capacity(None, None).await?;
    cache.seed("oversized", &vec![0; super::IO_BYTES]).await;
    assert_eq!(cache.staging.lock().await.bytes, 0);
    let upload = async |start: u8| {
        for byte in start..start + 8 {
            let payload = vec![byte; 160 * 1024];
            cache.stage(&hash(&payload), &payload).await;
        }
    };
    tokio::join!(upload(0), upload(8));
    cache.cache.close().await?;
    drop(cache);
    let reopened = reopen(&settings).await?;
    for byte in 0..16 {
        let payload = vec![byte; 160 * 1024];
        assert!(reopened.scan(&hash(&payload)).await == Some(payload), "lost frame {byte}");
    }
    reopened.cache.close().await?;
    Ok(())
}

#[tokio::test]
async fn cancelled_drain_skips_seeding_until_the_same_marker_completes() -> Result<()> {
    use futures_util::FutureExt as _;
    let (_directory, settings) = fixture()?;
    let cache = settings.open_with_capacity(None, None).await?;
    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    let payload = b"delayed";
    let digest = hash(payload);
    {
        let mut staging = cache.staging.lock().await;
        staging.bytes = super::IO_BYTES;
        staging.drain = Some(
            async move {
                let _ = rx.await;
            }
            .boxed()
            .shared(),
        );
    }
    cache.seed(&digest, payload).await;
    assert!(!cache.may_contain(&digest));
    assert_eq!(cache.staging.lock().await.bytes, super::IO_BYTES);
    assert!(tx.send(()).is_ok());
    cache.seed(&digest, payload).await;
    assert_eq!(cache.get(&digest).await.as_deref(), Some(payload.as_slice()));
    cache.cache.close().await?;
    Ok(())
}

#[tokio::test]
async fn shared_default_device_isolates_catalogs_and_writes_to_disk() -> Result<()> {
    let config: CacheConfig = serde_json::from_str("{}")?;
    assert_eq!(config.disk_bytes, 128 * 1024 * 1024);
    assert_eq!(config.reservation()?, 2_621_440);
    let shared = config.open_with_capacity(None, None).await?;
    let a = shared.scoped("a".into());
    let b = shared.scoped("b".into());
    let bytes = vec![9; 32 * 1024];
    let key = hash(&bytes);
    a.seed(&key, &bytes).await;
    a.cache.storage().wait().await;
    assert!(a.cache.statistics().disk_write_bytes() > 0);
    assert!(a.cache.memory().usage() > 0);
    assert!(matches!(
        a.cache.storage().load(&a.key(&key)).await?,
        foyer::Load::Entry { value, .. } if value == bytes
    ));
    assert_eq!(shared.scoped("a".into()).get(&key).await, Some(bytes));
    assert!(b.get(&key).await.is_none());
    shared.cache.close().await?;
    Ok(())
}
