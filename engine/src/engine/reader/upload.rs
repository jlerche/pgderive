//! Test uploads through the resident writer with convenience limits or cold references.
use super::{
    BatchCursor, BatchData, BatchReader as _, BlockCache, ObjectBatch, ObjectRef, WriteLimits,
};
use crate::engine::Batch;
use anyhow::{Context, Result};
use object_store::ObjectStore;
use std::sync::Arc;

impl<K: BatchData, V: BatchData> ObjectBatch<K, V> {
    pub(crate) async fn write(
        store: Arc<dyn ObjectStore>,
        batch: &Batch<K, V>,
        schema: &str,
        block_rows: usize,
    ) -> Result<ObjectRef> {
        Self::write_resident(
            store,
            batch,
            schema,
            (None, block_rows),
            Arc::new(BlockCache::new(0, 0)),
        )
        .await
        .map(Self::into_reference)
    }

    pub(crate) async fn write_namespaced(
        store: Arc<dyn ObjectStore>,
        batch: &Batch<K, V>,
        schema: &str,
        target: (&str, usize),
    ) -> Result<ObjectRef> {
        Self::write_resident(
            store,
            batch,
            schema,
            (Some(target.0), target.1),
            Arc::new(BlockCache::new(0, 0)),
        )
        .await
        .map(Self::into_reference)
    }

    pub(crate) async fn write_stream(
        store: Arc<dyn ObjectStore>,
        cursor: &mut impl BatchCursor<Key = K, Val = V>,
        schema: &str,
        limits: WriteLimits,
    ) -> Result<Vec<ObjectRef>> {
        Self::write_references(store, cursor, schema, (None, limits)).await
    }

    pub(crate) async fn write_stream_namespaced(
        store: Arc<dyn ObjectStore>,
        cursor: &mut impl BatchCursor<Key = K, Val = V>,
        schema: &str,
        target: (&str, WriteLimits),
    ) -> Result<Vec<ObjectRef>> {
        Self::write_references(store, cursor, schema, (Some(target.0), target.1)).await
    }

    async fn write_references(
        store: Arc<dyn ObjectStore>,
        cursor: &mut impl BatchCursor<Key = K, Val = V>,
        schema: &str,
        target: (Option<&str>, WriteLimits),
    ) -> Result<Vec<ObjectRef>> {
        let roots = Self::write_stream_resident(
            store,
            cursor,
            schema,
            target,
            Arc::new(BlockCache::new(0, 0)),
        )
        .await?;
        Ok(roots.into_iter().map(Self::into_reference).collect())
    }

    fn into_reference(self) -> ObjectRef {
        Arc::unwrap_or_clone(self.reference)
    }

    pub(crate) async fn write_resident(
        store: Arc<dyn ObjectStore>,
        batch: &Batch<K, V>,
        schema: &str,
        target: (Option<&str>, usize),
        cache: Arc<BlockCache>,
    ) -> Result<Self> {
        // This API returns one root; reject overflow rather than discard membership.
        let limits = WriteLimits {
            block_rows: target.1.min(super::format::MAX_BLOCK_ROWS),
            output_roots: 1,
            ..WriteLimits::default()
        };
        let mut objects = Self::write_stream_resident(
            store,
            &mut batch.cursor().await?,
            schema,
            (target.0, limits),
            cache,
        )
        .await?;
        objects.pop().context("single-root upload returned no object")
    }
}

#[path = "tests/block_target.rs"]
mod block_target;

mod tests {
    use super::*;
    use crate::engine::{reader::WriteLimits, tests::store::Store};
    use object_store::{ObjectStoreExt as _, path::Path};
    use std::sync::atomic::Ordering;
    #[tokio::test]
    async fn fresh_and_compacted_objects_need_no_read_back_but_cold_open_validates() -> Result<()> {
        let store = Arc::new(Store::default());
        let batch = Batch::from_updates([((1_i64, 2_i64), 3), ((4, 5), -1)])?;
        let cache = Arc::new(BlockCache::new(1_000_000, 100));
        let fresh = ObjectBatch::write_resident(
            store.clone(),
            &batch,
            "probe",
            (Some("pgderive/upload-v1/fresh"), 1),
            cache.clone(),
        )
        .await?;
        assert_eq!(store.puts.load(Ordering::SeqCst), 2);
        assert_eq!(store.reads.load(Ordering::SeqCst), 0);
        assert_eq!(fresh.cursor().await?.current().map(|(_, _, n)| n), Some(3));
        assert_eq!(store.reads.load(Ordering::SeqCst), 0);
        let compacted = ObjectBatch::write_stream_resident(
            store.clone(),
            &mut fresh.cursor().await?,
            "probe",
            (Some("pgderive/upload-v1/compact"), WriteLimits::default()),
            cache,
        )
        .await?;
        assert_eq!(store.reads.load(Ordering::SeqCst), 0);
        let root = compacted.first().context("missing compacted object")?.reference().clone();
        assert_eq!(
            ObjectBatch::<i64, i64>::open(store.clone(), root.clone(), "probe")
                .await?
                .cursor()
                .await?
                .current()
                .map(|(_, _, n)| n),
            Some(3)
        );
        // One root GET and one payload GET. Neither needs a separate HEAD.
        assert_eq!(store.reads.load(Ordering::SeqCst), 2);
        store.delete(&Path::from(root.path())).await?;
        assert!(ObjectBatch::<i64, i64>::open(store, root, "probe").await.is_err());
        Ok(())
    }
    #[tokio::test]
    async fn compressed_payloads_pay_uncompressed_cache_charge_on_both_upload_paths() -> Result<()>
    {
        let store = Arc::new(Store::default());
        let batch = Batch::from_updates([((1_i64, "x".repeat(100_000)), 1)])?;
        let cache = Arc::new(BlockCache::new(1000, 100));
        let fresh = ObjectBatch::write_resident(
            store.clone(),
            &batch,
            "payload",
            (None, 16),
            cache.clone(),
        )
        .await?;
        assert_eq!(cache.stats()?.entries, 0);
        let compacted = ObjectBatch::write_stream_resident(
            store.clone(),
            &mut fresh.cursor().await?,
            "payload",
            (None, WriteLimits::default()),
            cache.clone(),
        )
        .await?;
        assert_eq!(cache.stats()?.entries, 0);
        let root = compacted.first().context("missing compacted object")?.reference().clone();
        let cold =
            ObjectBatch::<i64, String>::open_with_cache(store, root, "payload", cache.clone())
                .await?;
        let _cursor = cold.cursor().await?;
        assert_eq!(cache.stats()?.entries, 0);
        Ok(())
    }
}
