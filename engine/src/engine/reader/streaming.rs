use super::{
    BatchCursor, BatchData, BlockCache, Entry, ObjectBatch, bounded,
    format::{Block, Pack, TARGET_OBJECT_BYTES, header_bytes, pack_bytes},
};
use anyhow::{Context, Result, ensure};
use object_store::ObjectStore;
use std::sync::Arc;

// A point read decodes a complete block. Bound its ordinary JSON payload so cache
// misses do not deserialize thousands of unrelated wide rows. A single larger
// row remains valid up to the caller's hard block budget.
mod merge;

pub(super) const TARGET_BLOCK_BYTES: usize = 16 * 1024;

/// Fixed encoded-byte and entry budgets for streaming immutable state output.
///
/// Total state size may exceed these budgets; complete canonical identities are
/// split into nonoverlapping immutable roots without changing their weights.
#[derive(Debug, Clone, Copy)]
pub struct WriteLimits {
    /// Maximum encoded block bytes, at most the codec's decoded 8 MiB limit.
    pub block_bytes: usize,
    /// Maximum complete rows per block, at most 65,536.
    pub block_rows: usize,
    /// Maximum root/index bytes, at most the codec's decoded 8 MiB limit.
    pub index_bytes: usize,
    /// Maximum resident block fences before flushing a root.
    pub index_blocks: usize,
    /// Maximum coarse output roots retained in memory for atomic publication.
    pub output_roots: usize,
}
impl Default for WriteLimits {
    fn default() -> Self {
        Self {
            block_bytes: bounded::MAX_BYTES,
            block_rows: 4096,
            index_bytes: bounded::MAX_BYTES,
            index_blocks: 4096,
            output_roots: 128,
        }
    }
}
impl WriteLimits {
    fn validate(self) -> Result<Self> {
        ensure!(
            self.block_bytes > 2
                && self.block_bytes <= bounded::MAX_BYTES
                && self.block_rows > 0
                && self.block_rows <= super::format::MAX_BLOCK_ROWS
                && self.index_bytes > 2
                && self.index_bytes <= bounded::MAX_BYTES
                && self.index_blocks > 0
                && self.output_roots > 0,
            "invalid streaming write limits"
        );
        Ok(self)
    }
}
struct Writer<K: BatchData, V: BatchData> {
    store: Arc<dyn ObjectStore>,
    namespace: Option<String>,
    schema: String,
    limits: WriteLimits,
    rows: Vec<Entry<K, V>>,
    row: Vec<u8>,
    decoded: Vec<u8>,
    blocks: Vec<Block<(K, V)>>,
    fence_bytes: usize,
    header_bytes: usize,
    payload: super::packing::Payload,
    payload_pack: Option<usize>,
    reused: Vec<usize>,
    packs: Vec<Pack>,
    pack_bytes: usize,
    resident: Vec<ObjectBatch<K, V>>,
    cache: Arc<BlockCache>,
    previous: Option<(K, V)>,
}
impl<K: BatchData, V: BatchData> ObjectBatch<K, V> {
    /// Stream canonical rows into bounded roots and retain their validated metadata.
    /// A supplied namespace must belong to a live upload reservation. Partial
    /// uploads remain unpublished on error. Retry from a fresh pinned cursor.
    pub(crate) async fn write_stream_resident(
        store: Arc<dyn ObjectStore>,
        cursor: &mut impl BatchCursor<Key = K, Val = V>,
        schema: &str,
        target: (Option<&str>, WriteLimits),
        cache: Arc<BlockCache>,
    ) -> Result<Vec<Self>> {
        let mut writer = Writer::new(&store, schema, target, cache)?;
        while cursor.current().is_some() {
            if let Some(span) = cursor.current_span() {
                ensure!(!span.is_empty(), "empty span at current tuple");
                for row in span {
                    writer.push(row.clone()).await?;
                }
                cursor.advance_span().await?;
            } else if let Some((key, value, weight)) = cursor.current() {
                writer.push(((key.clone(), value.clone()), weight)).await?;
                cursor.advance().await?;
            }
        }
        writer.finish(&store).await
    }
}
impl<K: BatchData, V: BatchData> Writer<K, V> {
    fn new(
        store: &Arc<dyn ObjectStore>,
        schema: &str,
        target: (Option<&str>, WriteLimits),
        cache: Arc<BlockCache>,
    ) -> Result<Self> {
        let (namespace, limits) = target;
        if let Some(namespace) = namespace {
            ensure!(
                super::object::valid_namespace(namespace),
                "invalid streaming upload namespace"
            );
        }
        ensure!(!schema.is_empty(), "empty streaming batch schema");
        Ok(Self {
            store: super::object::scoped_store(store, namespace),
            namespace: namespace.map(str::to_owned),
            payload: super::packing::Payload::new(cache.upload.clone()),
            cache,
            schema: schema.into(),
            limits: limits.validate()?,
            rows: Vec::new(),
            row: Vec::new(),
            decoded: Vec::new(),
            blocks: Vec::new(),
            fence_bytes: 0,
            header_bytes: header_bytes(schema)?,

            payload_pack: None,
            reused: Vec::new(),
            packs: Vec::new(),
            pack_bytes: pack_bytes()? + namespace.map_or(0, |namespace| namespace.len() + 1),
            resident: Vec::new(),
            previous: None,
        })
    }
    async fn finish(mut self, store: &Arc<dyn ObjectStore>) -> Result<Vec<ObjectBatch<K, V>>> {
        self.flush_block().await?;
        self.flush_root().await?;
        if let Some(namespace) = &self.namespace {
            for batch in &mut self.resident {
                Arc::make_mut(&mut batch.reference).qualify(namespace)?;
                batch.store = store.clone();
            }
        }
        Ok(self.resident)
    }

    async fn push(&mut self, row: Entry<K, V>) -> Result<()> {
        super::work::spend(0).await;
        ensure!(
            row.1 != 0 && self.previous().is_none_or(|previous| previous < &row.0),
            "noncanonical streaming input"
        );
        self.row.clear();
        self.row.push(super::format::RECORD);
        bounded::append(&mut self.row, &row)?;
        // One record separator per row and one final newline. Both buffers
        // are bounded by MAX_BYTES, so adding their lengths cannot overflow.
        let bytes = self.row.len() + 1;
        ensure!(
            bytes <= self.limits.block_bytes,
            crate::engine::execution::CapacityExceeded("streaming row exceeds block byte limit")
        );
        super::work::spend(bytes).await;
        if self.rows.len() == self.limits.block_rows
            || (!self.rows.is_empty()
                && self.decoded.len() + bytes > self.limits.block_bytes.min(TARGET_BLOCK_BYTES))
        {
            self.flush_block().await?;
        }
        if self.decoded.is_empty() {
            std::mem::swap(&mut self.decoded, &mut self.row);
        } else {
            self.decoded.extend_from_slice(&self.row);
        }
        self.previous = None;
        self.rows.push(row);
        Ok(())
    }
    fn previous(&self) -> Option<&(K, V)> {
        self.rows.last().map(|row| &row.0).or(self.previous.as_ref())
    }
    async fn flush_block(&mut self) -> Result<()> {
        if self.rows.is_empty() {
            return Ok(());
        }
        super::work::spend(0).await;
        self.decoded.push(b'\n');
        let decoded = &self.decoded;
        ensure!(decoded.len() <= self.limits.block_bytes, "streaming block exceeds budget");
        super::work::spend(decoded.len()).await;
        let encoded = self.payload.compress(decoded)?;
        let mut block = super::format::describe_block(&self.rows, &encoded)?;
        let first_fence = self.fence_charge(&block)?;
        let next =
            self.payload.len().checked_add(encoded.len()).context("packed object size overflow")?;
        let new_pack = !self.payload.is_empty() && next > TARGET_OBJECT_BYTES;
        block.pack =
            if new_pack { self.packs.len() } else { self.payload_pack.unwrap_or(self.packs.len()) };
        block.offset = if new_pack { 0 } else { u64::try_from(self.payload.len())? };
        let mut bytes = self.fence_charge(&block)?;
        let minimum = self
            .header_bytes
            .checked_add(self.pack_bytes)
            .and_then(|n| n.checked_add(first_fence))
            .context("streaming fence size overflow")?;
        if minimum > self.limits.index_bytes {
            let mut single = block.clone();
            single.pack = 0;
            single.offset = 0;
            let digest = "0".repeat(64);
            let pack = Pack {
                path: self.data_pack_path(&digest),
                bytes: u64::try_from(bounded::MAX_BYTES)?,
            };
            let (root, packed) = super::index::build(
                &self.schema,
                self.limits.index_bytes,
                &[pack],
                &[single],
                self.cache.upload.clone(),
            )
            .await?;
            ensure!(
                bounded::encoded_len(&root)? <= self.limits.index_bytes
                    && packed.len() <= self.limits.index_bytes,
                crate::engine::execution::CapacityExceeded("streaming fence exceeds index budget")
            );
        }
        if !self.blocks.is_empty()
            && (self.blocks.len() == self.limits.index_blocks
                || self.index_size(
                    bytes,
                    self.packs.len() + usize::from(self.payload_pack.is_none() || new_pack),
                )? > self.limits.index_bytes)
        {
            self.flush_root().await?;
            block.pack = 0;
            block.offset = 0;
            bytes = first_fence;
        } else if new_pack {
            self.flush_pack().await?;
        }
        if self.payload_pack.is_none() {
            self.payload_pack = Some(self.packs.len());
            self.packs.push(self.placeholder_pack()?);
        }
        block.pack = self.payload_pack.context("missing pending data pack")?;
        self.payload.merge(encoded)?;
        // The completed pack supplies the compressed cache. Keep only
        // the verified synopsis and the order boundary while streaming.
        self.cache.remember_keys(&self.schema, &block.hash, &self.rows)?;
        self.previous = self.rows.pop().map(|row| row.0);
        self.rows.clear();
        self.fence_bytes =
            self.fence_bytes.checked_add(bytes).context("streaming fence bytes overflow")?;
        self.blocks.push(block);
        self.decoded.clear();
        self.decoded.shrink_to(TARGET_BLOCK_BYTES);
        Ok(())
    }
    fn fence_charge(&self, block: &Block<(K, V)>) -> Result<usize> {
        // Leaf payload plus repeated boundary fences through the bounded tree.
        bounded::encoded_len(block)?
            .checked_mul(3)
            .and_then(|bytes| bytes.checked_add(self.pack_bytes))
            .and_then(|bytes| bytes.checked_add(128))
            .context("index fence charge overflow")
    }
    fn index_size(&self, fence: usize, packs: usize) -> Result<usize> {
        packs
            .checked_mul(self.pack_bytes + 1)
            .and_then(|n| n.checked_add(self.header_bytes))
            .and_then(|n| n.checked_add(self.fence_bytes))
            .and_then(|n| n.checked_add(fence))
            .and_then(|n| n.checked_add(self.blocks.len()))
            .context("streaming index size overflow")
    }
    fn data_pack_path(&self, digest: &str) -> String {
        self.namespace.as_ref().map_or_else(
            || format!("pgderive/pack/{digest}"),
            |namespace| format!("{namespace}/pgderive/pack/{digest}"),
        )
    }
    async fn flush_pack(&mut self) -> Result<()> {
        if self.payload.is_empty() {
            return Ok(());
        }
        super::work::spend(self.payload.len()).await;
        let bytes = self.payload.take();
        let (mut pack, offset, uploaded) = super::packing::put(&self.store, bytes).await?;
        let index = self.payload_pack.take().context("missing pending data pack")?;
        for block in &mut self.blocks {
            if block.pack == index {
                block.offset =
                    block.offset.checked_add(offset).context("shared pack offset overflow")?;
                if let Some(cache) = &self.cache.encoded {
                    let range = block.range()?;
                    let bytes = uploaded
                        .get(usize::try_from(range.start)?..usize::try_from(range.end)?)
                        .context("block exceeds uploaded pack")?;
                    super::work::spend(bytes.len()).await;
                    cache.seed(&block.hash, bytes).await;
                }
            }
        }
        pack.path = self.data_pack_path(pack.digest());
        // Sibling payloads share the same cache. Only the leading writer
        // admits the completed immutable pack, under its qualified path.
        if offset == 0 {
            self.cache.ranges.warm(&pack, &uploaded).await?;
        }
        *self.packs.get_mut(index).context("missing pending pack slot")? = pack;
        Ok(())
    }
    fn placeholder_pack(&self) -> Result<Pack> {
        let digest = "0".repeat(64);
        Ok(Pack {
            path: self.data_pack_path(&digest),
            bytes: u64::try_from(super::compression::STORED_LIMIT)?,
        })
    }
    async fn reuse(&mut self, leaf: super::index::Leaf<(K, V)>) -> Result<()> {
        super::work::spend(0).await;
        leaf.pack.validate()?;
        leaf.block.validate_address()?;
        ensure!(
            self.previous().is_none_or(|previous| previous < &leaf.block.first),
            "noncanonical reused block"
        );
        self.flush_block().await?;
        let mut block = leaf.block;
        let pack_charge = bounded::encoded_len(&leaf.pack)?;
        let bytes = self
            .fence_charge(&block)?
            .checked_add(pack_charge)
            .context("reused fence charge overflow")?;
        super::work::spend(bytes).await;
        ensure!(
            self.header_bytes
                .checked_add(bytes)
                .is_some_and(|bytes| bytes <= self.limits.index_bytes),
            crate::engine::execution::CapacityExceeded("reused fence exceeds index budget")
        );
        if !self.blocks.is_empty()
            && (self.blocks.len() == self.limits.index_blocks
                || self.index_size(bytes, self.packs.len() + 1)? > self.limits.index_bytes)
        {
            self.flush_root().await?;
        }
        block.pack =
            if let Some(index) = self.packs.iter().position(|pack| pack.path == leaf.pack.path) {
                index
            } else {
                let index = self.packs.len();
                self.packs.push(leaf.pack);
                index
            };
        self.fence_bytes =
            self.fence_bytes.checked_add(bytes).context("reused fence bytes overflow")?;
        self.previous = Some(block.last.clone());
        self.reused.push(self.blocks.len());
        self.blocks.push(block);
        Ok(())
    }
    // Only the completed root tells us which source packs remain dense.
    // Copy verified resident blocks even if another block is cold. Each
    // relocated block can then use the new pack without reading the old one.
    // Cap copied bytes at three times both the new payload and the unused
    // space in each input pack. Never open an additional PUT for relocation.
    // The ordinal list is bounded by the writer's index block limit.
    async fn repack(&mut self) -> Result<()> {
        const MAX_AMPLIFICATION: usize = 4;
        if self.reused.is_empty() {
            return Ok(());
        }
        let live = super::index::live_bytes(&self.packs, &self.blocks)?;
        let limit = self.payload.len().saturating_mul(MAX_AMPLIFICATION).min(TARGET_OBJECT_BYTES);
        for ordinal in self.reused.drain(..) {
            super::work::spend(0).await;
            let block = &mut self.blocks[ordinal];
            let pack = &self.packs[block.pack];
            let range = block.range()?;
            if let Some(target) = self.payload_pack
                && live[block.pack]
                    <= pack.bytes - pack.bytes.div_ceil(u64::try_from(MAX_AMPLIFICATION)?)
                && usize::try_from(block.length)? <= limit.saturating_sub(self.payload.len())
                && let Some(bytes) = self.payload.resident(&self.cache.ranges, pack, &range)?
            {
                super::work::spend(bytes.len()).await;
                if !super::format::hash_matches(&bytes, &block.hash) {
                    self.cache.invalidate_block(pack, &range)?;
                    anyhow::bail!("repack checksum mismatch");
                }
                let offset = u64::try_from(self.payload.len())?;
                if self.payload.try_append(&bytes)? {
                    block.pack = target;
                    block.offset = offset;
                    continue;
                }
            }
            crate::engine::execution::service::retained(block.length);
        }
        Ok(())
    }
    async fn flush_root(&mut self) -> Result<()> {
        let roots = self.resident.len();
        if self.blocks.is_empty() && roots != 0 {
            return Ok(());
        }
        ensure!(
            roots < self.limits.output_roots,
            crate::engine::execution::CapacityExceeded("streaming output root limit exceeded")
        );
        let generated = self.reused.is_empty();
        self.repack().await?;
        self.flush_pack().await?;
        super::work::spend(self.fence_bytes).await;
        let packs = std::mem::take(&mut self.packs);
        let blocks = std::mem::take(&mut self.blocks);
        let rows = super::format::row_count(&blocks)?;
        let max_weight = blocks.iter().map(|block| block.max_weight).max().unwrap_or(0);
        let (reference, index, head) = ObjectBatch::<K, V>::upload_index(
            &self.store,
            &self.schema,
            (packs, blocks),
            self.limits.index_bytes,
            &self.cache,
        )
        .await?;
        self.resident.push(ObjectBatch {
            store: self.store.clone(),
            reference: Arc::new(reference),
            rows,
            max_weight,
            canonical_pack: generated && index.pack.is_some(),
            index: Arc::new(index),
            head,
            cache: self.cache.clone(),
            span: None,
        });
        self.fence_bytes = 0;
        Ok(())
    }
}

#[cfg(test)]
#[path = "tests/streaming.rs"]
mod tests;
