use super::cache::SharedRows;
use super::object::Page;
use super::{BatchData, BlockCache, Entry, ObjectBatch, SelectedBlock};
use anyhow::{Result, ensure};
use std::{ops::Range, sync::Arc};

// A previously validated page can be searched without materializing every
// application value. Keep its offsets with the reusable head, never in the
// filter cache, so they disappear when the probe moves to another page.
pub(super) struct Indexed {
    decoded: Vec<u8>,
    spans: Vec<Range<usize>>,
}
impl Indexed {
    pub(super) fn new(decoded: Vec<u8>, count: usize) -> Result<Self> {
        let raw: Vec<&serde_json::value::RawValue> = serde_json::from_slice(&decoded)?;
        ensure!(raw.len() == count, "point page row count changed");
        let spans = raw
            .into_iter()
            .map(|row| {
                let start = row.get().as_ptr().addr() - decoded.as_ptr().addr();
                start..start + row.get().len()
            })
            .collect();
        Ok(Self { decoded, spans })
    }
    pub(super) const fn len(&self) -> usize {
        self.decoded.len()
    }
    pub(super) const fn charge(&self) -> usize {
        self.decoded.capacity() + self.spans.capacity() * std::mem::size_of::<Range<usize>>()
    }
    fn select<K: BatchData, V: BatchData>(
        &self,
        key: &K,
        cache: &BlockCache,
    ) -> Result<SharedRows<K, V>> {
        let mut count = 0;
        let raw = |index: usize| &self.decoded[self.spans[index].clone()];
        let mut low = 0;
        let mut high = self.spans.len();
        while low < high {
            let mid = low.midpoint(high);
            let ((candidate, _), _): Entry<K, serde::de::IgnoredAny> =
                serde_json::from_slice(raw(mid))?;
            count += 1;
            if candidate < *key {
                low = mid + 1;
            } else {
                high = mid;
            }
        }
        let mut rows = Vec::new();
        let mut bytes = 0;
        for i in low..self.spans.len() {
            let row: Entry<K, V> = serde_json::from_slice(raw(i))?;
            count += 1;
            // Keep the first greater tuple as the ordinary cursor stop.
            // Reaching the physical end can require continuing on the next page.
            let done = row.0.0 != *key;
            bytes += self.spans[i].len();
            rows.push(row);
            if done {
                break;
            }
        }
        cache.record_decode(0, count)?;
        let rows = Arc::new(rows);
        cache.pin(rows.clone(), bytes + rows.capacity() * std::mem::size_of::<Entry<K, V>>())?;
        Ok(rows)
    }
}

/// Forward cursor over sorted full identities. A cursor pins immutable input.
/// Object cursors keep one decoded block; failed loads retain the old position.
#[derive(Clone)]
pub struct Cursor<K: BatchData, V: BatchData> {
    batch: Option<Arc<ObjectBatch<K, V>>>,
    indexed: Option<Arc<Indexed>>,
    rows: SharedRows<K, V>,
    block: usize,
    position: usize,
    end: Option<K>,
}

impl<K: BatchData, V: BatchData> Cursor<K, V> {
    // Finalized Batch storage is canonical by construction. Opening a cursor
    // shares those verified rows; it never copies or rescans the run.
    pub(super) const fn memory(rows: SharedRows<K, V>) -> Self {
        Self { batch: None, indexed: None, rows, block: 0, position: 0, end: None }
    }

    pub(super) async fn object(mut batch: ObjectBatch<K, V>) -> Result<Self> {
        batch.cache = BlockCache::cursor(batch.cache.clone());
        let rows =
            if batch.block_count() == 0 { Arc::new(Vec::new()) } else { batch.read(0).await? };
        Ok(Self {
            batch: Some(Arc::new(batch)),
            indexed: None,
            rows,
            block: 0,
            position: 0,
            end: None,
        })
    }

    #[cfg(test)]
    pub(super) fn object_cache(&self) -> Option<&Arc<BlockCache>> {
        self.batch.as_ref().map(|batch| &batch.cache)
    }

    pub(crate) fn holds_block(&self, batch: &ObjectBatch<K, V>, block: usize) -> bool {
        self.block == block && self.batch.as_ref().is_some_and(|old| old.same_reader(batch))
    }

    // Only reusable, unconsumed probe heads are passed as `previous`.
    pub(crate) fn memory_key_reusing(
        rows: SharedRows<K, V>,
        key: &K,
        previous: Option<&Self>,
    ) -> Self {
        let position = Self::seek_reusing(&rows, key, previous);
        Self { batch: None, indexed: None, rows, block: 0, position, end: Some(key.clone()) }
    }

    fn seek_reusing(rows: &SharedRows<K, V>, key: &K, previous: Option<&Self>) -> usize {
        let start = previous
            .filter(|old| {
                Arc::ptr_eq(&old.rows, rows) && old.end.as_ref().is_some_and(|bound| bound < key)
            })
            .map_or(0, |old| old.position.min(rows.len()));
        crate::engine::search::advance(rows, start, |row| row.0.0 < *key)
    }

    pub(crate) async fn object_key_page(
        batch: Arc<ObjectBatch<K, V>>,
        identity: &super::KeyIdentity<K>,
        page: &SelectedBlock<K, V>,
        previous: Option<&Self>,
    ) -> Result<Option<Self>> {
        let key = identity.key();
        batch.validate_page(page)?;
        let block = page.ordinal;
        let loaded = if let Some(head) = previous.filter(|c| c.holds_block(&batch, block)) {
            head.indexed.clone().map_or_else(|| Page::Full(head.rows.clone()), Page::Indexed)
        } else {
            if !batch.may_contain_page(page, key)? {
                return Ok(None);
            }
            batch.load(&page.leaf, true, true).await?
        };
        let (rows, indexed) = match loaded {
            Page::Full(rows) => (rows, None),
            Page::Indexed(data) => (data.select(key, &batch.cache)?, Some(data)),
        };
        let position = Self::seek_reusing(&rows, key, previous);
        Ok(Some(Self {
            batch: Some(batch),
            indexed,
            rows,
            block,
            position,
            end: Some(key.clone()),
        }))
    }
    pub(crate) async fn object_range(
        batch: ObjectBatch<K, V>,
        lower: &K,
        upper: &K,
    ) -> Result<Option<Self>> {
        let Some(page) = batch.select_page(|last| last.0 < *lower).await? else {
            return Ok(None);
        };
        if page.leaf.block.first.0 > *upper {
            return Ok(None);
        }
        let block = page.ordinal;
        let rows = batch.read_page(&page).await?;
        let position = rows.partition_point(|row| row.0.0 < *lower);
        Ok(Some(Self {
            batch: Some(Arc::new(batch)),
            indexed: None,
            rows,
            block,
            position,
            end: Some(upper.clone()),
        }))
    }
    pub(crate) fn restrict_to_upper(&mut self, key: &K) {
        self.end = Some(key.clone());
    }
    /// Current key, full value, and signed coefficient; None means exhausted.
    #[must_use]
    pub fn current(&self) -> Option<(&K, &V, i64)> {
        self.rows
            .get(self.position)
            .filter(|row| self.end.as_ref().is_none_or(|key| &row.0.0 <= key))
            .map(|((key, value), weight)| (key, value, *weight))
    }

    /// Remaining verified rows in this block, honoring the inclusive upper bound.
    #[must_use]
    pub fn current_span(&self) -> &[Entry<K, V>] {
        let remaining = &self.rows[self.position..];
        let length = self
            .end
            .as_ref()
            .map_or(remaining.len(), |key| remaining.partition_point(|row| &row.0.0 <= key));
        &remaining[..length]
    }

    pub(crate) async fn advance_rows(&mut self, count: usize) -> Result<()> {
        anyhow::ensure!(count <= self.current_span().len(), "advance exceeds verified span");
        if count < self.rows.len() - self.position {
            self.position += count;
            return Ok(());
        }
        self.advance_span().await
    }

    /// Consume the current span, loading at most one following block.
    ///
    /// # Errors
    /// Returns corruption or GET errors without changing the prior position.
    pub async fn advance_span(&mut self) -> Result<()> {
        if let Some(batch) = &self.batch
            && self.block + 1 < batch.block_count()
        {
            let leaf = batch.leaf(self.block + 1).await?;
            if self.end.as_ref().is_some_and(|key| leaf.block.first.0 > *key) {
                self.position = self.rows.len();
                return Ok(());
            }
            self.rows = batch.read_leaf(&leaf, true).await?;
            self.indexed = None;
            self.block += 1;
            self.position = 0;
        } else {
            self.position = self.rows.len();
        }
        Ok(())
    }

    /// Advance one full tuple, loading at most one next object block.
    ///
    /// # Errors
    /// Returns corruption or GET errors without changing the prior position.
    pub async fn advance(&mut self) -> Result<()> {
        if self.position + 1 < self.rows.len() {
            self.position += 1;
            return Ok(());
        }
        self.advance_span().await
    }

    /// Seek to the first full tuple whose navigation key is >= key.
    /// Keys spanning blocks retain all their distinct values.
    ///
    /// # Errors
    /// Returns corruption or GET errors without changing the prior position.
    pub async fn seek_key(&mut self, key: &K) -> Result<()> {
        let (block, rows) = match &self.batch {
            None => (0, self.rows.clone()),
            Some(batch) => match batch.select_page(|last| last.0 < *key).await? {
                Some(page) => (page.ordinal, batch.read_page(&page).await?),
                None => (batch.block_count(), Arc::new(Vec::new())),
            },
        };
        let position = rows.partition_point(|row| row.0.0 < *key);
        self.rows = rows;
        self.indexed = None;
        self.block = block;
        self.position = position;
        Ok(())
    }
}
