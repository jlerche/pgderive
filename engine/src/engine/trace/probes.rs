//! Bounded run-head reuse for affected-key probes at one immutable boundary.
use super::{KeyCursor, MergedCursor, Run, TraceSnapshot};
use crate::engine::{
    Batch,
    reader::{BatchData, Cursor, KeyIdentity, ObjectBatch, PointRows, SelectedBlock},
};
use anyhow::{Context as _, Result};
use futures_util::{StreamExt as _, TryStreamExt as _, stream::FuturesOrdered};
use std::{collections::BTreeMap, sync::Arc};

// Limit simultaneous selected-run GETs, including oversized single-row pages.
pub(super) use crate::engine::reader::READ_CONCURRENCY;

type PageSlot<K, V> = Option<Box<SelectedBlock<K, V>>>;

/// Key probes retaining one reusable verified head per distinct reader.
///
/// Repeated reader occurrences keep their full weighted multiplicity.
/// Current and returned cursors can pin additional blocks independently.
/// Failed probes preserve the reusable heads.
pub struct KeyProbes<K: BatchData, V: BatchData> {
    runs: Vec<ProbeRun<K, V>>,
    slots: Vec<usize>,
    heads: Vec<Option<Cursor<K, V>>>,
    current: Option<LastProbe<K, V>>,
    cache: Option<super::cache::State>,
}
#[expect(
    clippy::redundant_pub_crate,
    reason = "resolved probes are internal capabilities, not public engine APIs"
)]
pub(crate) struct PreparedKey<K: BatchData, V: BatchData> {
    key: Arc<KeyIdentity<K>>,
    // A rejected run needs one empty slot. SelectedBlock::charge includes
    // the separately allocated descriptor and its owned tuple fences.
    pages: Vec<PageSlot<K, V>>,
    complete: Option<PointRows<K, V>>,
    ticket: Option<super::cache::Ticket>,
    collector_limit: usize,
}
impl<K: BatchData, V: BatchData> PreparedKey<K, V> {
    pub(crate) fn charge(&self) -> Result<usize> {
        let key = self.key.charge();
        let initial = self
            .pages
            .capacity()
            .checked_mul(std::mem::size_of::<PageSlot<K, V>>())
            .and_then(|slots| slots.checked_add(key))
            .and_then(|bytes| bytes.checked_add(std::mem::size_of::<Self>()))
            .context("prepared key slot charge overflow")?;
        let initial = initial
            .checked_add(self.complete.as_ref().map_or(0, |rows| rows.charge))
            .context("prepared complete key charge overflow")?;
        self.pages.iter().flatten().try_fold(initial, |total, page| {
            total.checked_add(page.charge()?).context("prepared key charge overflow")
        })
    }
}
enum ProbeRun<K: BatchData, V: BatchData> {
    Memory(Arc<Batch<K, V>>),
    Object(Arc<ObjectBatch<K, V>>),
}
struct LastProbe<K: BatchData, V: BatchData> {
    key: K,
    cursor: KeyCursor<K, V>,
}
impl<K: BatchData, V: BatchData> KeyProbes<K, V> {
    pub(super) fn new(snapshot: &TraceSnapshot<K, V>) -> Self {
        let cache = snapshot.logical_cache.clone();
        let mut runs = Vec::new();
        let mut paths = BTreeMap::<&str, (usize, Vec<usize>)>::new();
        let mut slots = Vec::with_capacity(snapshot.runs.len());
        for run in &snapshot.runs {
            let matching = if let Run::Object(batch) = run {
                paths.get(batch.reference().path()).and_then(|(first, rest)| {
                    std::iter::once(*first).chain(rest.iter().copied()).find(
                        |index| matches!(&runs[*index], ProbeRun::Object(prior) if batch.same_reader(prior)),
                    )
                })
            } else {
                None
            };
            let index = matching.unwrap_or_else(|| {
                let index = runs.len();
                runs.push(match run {
                    Run::Memory(batch) => ProbeRun::Memory(batch.clone()),
                    Run::Object(batch) => {
                        // Allocate overflow storage only when one path has multiple readers.
                        paths
                            .entry(batch.reference().path())
                            .and_modify(|(_, rest)| rest.push(index))
                            .or_insert_with(|| (index, Vec::new()));
                        ProbeRun::Object(Arc::new(batch.clone()))
                    }
                });
                index
            });
            slots.push(index);
        }
        let heads = vec![None; runs.len()];
        Self { runs, slots, heads, current: None, cache }
    }
    pub(crate) async fn prepare_key(&self, key: &K, allowance: usize) -> Result<PreparedKey<K, V>> {
        let identity = Arc::new(KeyIdentity::new(key)?);
        let (complete, ticket) = if let Some(cache) = &self.cache {
            let (rows, ticket) = cache.lookup(&identity, allowance)?;
            (rows, Some(ticket))
        } else {
            (None, None)
        };
        if complete.is_some() {
            return Ok(PreparedKey {
                key: identity,
                pages: Vec::new(),
                complete,
                ticket: None,
                collector_limit: 0,
            });
        }
        let ticket = ticket.filter(|_| !self.runs.is_empty());
        let mut pages = Vec::with_capacity(self.runs.len());
        for run in &self.runs {
            let page =
                if let ProbeRun::Object(batch) = run { batch.key_page(key).await? } else { None };
            pages.push(page.map(Box::new));
        }
        Ok(PreparedKey {
            key: identity,
            pages,
            complete: None,
            ticket,
            collector_limit: allowance.min(64 * 1024),
        })
    }
    // Reserve resolved pages in original key order; no second navigation lookup.
    pub(crate) fn plan_key(
        &self,
        key: &PreparedKey<K, V>,
        plans: &mut Vec<crate::engine::reader::ReadAhead>,
    ) -> Result<bool> {
        let mut admitted = true;
        for (index, (run, page)) in self.runs.iter().zip(&key.pages).enumerate() {
            let (ProbeRun::Object(batch), Some(page)) = (run, page) else { continue };
            if !self.heads[index].as_ref().is_some_and(|head| head.holds_block(batch, page.ordinal))
            {
                admitted &= batch.reserve_page(page, plans)?;
            }
        }
        Ok(admitted)
    }
    #[cfg(test)]
    pub(crate) async fn prefetch(&self, keys: &[&K]) -> Result<crate::engine::reader::ReadGuard> {
        let mut plans = Vec::new();
        for key in keys {
            self.plan_key(&self.prepare_key(key, 128 * 1024).await?, &mut plans)?;
        }
        crate::engine::reader::ReadAhead::load(plans).await
    }
    /// Pin a fresh exact-key cursor, reusing verified blocks across affected keys.
    ///
    /// # Errors
    /// Returns selected-block integrity/read or consolidated coefficient errors.
    pub async fn cursor(&mut self, key: &K) -> Result<KeyCursor<K, V>> {
        if let Some(previous) = &self.current
            && &previous.key == key
        {
            return Ok(previous.cursor.clone());
        }
        let prepared = self.prepare_key(key, 128 * 1024).await?;
        self.cursor_prepared(&prepared).await
    }
    // Join visits canonical keys once. Keep only heads selected for this key,
    // so disjoint runs cannot accumulate pinned decoded blocks across the tick.
    // Install the narrower retention set only after a successful probe.
    pub(crate) async fn cursor_releasing_unselected(&mut self, key: &K) -> Result<KeyCursor<K, V>> {
        let cursor = self.cursor(key).await?;
        for head in &mut self.heads {
            if head
                .as_ref()
                .is_none_or(|head| head.current().is_none_or(|(selected, _, _)| selected != key))
            {
                *head = None;
            }
        }
        self.current = None;
        Ok(cursor)
    }
    pub(crate) async fn cursor_prepared(
        &mut self,
        prepared: &PreparedKey<K, V>,
    ) -> Result<KeyCursor<K, V>> {
        let key = &prepared.key;
        if let Some(rows) = &prepared.complete {
            let mut cursor = MergedCursor::new(vec![Cursor::memory_key_reusing(
                rows.rows.clone(),
                key.key(),
                None,
            )]);
            cursor.find().await?;
            return Ok(KeyCursor::new(cursor, None, key.clone(), 0));
        }
        let mut selected = vec![None; prepared.pages.len()];
        // Preserve slot order and retain the old heads until every read succeeds.
        // Memory probes are synchronous. Only surviving pages need a read slot.
        let mut reads = FuturesOrdered::new();
        for (((run, head), page), slot) in
            self.runs.iter().zip(&self.heads).zip(&prepared.pages).zip(&mut selected)
        {
            let head = head.as_ref();
            match run {
                ProbeRun::Memory(batch) => {
                    *slot =
                        Some(Cursor::memory_key_reusing(batch.shared_entries(), key.key(), head));
                }
                ProbeRun::Object(batch) => {
                    let Some(page) = page.as_deref() else { continue };
                    if reads.len() == READ_CONCURRENCY {
                        reads.next().await.context("missing pending probe")??;
                    }
                    reads.push_back(async move {
                        *slot = Cursor::object_key_page(batch.clone(), key, page, head).await?;
                        Ok::<_, anyhow::Error>(())
                    });
                }
            }
        }
        reads.try_collect::<()>().await?;
        let mut cursors = Vec::new();
        for index in &self.slots {
            if let Some(cursor) = selected.get(*index).context("missing selected run head")?
                && cursor.current().is_some_and(|(found, _, _)| found == key.key())
            {
                cursors.push(cursor.clone());
            }
        }
        let mut cursor = MergedCursor::new(cursors);
        cursor.find().await?;
        let cursor =
            KeyCursor::new(cursor, prepared.ticket.clone(), key.clone(), prepared.collector_limit);
        for (head, selected) in self.heads.iter_mut().zip(selected) {
            if let Some(cursor) = selected {
                *head = Some(cursor);
            }
        }
        self.current = Some(LastProbe { key: key.key().clone(), cursor: cursor.clone() });
        Ok(cursor)
    }
}

#[cfg(test)]
mod retention_tests {
    use crate::engine::{
        Batch,
        reader::{BlockCache, ObjectBatch},
        trace::{Run, TraceSnapshot},
    };
    use anyhow::Result;
    use object_store::{ObjectStore, memory::InMemory};
    use std::sync::Arc;

    #[tokio::test]
    async fn failed_final_consolidation_retains_heads_and_last_successful_probe() -> Result<()> {
        let mut runs = Vec::new();
        for weight in [i64::MAX, 1] {
            runs.push(Run::Memory(Arc::new(Batch::from_updates([
                ((0_i64, 0_i64), 1),
                ((1, 1), weight),
            ])?)));
        }
        let trace = TraceSnapshot::from_runs(runs, 1, 1)?;
        let mut probes = trace.probes();
        let pinned = probes.cursor(&0).await?;
        assert_eq!(pinned.current(), Some((&0, &0, 2)));
        let heads = probes.heads.as_ptr();
        assert!(probes.cursor_releasing_unselected(&1).await.is_err());
        assert_eq!(probes.heads.as_ptr(), heads);
        assert!(probes.heads.iter().all(|head| {
            head.as_ref().and_then(crate::engine::reader::Cursor::current) == Some((&0, &0, 1))
        }));
        assert_eq!(probes.cursor(&0).await?.current(), Some((&0, &0, 2)));
        assert_eq!(pinned.current(), Some((&0, &0, 2)));
        Ok(())
    }

    #[tokio::test]
    async fn scoped_probes_release_disjoint_heads_and_preserve_failed_position() -> Result<()> {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let cache = Arc::new(BlockCache::new(0, 0));
        let mut runs = Vec::new();
        for key in 0..8_i64 {
            let batch = Batch::from_updates([((key, key), 1)])?;
            let reference = ObjectBatch::write(store.clone(), &batch, "ints", 1).await?;
            let object =
                ObjectBatch::open_with_cache(store.clone(), reference, "ints", cache.clone())
                    .await?;
            runs.push(Run::Object(object));
        }
        let trace = TraceSnapshot::from_runs(runs, 1, 1)?;
        let mut probes = trace.probes();
        let empty = probes.prepare_key(&9, 0).await?;
        let hit = probes.prepare_key(&2, 0).await?;
        assert_eq!(empty.pages.iter().flatten().count(), 0);
        assert_eq!(
            empty.charge()?,
            std::mem::size_of_val(&empty)
                + empty.key.charge()
                + empty.pages.capacity() * std::mem::size_of::<usize>()
        );
        let page = hit.pages[2].as_ref().ok_or_else(|| anyhow::anyhow!("missing page"))?;
        assert_eq!(hit.charge()?, empty.charge()? + page.charge()?);
        for key in 0..7 {
            let cursor = probes.cursor_releasing_unselected(&key).await?;
            assert_eq!(cursor.current(), Some((&key, &key, 1)));
            assert_eq!(probes.heads.iter().flatten().count(), 1);
            assert!(probes.current.is_none());
        }
        let Run::Object(last) = &trace.runs[7] else { anyhow::bail!("expected object") };
        crate::engine::tests::store::corrupt_block(store.as_ref(), last, 0).await?;
        assert!(probes.cursor_releasing_unselected(&7).await.is_err());
        assert_eq!(probes.heads.iter().flatten().count(), 1);
        assert_eq!(
            probes.heads[6].as_ref().and_then(crate::engine::reader::Cursor::current),
            Some((&6, &6, 1))
        );
        probes.cursor_releasing_unselected(&99).await?;
        assert!(probes.heads.iter().all(Option::is_none));
        assert_eq!(cache.stats()?.bytes, 0);
        Ok(())
    }
}
