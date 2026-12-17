//! One bounded logical-key cache across physical trace representations.
use super::Run;
use crate::engine::reader::{BatchData, BlockCache};
use crate::engine::reader::{CacheScope, Entry, PointRows, Points};
use crate::engine::{
    Batch,
    execution::{CapacityExceeded, record_size},
};
use anyhow::{Result, anyhow};
use std::sync::{Arc, Mutex};

type Lookup<K, V> = (Option<PointRows<K, V>>, Option<Ticket>);

#[derive(Clone, Debug)]
pub(super) struct State {
    tag: Arc<()>,
    head: Arc<Mutex<Head>>,
    points: Arc<Points>,
}
#[derive(Debug)]
struct Head {
    tag: Arc<()>,
    scope: CacheScope,
    populated: bool,
}
impl Head {
    fn clear(&mut self) {
        self.scope = CacheScope::new();
        self.populated = false;
    }
}
pub(super) struct Ticket {
    state: State,
    scope: CacheScope,
}
impl State {
    pub(super) fn new(cache: &BlockCache) -> Option<Self> {
        if !cache.admits_points() {
            return None;
        }
        let tag = Arc::new(());
        Some(Self {
            head: Arc::new(Mutex::new(Head {
                tag: tag.clone(),
                scope: CacheScope::new(),
                populated: false,
            })),
            tag,
            points: cache.logical_points(),
        })
    }
    pub(super) fn lookup<K: BatchData, V: BatchData>(
        &self,
        key: &K,
        allowance: usize,
    ) -> Result<Lookup<K, V>> {
        let mut head = self.head.lock().map_err(|_| anyhow!("trace cache lock poisoned"))?;
        if !Arc::ptr_eq(&head.tag, &self.tag) {
            head.tag = self.tag.clone();
            head.clear();
        }
        let rows = self.points.get(&head.scope, key, allowance).inspect_err(|_| head.clear())?;
        if rows.is_some() {
            self.points.record_hit();
            return Ok((rows, None));
        }
        let scope = head.scope.clone();
        drop(head);
        let ticket = Ticket { state: self.clone(), scope };
        Ok((None, Some(ticket)))
    }
    pub(super) fn append<K: BatchData, V: BatchData>(&self, added: &[Run<K, V>]) -> Result<Self> {
        let tag = Arc::new(());
        let mut head = self.head.lock().map_err(|_| anyhow!("trace cache lock poisoned"))?;
        match (Arc::ptr_eq(&head.tag, &self.tag), added) {
            (true, [Run::Memory(batch)]) => {
                if head.populated {
                    // An earlier key may already have changed. Retire the scope on error.
                    self.update(&head.scope, batch).inspect_err(|_| head.clear())?;
                }
            }
            (true, []) => {}
            // Multiple runs can have wider intermediate coefficients than their
            // final consolidated result. Rebuild their keys from the complete trace.
            _ => head.clear(),
        }
        head.tag = tag.clone();
        drop(head);
        Ok(Self { tag, head: self.head.clone(), points: self.points.clone() })
    }
    fn update<K: BatchData, V: BatchData>(
        &self,
        scope: &CacheScope,
        batch: &Batch<K, V>,
    ) -> Result<()> {
        let rows = batch.shared_entries();
        for group in rows.chunk_by(|a, b| a.0.0 == b.0.0) {
            let key = &group[0].0.0;
            let Some(prior) = self.points.get::<K, V>(scope, key, 64 * 1024)? else { continue };
            if let Err(error) = record_size(&group, 64 * 1024) {
                if error.is::<CapacityExceeded>() {
                    self.points.discard::<K, V>(scope, key);
                    continue;
                }
                return Err(error);
            }
            let merged = crate::engine::zset::merge_canonical(&prior.rows, group)?;
            self.points.insert(scope, key, Arc::new(merged))?;
        }
        Ok(())
    }
}
impl Ticket {
    pub(super) fn remember<K: BatchData, V: BatchData>(
        &self,
        rows: Vec<Entry<K, V>>,
    ) -> Result<()> {
        let rows = Arc::new(rows);
        let Some(((key, _), _)) = rows.first() else { return Ok(()) };
        let mut head = self.state.head.lock().map_err(|_| anyhow!("trace cache lock poisoned"))?;
        if !Arc::ptr_eq(&head.tag, &self.state.tag) || head.scope != self.scope {
            return Ok(());
        }
        let admitted = self
            .state
            .points
            .insert(&self.scope, key, rows.clone())
            .inspect_err(|_| head.clear())?;
        head.populated |= admitted;
        drop(head);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::{Deserialize, Serialize};
    use std::sync::atomic::{AtomicUsize, Ordering};
    static HASHES: AtomicUsize = AtomicUsize::new(0);
    #[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
    struct Counted(i64);
    impl std::hash::Hash for Counted {
        fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
            HASHES.fetch_add(1, Ordering::Relaxed);
            self.0.hash(state);
        }
    }
    #[test]
    fn unpopulated_lineages_skip_key_hashing_until_successful_admission() -> anyhow::Result<()> {
        let state = State::new(&BlockCache::new(4096, 8))
            .ok_or_else(|| anyhow::anyhow!("cache disabled"))?;
        let run = Run::Memory(Arc::new(Batch::from_updates([((Counted(1), 1_i64), 1)])?));
        HASHES.store(0, Ordering::Relaxed);
        let next = state.append(std::slice::from_ref(&run))?;
        assert_eq!(HASHES.load(Ordering::Relaxed), 0);
        assert!(!next.head.lock().map_err(|_| anyhow::anyhow!("cache poisoned"))?.populated);
        assert!(!Arc::ptr_eq(&state.tag, &next.tag));
        let key = Counted(1);
        let (_, ticket) = next.lookup::<Counted, i64>(&key, 4096)?;
        ticket
            .ok_or_else(|| anyhow!("missing ticket"))?
            .remember(vec![((Counted(1), 1_i64), 1)])?;
        assert!(next.head.lock().map_err(|_| anyhow::anyhow!("cache poisoned"))?.populated);
        HASHES.store(0, Ordering::Relaxed);
        let latest = next.append(&[run])?;
        assert!(HASHES.load(Ordering::Relaxed) > 0);
        let (rows, ticket) = latest.lookup::<Counted, i64>(&key, 4096)?;
        assert!(ticket.is_none());
        assert_eq!(rows.ok_or_else(|| anyhow::anyhow!("missing updated key"))?.rows[0].1, 2);
        let _ = state.lookup::<Counted, i64>(&key, 4096)?;
        assert!(!state.head.lock().map_err(|_| anyhow::anyhow!("cache poisoned"))?.populated);
        Ok(())
    }
    #[test]
    fn failed_update_discards_changes_to_the_prior_cache_scope() -> Result<()> {
        #[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize)]
        struct Failable(i64);
        impl Serialize for Failable {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                if self.0 == 2 {
                    return Err(serde::ser::Error::custom("value cannot be encoded"));
                }
                serializer.serialize_i64(self.0)
            }
        }
        let cache = BlockCache::new(4096, 8);
        let state = State::new(&cache).ok_or_else(|| anyhow!("cache disabled"))?;
        for key in [1_i64, 2] {
            let (_, ticket) = state.lookup::<i64, Failable>(&key, 4096)?;
            ticket
                .ok_or_else(|| anyhow!("missing ticket"))?
                .remember(vec![((key, Failable(0)), 1)])?;
            assert!(state.lookup::<i64, Failable>(&key, 4096)?.0.is_some());
        }
        assert_eq!(cache.stats()?.point_entries, 2);
        // Retract the first entry before the second update fails serialization.
        let run = Run::Memory(Arc::new(Batch::from_updates([
            ((1_i64, Failable(0)), -1),
            ((2, Failable(2)), 1),
        ])?));
        let err = state.append(&[run]).err().ok_or_else(|| anyhow!("cache update succeeded"))?;
        assert!(err.to_string().contains("value cannot be encoded"));
        assert!(state.lookup::<i64, Failable>(&1, 4096)?.0.is_none());
        assert!(state.lookup::<i64, Failable>(&2, 4096)?.0.is_none());
        Ok(())
    }
}
