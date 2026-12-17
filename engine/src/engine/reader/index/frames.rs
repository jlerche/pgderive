//! Exact authenticated compressed nodes; namespace-independent content identity.
use super::super::format::hash_matches;
use anyhow::{Result, ensure};
use std::sync::Arc;

pub(super) fn verify(digest: &str, length: u64, bytes: &[u8]) -> Result<()> {
    ensure!(u64::try_from(bytes.len())? == length, "index frame length mismatch");
    ensure!(hash_matches(bytes, digest), "index frame checksum mismatch");
    Ok(())
}
pub(in crate::engine::reader) type Identity = (String, u64);
#[derive(Debug)]
pub(super) struct Frames {
    pub(super) capacity: Option<crate::engine::capacity::Admission>,
    cache: foyer::Cache<Identity, Arc<Vec<u8>>>,
    bytes: usize,
    minimum: usize,
}
impl Frames {
    pub(super) fn new(bytes: usize, entries: usize) -> Self {
        let minimum = bytes.div_ceil(entries.max(1));
        let cache = foyer::Cache::builder(bytes.max(1))
            .with_shards(1)
            .with_eviction_config(foyer::LruConfig::default())
            .with_weighter(move |identity: &Identity, bytes: &Arc<Vec<u8>>| {
                Self::charge(identity, bytes.len()).max(minimum)
            })
            .build();
        Self { capacity: None, cache, bytes: if entries == 0 { 0 } else { bytes }, minimum }
    }
    const fn charge(identity: &Identity, length: usize) -> usize {
        length.saturating_add(identity.0.len()).saturating_add(256)
    }
    pub(super) fn stats(&self) -> (usize, usize) {
        (self.cache.usage(), self.cache.entries())
    }
    pub(super) fn get(&self, digest: &str, length: u64) -> Option<Arc<Vec<u8>>> {
        self.cache.get(&(digest.into(), length)).map(|entry| entry.value().clone())
    }
    pub(super) fn insert(&self, digest: &str, length: u64, bytes: Arc<Vec<u8>>) -> Result<()> {
        verify(digest, length, &bytes)?;
        self.admit((digest.into(), length), bytes, false)
    }
    pub(super) fn vacant(&self, identity: &Identity) -> bool {
        let Ok(len) = usize::try_from(identity.1) else { return false };
        Self::charge(identity, len).max(self.minimum)
            <= self.bytes.saturating_sub(self.cache.usage())
            && !self.cache.contains(identity)
    }
    pub(super) fn seed(&self, identity: Identity, bytes: Vec<u8>) -> Result<()> {
        // A corrupt speculative sibling must never fail a valid point lookup.
        if self.vacant(&identity) && verify(&identity.0, identity.1, &bytes).is_ok() {
            self.admit(identity, Arc::new(bytes), true)?;
        }
        Ok(())
    }
    fn admit(&self, identity: Identity, bytes: Arc<Vec<u8>>, speculative: bool) -> Result<()> {
        let charge = Self::charge(&identity, bytes.len()).max(self.minimum);
        if charge > self.bytes || self.cache.get(&identity).is_some() {
            return Ok(());
        }
        if let Some(pool) = &self.capacity {
            let admitted = if speculative {
                pool.try_admit(bytes.clone(), charge)?
            } else {
                pool.retain(bytes.clone(), charge)?
            };
            if !admitted {
                return Ok(());
            }
        }
        drop(self.cache.insert(identity, bytes));
        Ok(())
    }
    pub(super) fn reclaim(&self) {
        // Foyer 0.22.6 clear() drains entries without releasing their weight.
        self.cache.evict_all();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::reader::format::hash;

    #[test]
    fn redundant_and_oversized_frames_do_not_reclaim_live_caches() -> Result<()> {
        use crate::engine::{
            capacity::{Pool, Reclaim},
            reader::BlockCache,
        };
        let pool = Pool::new(4096, 4096)?;
        let tenant = pool.tenant("reader");
        let cache = Arc::new(
            BlockCache::new(16384, 8)
                .with_capacity(Some((tenant.clone(), pool.tenant("reader"))))?,
        );
        let owner: Arc<dyn Reclaim> = cache.clone();
        tenant.register(&owner)?;
        let frames = &cache.index.frames;
        let digest = hash(&[1; 2048]);
        frames.insert(&digest, 2048, Arc::new(vec![1; 2048]))?;
        let peak = pool.stats()?.peak;
        assert!(peak > 2048);
        let original = frames.get(&digest, 2048).map(|frame| Arc::downgrade(&frame));
        frames.insert(&digest, 2048, Arc::new(vec![1; 2048]))?;
        assert!(original.as_ref().and_then(std::sync::Weak::upgrade).is_some());
        assert!(frames.insert(&digest, 2048, Arc::new(vec![2; 2048])).is_err());
        let large = vec![2; 3000];
        let oversized = hash(&large);
        frames.insert(&oversized, 3000, Arc::new(large))?;
        assert!(frames.get(&oversized, 3000).is_none());
        assert!(original.as_ref().and_then(std::sync::Weak::upgrade).is_some());
        assert_eq!(pool.stats()?.peak, peak);
        Ok(())
    }

    #[test]
    fn only_authenticated_frames_are_retained_under_weight_and_entry_caps() -> Result<()> {
        let frames = Frames::new(4096, 2);
        for key in 0..64_u8 {
            let bytes = vec![key; 64];
            let digest = hash(&bytes);
            frames.insert(&digest, 64, Arc::new(bytes.clone()))?;
            assert_eq!(frames.get(&digest, 64), Some(Arc::new(bytes)));
            assert_eq!(frames.get(&digest, 63), None);
            let (bytes, entries) = frames.stats();
            assert!(bytes <= 4096);
            assert!(entries <= 2);
        }
        let before = frames.stats();
        assert!(frames.insert(&hash(&[1, 2]), 1, Arc::new(vec![1, 2])).is_err());
        assert!(frames.insert(&hash(&[1, 2]), 2, Arc::new(vec![2, 1])).is_err());
        assert_eq!(frames.stats(), before);
        for _ in 0..3 {
            frames.reclaim();
            assert_eq!(frames.stats(), (0, 0));
            for byte in [1, 2] {
                frames.insert(&hash(&[byte]), 1, Arc::new(vec![byte]))?;
            }
            assert_eq!(frames.stats(), (4096, 2));
        }
        let disabled = Frames::new(0, 0);
        disabled.insert(&hash(&[1]), 1, Arc::new(vec![1]))?;
        assert_eq!(disabled.stats(), (0, 0));
        Ok(())
    }
}
