//! Disposable negative-only key synopses survive decoded page eviction.
pub(in crate::engine::reader) type Identity = (std::any::TypeId, [u8; 32]);
use crate::engine::reader::BatchData;
use anyhow::{Context as _, Result};
use sha2::{Digest as _, Sha256};
use std::sync::Arc;
use std::{
    collections::{BTreeMap, VecDeque},
    hash::{Hash, Hasher},
    sync::Mutex,
};

// Bind exclusions to the verified tuple fences and statistics without pinning
// two full application rows per cached page.
pub(in crate::engine::reader) fn identity<T: serde::Serialize + 'static>(
    schema: &str,
    leaf: &crate::engine::reader::index::Leaf<T>,
) -> Result<Identity> {
    let page = if let Some(page) = leaf.fingerprint.get() {
        *page
    } else {
        let block = &leaf.block;
        let page =
            fingerprint(&block.hash, &block.first, &block.last, block.rows, block.max_weight)?;
        *leaf.fingerprint.get_or_init(|| page)
    };
    Ok(scoped::<T>(schema, page))
}
fn scoped<T: 'static>(schema: &str, page: [u8; 32]) -> Identity {
    let digest = Sha256::new().chain_update(page).chain_update(schema.as_bytes());
    (std::any::TypeId::of::<T>(), digest.finalize().into())
}
fn fingerprint<T: serde::Serialize>(
    hash: &str,
    first: &T,
    last: &T,
    rows: usize,
    max_weight: u64,
) -> Result<[u8; 32]> {
    let mut digest = Sha256::new();
    serde_json::to_writer(&mut digest, &(hash, first, last, rows, max_weight))?;
    Ok(digest.finalize().into())
}
#[derive(Debug, Clone)]
pub(super) struct Bloom {
    bits: Vec<u64>,
}
impl Bloom {
    pub(super) fn new<K: BatchData, V: BatchData>(
        rows: &[crate::engine::reader::Entry<K, V>],
    ) -> Result<Self> {
        let words = rows.len().checked_mul(10).context("filter size overflow")?.div_ceil(64).max(1);
        let mut bloom = Self { bits: vec![0; words] };
        for ((key, _), _) in rows {
            for (word, mask) in bloom.positions(key)? {
                bloom.bits[word] |= mask;
            }
        }
        Ok(bloom)
    }
    // At ten bits per row, ln(2) * 10 rounds to seven probes. Space the
    // six-bit mask selectors around one hash without overlapping them.
    fn positions(&self, key: &impl Hash) -> Result<[(usize, u64); 7]> {
        let mut hasher = std::hash::DefaultHasher::new();
        key.hash(&mut hasher);
        let hash = hasher.finish();
        let words = u64::try_from(self.bits.len())?;
        let mut result = [(0, 0); 7];
        for (rotation, slot) in [0, 9, 18, 27, 36, 45, 54].into_iter().zip(&mut result) {
            let bit = hash.rotate_left(rotation);
            *slot = (usize::try_from((bit >> 6) % words)?, 1_u64 << (bit % 64));
        }
        Ok(result)
    }
    fn contains(&self, key: &impl Hash) -> Result<bool> {
        Ok(self.positions(key)?.into_iter().all(|(word, mask)| self.bits[word] & mask != 0))
    }
}
#[derive(Debug)]
struct Cached {
    bloom: Arc<Bloom>,
    charge: usize,
    referenced: bool,
}
#[derive(Debug, Default)]
struct State {
    entries: BTreeMap<Identity, Cached>,
    clock: VecDeque<Identity>,
    bytes: usize,
    rejected: u64,
    eviction_steps: u64,
}
#[derive(Debug)]
pub(super) struct Filters {
    pub(super) capacity: Option<crate::engine::capacity::Admission>,
    bytes: usize,
    entries: usize,
    state: Mutex<State>,
}
impl Filters {
    pub(super) fn new(bytes: usize, entries: usize) -> Self {
        Self {
            capacity: None,
            bytes: bytes / 4,
            entries: entries.saturating_mul(16),
            state: Mutex::default(),
        }
    }
    pub(super) const fn enabled(&self) -> bool {
        self.bytes > 0 && self.entries > 0
    }
    pub(super) fn verified(&self, identity: &Identity) -> Result<bool> {
        let state = self.state.lock().map_err(|_| anyhow::anyhow!("filter lock poisoned"))?;
        Ok(state.entries.contains_key(identity))
    }
    pub(super) fn contains(&self, identity: &Identity, key: &impl Hash) -> Result<bool> {
        let mut state = self.state.lock().map_err(|_| anyhow::anyhow!("filter lock poisoned"))?;
        let Some(entry) = state.entries.get_mut(identity) else {
            return Ok(true);
        };
        entry.referenced = true;
        let bloom = entry.bloom.clone();
        drop(state);
        if bloom.contains(key)? {
            return Ok(true);
        }
        let mut state = self.state.lock().map_err(|_| anyhow::anyhow!("filter lock poisoned"))?;
        state.rejected = state.rejected.saturating_add(1);
        drop(state);
        Ok(false)
    }
    pub(super) fn remember<K: BatchData, V: BatchData>(
        &self,
        schema: &str,
        hash: &str,
        rows: &[crate::engine::reader::Entry<K, V>],
    ) -> Result<()> {
        if !self.enabled() {
            return Ok(());
        }
        let page = fingerprint(
            hash,
            &rows.first().context("empty filter page")?.0,
            &rows.last().context("empty filter page")?.0,
            rows.len(),
            rows.iter().map(|(_, weight)| weight.unsigned_abs()).max().unwrap_or(0),
        )?;
        let identity = scoped::<(K, V)>(schema, page);
        if self.verified(&identity)? {
            return Ok(());
        }
        self.insert_shared(identity, Arc::new(Bloom::new(rows)?))
    }
    fn insert_shared(&self, identity: Identity, bloom: Arc<Bloom>) -> Result<()> {
        let charge = std::mem::size_of::<(Identity, Identity, Cached)>()
            .checked_add(std::mem::size_of::<Bloom>() + 2 * std::mem::size_of::<usize>())
            .and_then(|n| n.checked_add(bloom.bits.capacity().checked_mul(8)?))
            .context("filter cache charge overflow")?;
        if charge > self.bytes || self.entries == 0 {
            return Ok(());
        }
        if let Some(pool) = &self.capacity
            && !pool.retain(bloom.clone(), charge)?
        {
            return Ok(());
        }
        let mut state = self.state.lock().map_err(|_| anyhow::anyhow!("filter lock poisoned"))?;
        if state.entries.contains_key(&identity) {
            return Ok(());
        }
        while state.bytes > self.bytes - charge || state.entries.len() >= self.entries {
            evict(&mut state)?;
        }
        state.clock.push_back(identity);
        state.entries.insert(identity, Cached { bloom, charge, referenced: false });
        state.bytes += charge;
        drop(state);
        Ok(())
    }
    pub(super) fn promote(&self, parent: &Self) -> Result<()> {
        let (clock, mut entries) = {
            let mut state =
                self.state.lock().map_err(|_| anyhow::anyhow!("filter lock poisoned"))?;
            state.bytes = 0;
            (std::mem::take(&mut state.clock), std::mem::take(&mut state.entries))
        };
        for identity in clock {
            let entry = entries.remove(&identity).context("filter promotion lost entry")?;
            parent.insert_shared(identity, entry.bloom)?;
        }
        Ok(())
    }
    pub(super) fn stats(&self) -> Result<(usize, usize, u64, u64)> {
        let state = self.state.lock().map_err(|_| anyhow::anyhow!("filter lock poisoned"))?;
        Ok((state.bytes, state.entries.len(), state.rejected, state.eviction_steps))
    }
}

// Sweep in admission order. Ordering the clock by content hash lets a
// newly admitted page jump directly in front of the eviction hand.
fn evict(state: &mut State) -> Result<()> {
    loop {
        state.eviction_steps = state.eviction_steps.saturating_add(1);
        let key = state.clock.pop_front().context("filter eviction without entries")?;
        let entry = state.entries.get_mut(&key).context("filter eviction lost entry")?;
        if entry.referenced {
            entry.referenced = false;
            state.clock.push_back(key);
        } else {
            state.bytes -= entry.charge;
            state.entries.remove(&key);
            return Ok(());
        }
    }
}

#[cfg(test)]
mod tests;

impl Filters {
    pub(super) fn reclaim(&self) {
        if let Ok(mut state) = self.state.try_lock() {
            state.entries.clear();
            state.bytes = 0;
            state.clock = VecDeque::new();
        }
    }
}
