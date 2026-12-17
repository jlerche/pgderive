//! Authenticated, range-readable immutable index trees.
use super::{
    BatchData, bounded,
    cache::range::Mode,
    format::{Block, Pack, hash, hash_matches},
    packing::Payload,
};
use anyhow::{Context as _, Result, ensure};
use serde::{Deserialize, Serialize};

mod authenticated;
mod frames;
pub(super) mod reads;
pub(super) use authenticated::Authenticated;
pub(super) use frames::Identity;

// Keep cold navigation nodes small enough to admit under bounded metadata caches.
// One branch covers all leaves of a default 4,096-block root.
pub(super) const FANOUT: usize = 64;
pub(super) const INLINE_BYTES: usize = 16 * 1024;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Address<T> {
    pub(super) offset: u64,
    pub(super) length: u64,
    pub(super) hash: String,
    pub(super) first: T,
    pub(super) last: T,
    pub(super) blocks: usize,
    pub(super) rows: usize,
    pub(super) payload_bytes: u64,
    pub(super) max_weight: u64,
    pub(super) depth: usize,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Leaf<T> {
    pub(super) dense_pack: bool,
    pub(super) block: Block<T>,
    // Only immutable page content is shared. Each caller binds its own schema.
    #[serde(skip)]
    pub(super) fingerprint: std::sync::OnceLock<[u8; 32]>,
    pub(super) pack: Pack,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) enum Node<T> {
    Leaf(Vec<Leaf<T>>),
    Branch(Vec<Address<T>>),
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Root<T> {
    pub(super) schema: String,
    pub(super) pack: Option<Pack>,
    pub(super) node: Option<Address<T>>,
    pub(super) inline: Option<Node<T>>,
}

impl<T> Address<T> {
    pub(super) fn validate(&self, bytes: u64) -> Result<()> {
        ensure!(
            self.blocks > 0
                && self.payload_bytes > 0
                && self.rows >= self.blocks
                && self.max_weight > 0
                && self.max_weight <= i64::MIN.unsigned_abs()
                && self.depth <= 16,
            "invalid index node statistics"
        );
        ensure!(
            self.length > 0
                && self.length <= u64::try_from(bounded::MAX_BYTES)?
                && self.offset.checked_add(self.length).is_some_and(|end| end <= bytes)
                && super::format::valid_hash(&self.hash),
            "invalid index node address"
        );
        Ok(())
    }
}
impl<T: Clone> Address<&T> {
    fn into_owned(self) -> Address<T> {
        Address {
            offset: self.offset,
            length: self.length,
            hash: self.hash,
            first: self.first.clone(),
            last: self.last.clone(),
            blocks: self.blocks,
            rows: self.rows,
            payload_bytes: self.payload_bytes,
            max_weight: self.max_weight,
            depth: self.depth,
        }
    }
}

impl<T> Node<T> {
    fn summary(&self) -> Result<Address<&T>> {
        let mut payload_bytes = 0_u64;
        let (first, last, blocks, rows, max_weight, depth) = match self {
            Self::Leaf(leaves) => {
                let first = leaves.first().context("empty index leaf")?;
                let last = leaves.last().context("empty index leaf")?;
                let mut rows = 0_usize;
                let mut max_weight = 0;
                for leaf in leaves {
                    leaf.block.validate_address()?;
                    leaf.pack.validate()?;
                    ensure!(
                        leaf.block
                            .offset
                            .checked_add(leaf.block.length)
                            .is_some_and(|end| end <= leaf.pack.bytes),
                        "invalid index leaf block"
                    );
                    payload_bytes = payload_bytes
                        .checked_add(leaf.block.length)
                        .context("index payload byte overflow")?;
                    rows = rows.checked_add(leaf.block.rows).context("index row count overflow")?;
                    max_weight = max_weight.max(leaf.block.max_weight);
                }
                (&first.block.first, &last.block.last, leaves.len(), rows, max_weight, 0)
            }
            Self::Branch(children) => {
                let first = children.first().context("empty index branch")?;
                let last = children.last().context("empty index branch")?;
                ensure!(
                    children.len() >= 2 && children.len() <= FANOUT,
                    "invalid index branch fanout"
                );
                let mut blocks = 0_usize;
                let mut rows = 0_usize;
                let mut max_weight = 0;
                for child in children {
                    ensure!(child.depth == first.depth, "uneven index tree depth");
                    blocks =
                        blocks.checked_add(child.blocks).context("index block count overflow")?;
                    payload_bytes = payload_bytes
                        .checked_add(child.payload_bytes)
                        .context("index payload byte overflow")?;
                    rows = rows.checked_add(child.rows).context("index row count overflow")?;
                    max_weight = max_weight.max(child.max_weight);
                }
                (
                    &first.first,
                    &last.last,
                    blocks,
                    rows,
                    max_weight,
                    first.depth.checked_add(1).context("index depth overflow")?,
                )
            }
        };
        Ok(Address {
            offset: 0,
            length: 0,
            hash: String::new(),
            first,
            last,
            blocks,
            rows,
            payload_bytes,
            max_weight,
            depth,
        })
    }
    pub(super) fn validate_structure(
        &self,
        address: &Address<T>,
        pack_bytes: u64,
    ) -> Result<Address<&T>> {
        address.validate(pack_bytes)?;
        if let Self::Leaf(leaves) = self {
            ensure!(leaves.len() <= FANOUT, "index leaf fanout exceeded");
        }
        if let Self::Branch(children) = self {
            let mut end = 0;
            for child in children {
                child.validate(address.offset)?;
                ensure!(child.offset >= end, "invalid index child order/depth");
                end =
                    child.offset.checked_add(child.length).context("index child range overflow")?;
            }
        }
        self.validate_stats(address)
    }
    fn validate_stats(&self, address: &Address<T>) -> Result<Address<&T>> {
        let actual = self.summary()?;
        ensure!(
            actual.rows == address.rows
                && actual.blocks == address.blocks
                && actual.max_weight == address.max_weight
                && actual.payload_bytes == address.payload_bytes
                && actual.depth == address.depth,
            "index structure statistics mismatch"
        );
        Ok(actual)
    }
}
impl<T: Ord + Clone> Node<T> {
    fn validate_fences(&self) -> Result<()> {
        let valid = match self {
            Self::Leaf(leaves) => {
                leaves.iter().all(|leaf| leaf.block.first <= leaf.block.last)
                    && leaves.windows(2).all(|pair| pair[0].block.last < pair[1].block.first)
            }
            Self::Branch(children) => {
                children.iter().all(|child| child.first <= child.last)
                    && children.windows(2).all(|pair| pair[0].last < pair[1].first)
            }
        };
        ensure!(valid, "invalid or overlapping index fences");
        Ok(())
    }
    pub(super) fn validate(&self, address: &Address<T>, pack_bytes: u64) -> Result<()> {
        self.check_fences(address, &self.validate_structure(address, pack_bytes)?)
    }
    fn check_fences(&self, address: &Address<T>, actual: &Address<&T>) -> Result<()> {
        self.validate_fences()?;
        ensure!(
            actual.first == &address.first && actual.last == &address.last,
            "index node summary mismatch"
        );
        Ok(())
    }
}

async fn append<T: Ord + Clone + Serialize + Send + Sync>(
    node: &Node<T>,
    bytes: &mut Payload,
    limit: usize,
) -> Result<Address<T>> {
    super::work::spend(0).await;
    let decoded = bounded::encode(node)?;
    super::work::spend(decoded.len()).await;
    let encoded = bytes.compress(&decoded)?;
    node.validate_fences()?;
    let mut address = node.summary()?.into_owned();
    address.offset = u64::try_from(bytes.len())?;
    address.length = u64::try_from(encoded.len())?;
    address.hash = hash(&encoded);
    ensure!(
        bytes.len().checked_add(encoded.len()).is_some_and(|n| n <= limit.min(bounded::MAX_BYTES)),
        crate::engine::execution::CapacityExceeded("index pack exceeds byte limit")
    );
    bytes.merge(encoded)?;
    Ok(address)
}

// Pack slots are local to the writer. Only the resolved location belongs in a leaf.
pub(super) type Placed<T> = (usize, Block<T>);

// Sparse shared packs use exact reads; mostly live packs retain scan coalescing.
pub(super) fn live_bytes<T>(packs: &[Pack], blocks: &[Placed<T>]) -> Result<Vec<u64>> {
    let mut bytes = vec![0_u64; packs.len()];
    for (slot, block) in blocks {
        let count = bytes.get_mut(*slot).context("missing coverage pack")?;
        *count = count.checked_add(block.length).context("pack coverage overflow")?;
    }
    Ok(bytes)
}
fn dense_packs<T>(packs: &[Pack], blocks: &[Placed<T>]) -> Result<Vec<bool>> {
    Ok(live_bytes(packs, blocks)?
        .iter()
        .zip(packs)
        .map(|(bytes, pack)| {
            if *bytes != 0 {
                crate::engine::execution::service::coverage(pack.bytes, *bytes);
            }
            pack.dense(*bytes)
        })
        .collect())
}

type PackedIndex<K, V> = (Root<(K, V)>, Payload);

pub(super) async fn build<K: BatchData, V: BatchData>(
    schema: &str,
    limit: usize,
    packs: &[Pack],
    blocks: &[Placed<(K, V)>],
    pool: Option<crate::engine::capacity::Admission>,
) -> Result<PackedIndex<K, V>> {
    let mut bytes = Payload::new(pool);
    if blocks.is_empty() {
        return Ok((Root { schema: schema.into(), pack: None, node: None, inline: None }, bytes));
    }
    let dense = dense_packs(packs, blocks)?;
    let mut layer = Vec::new();
    let leaf = |(slot, block): &Placed<(K, V)>| -> Result<_> {
        Ok(Leaf {
            dense_pack: *dense.get(*slot).context("missing pack coverage")?,
            block: block.clone(),
            fingerprint: std::sync::OnceLock::new(),
            pack: packs.get(*slot).context("missing index data pack")?.clone(),
        })
    };
    // Inline storage costs no traversal. Stop at the byte budget even for
    // wide fences, without cloning the entire index to decide if it fits.
    let mut inline = Vec::new();
    let mut size = 0;
    for block in blocks {
        let entry = leaf(block)?;
        size += bounded::encoded_len(&entry)?;
        if size > INLINE_BYTES {
            break;
        }
        inline.push(entry);
    }
    if inline.len() == blocks.len() {
        let node = Node::Leaf(inline);
        if bounded::encoded_len(&node)? <= INLINE_BYTES {
            node.validate_fences()?;
            let mut address = node.summary()?.into_owned();
            (address.length, address.hash) = inline_identity(&node)?;
            super::work::spend(usize::try_from(address.length)?).await;
            let candidate =
                Root { schema: schema.into(), pack: None, node: Some(address), inline: Some(node) };
            if bounded::encoded_len(&candidate)? <= limit {
                return Ok((candidate, bytes));
            }
        }
    }
    for chunk in blocks.chunks(FANOUT) {
        super::work::spend(0).await;
        let node = Node::Leaf(chunk.iter().map(leaf).collect::<Result<_>>()?);
        layer.push(append(&node, &mut bytes, limit).await?);
    }
    while layer.len() > 1 {
        layer = append_level(&layer, &mut bytes, limit).await?;
    }
    super::work::spend(bytes.len()).await;
    let digest = hash(&bytes);
    let pack = Pack { path: format!("pgderive/pack/{digest}"), bytes: u64::try_from(bytes.len())? };
    Ok((Root { schema: schema.into(), pack: Some(pack), node: layer.pop(), inline: None }, bytes))
}

#[derive(Debug)]
pub(super) struct Cache {
    capacity: Option<crate::engine::capacity::Admission>,
    state: std::sync::Mutex<CacheState>,
    flight_slots: tokio::sync::Semaphore,
    bytes: usize,
    entries: usize,
    frames: frames::Frames,
    scan: Option<super::cache::range::Ranges>,
    metrics: std::sync::Arc<super::cache::metrics::Metrics>,
    parent: Option<std::sync::Arc<Self>>,
}
#[derive(Debug, Default)]
struct CacheState {
    flights: std::collections::BTreeMap<String, std::sync::Weak<tokio::sync::Mutex<()>>>,
    entries: hashlink::LinkedHashMap<(String, u64, std::any::TypeId), Cached>,
    bytes: usize,
}
#[derive(Clone, Debug)]
struct Cached {
    node: std::sync::Arc<dyn std::any::Any + Send + Sync>,
    charge: usize,
}
pub(super) struct Stats {
    pub(super) bytes: usize,
    pub(super) entries: usize,
    pub(super) encoded_bytes: usize,
    pub(super) encoded_entries: usize,
    pub(super) reads: u64,
    pub(super) read_bytes: u64,
    pub(super) requested_bytes: u64,
}
impl Cache {
    pub(super) fn new(bytes: usize, entries: usize, hybrid: bool) -> Self {
        let decoded = if hybrid { bytes } else { bytes / 4 };
        Self {
            capacity: None,
            flight_slots: tokio::sync::Semaphore::new(256),
            bytes: decoded,
            entries,
            state: std::sync::Mutex::default(),
            frames: frames::Frames::new(bytes - decoded, ((bytes - decoded) / 1024).max(entries)),
            scan: None,
            metrics: std::sync::Arc::default(),
            parent: None,
        }
    }
    pub(super) fn scan(parent: std::sync::Arc<Self>) -> Self {
        let parent = parent.parent.clone().unwrap_or(parent);
        Self {
            capacity: parent.capacity.clone(),
            flight_slots: tokio::sync::Semaphore::new(16),
            state: std::sync::Mutex::default(),
            frames: frames::Frames::new(0, 0),
            scan: Some(super::cache::range::Ranges::scan(
                parent.metrics.clone(),
                parent.capacity.clone(),
            )),
            metrics: parent.metrics.clone(),
            parent: Some(parent),
            bytes: 256 * 1024,
            entries: 17,
        }
    }
    pub(super) fn stats(&self) -> Result<Stats> {
        let state = self.state.lock().map_err(|_| anyhow::anyhow!("index cache lock poisoned"))?;
        let retained = (state.bytes, state.entries.len());
        drop(state);
        let (encoded_bytes, encoded_entries) = if let Some(scan) = &self.scan {
            let (bytes, entries, _) = scan.snapshot()?;
            (bytes, entries)
        } else {
            self.frames.stats()
        };
        let io = self.metrics.total_io();
        Ok(Stats {
            bytes: retained.0,
            entries: retained.1,
            encoded_bytes,
            encoded_entries,
            reads: io.gets,
            read_bytes: io.fetched_bytes,
            requested_bytes: io.requested_bytes,
        })
    }
    pub(super) fn frame<T>(&self, address: &Address<T>) -> Option<std::sync::Arc<Vec<u8>>> {
        self.frames.get(&address.hash, address.length)
    }
    #[cfg(test)]
    pub(super) fn clear_encoded(&self) {
        self.frames.reclaim();
    }
    // Lock only identical frames. A collision between adjacent misses would
    // split their batched GET. Each admitted reader holds a slot, including duplicates.
    pub(super) async fn flight(
        &self,
        hash: &str,
    ) -> Result<(tokio::sync::OwnedMutexGuard<()>, tokio::sync::SemaphorePermit<'_>)> {
        let slot = self.flight_slots.acquire().await?;
        let lock = {
            let mut state =
                self.state.lock().map_err(|_| anyhow::anyhow!("index cache lock poisoned"))?;
            state.flights.get(hash).and_then(std::sync::Weak::upgrade).unwrap_or_else(|| {
                state.flights.retain(|_, lock| lock.strong_count() > 0);
                let lock = std::sync::Arc::new(tokio::sync::Mutex::new(()));
                state.flights.insert(hash.to_owned(), std::sync::Arc::downgrade(&lock));
                lock
            })
        };
        Ok((lock.lock_owned().await, slot))
    }
    pub(super) fn get<T: Ord + Clone + Serialize + Send + Sync + 'static>(
        &self,
        hash: &str,
        length: u64,
    ) -> Result<Option<std::sync::Arc<Authenticated<T>>>> {
        if let Some(parent) = &self.parent
            && let Some(entry) = parent.peek::<T>(hash, length)?
        {
            let node = entry
                .node
                .clone()
                .downcast()
                .map_err(|_| anyhow::anyhow!("index cache type mismatch"))?;
            self.retain(hash, length, std::any::TypeId::of::<T>(), entry)?;
            return Ok(Some(node));
        }
        let mut state =
            self.state.lock().map_err(|_| anyhow::anyhow!("index cache lock poisoned"))?;
        let found = state
            .entries
            .to_back(&(hash.into(), length, std::any::TypeId::of::<T>()))
            .map(|entry| entry.node.clone());
        drop(state);
        found
            .map(|node| node.downcast().map_err(|_| anyhow::anyhow!("index cache type mismatch")))
            .transpose()
    }
    fn peek<T: Send + Sync + 'static>(&self, hash: &str, length: u64) -> Result<Option<Cached>> {
        let state = self.state.lock().map_err(|_| anyhow::anyhow!("index cache lock poisoned"))?;
        let found = state.entries.get(&(hash.into(), length, std::any::TypeId::of::<T>())).cloned();
        drop(state);
        Ok(found)
    }
    pub(super) fn insert<T: Ord + Clone + Serialize + Send + Sync + 'static>(
        &self,
        hash: &str,
        length: u64,
        node: std::sync::Arc<Authenticated<T>>,
        encoded: usize,
    ) -> Result<()> {
        let charge = encoded
            .checked_mul(2)
            .and_then(|n| n.checked_add(node.charge()))
            .context("index cache charge overflow")?;
        self.retain(hash, length, std::any::TypeId::of::<T>(), Cached { node, charge })
    }
    fn retain(&self, hash: &str, length: u64, kind: std::any::TypeId, entry: Cached) -> Result<()> {
        let Cached { node, charge } = entry;
        if self.entries == 0 || charge > self.bytes {
            return Ok(());
        }
        if let Some(pool) = &self.capacity {
            let admitted = if self.parent.is_some() {
                pool.try_admit(node.clone(), charge)?
            } else {
                pool.retain(node.clone(), charge)?
            };
            if !admitted {
                return Ok(());
            }
        }
        let mut state =
            self.state.lock().map_err(|_| anyhow::anyhow!("index cache lock poisoned"))?;
        let identity = (hash.into(), length, kind);
        if state.entries.to_back(&identity).is_some() {
            return Ok(());
        }
        while state.bytes > self.bytes - charge || state.entries.len() >= self.entries {
            let (_, removed) = state.entries.pop_front().context("empty index cache eviction")?;
            state.bytes -= removed.charge;
        }
        state.entries.insert(identity, Cached { node, charge });
        state.bytes += charge;
        drop(state);
        Ok(())
    }
}
impl super::BlockCache {
    pub(super) async fn read_index<T: Sync>(
        &self,
        store: &std::sync::Arc<dyn object_store::ObjectStore>,
        pack: &Pack,
        (address, siblings): (&Address<T>, Vec<Identity>),
        full_scan: bool,
    ) -> Result<std::sync::Arc<Vec<u8>>> {
        address.validate(pack.bytes)?;
        let digest = &address.hash;
        let length = address.length;
        let range = address.offset..address.offset + length;
        if let Some(scan) = &self.index.scan {
            // Branches follow the leaves in a pack. On multi-window scans
            // read them exactly so they don't evict sequential leaf data.
            let read_ahead = full_scan
                && (address.depth == 0
                    || pack.bytes <= u64::try_from(super::cache::range::WINDOW_BYTES)?);
            if let Some(bytes) = scan.cached(self, pack, &range, digest).await? {
                return Ok(std::sync::Arc::new(bytes));
            }
            let mode = if read_ahead { Mode::Window } else { Mode::Bypass };
            let bytes = scan.read_with(store, pack, range.clone(), mode).await?;
            if u64::try_from(bytes.len())? != length || !hash_matches(&bytes, digest) {
                scan.invalidate(pack, &range)?;
                anyhow::bail!("index frame checksum/length mismatch");
            }
            return Ok(std::sync::Arc::new(bytes));
        }
        self.index.metrics.requested(false, length);
        if let Some(cache) = &self.encoded {
            if let Some(bytes) = cache.get(digest).await {
                ensure!(u64::try_from(bytes.len())? == length, "index frame length mismatch");
                return Ok(std::sync::Arc::new(bytes));
            }
        } else if let Some(bytes) = self.index.frame(address) {
            return Ok(bytes);
        }
        let bytes = reads::read(store, pack, &self.index, range, siblings).await?;
        let bytes = std::sync::Arc::new(bytes.to_vec());
        if let Some(cache) = &self.encoded {
            frames::verify(digest, length, &bytes)?;
            cache.insert(digest, &bytes);
        } else {
            self.index.frames.insert(digest, length, bytes.clone())?;
        }
        Ok(bytes)
    }
}

impl<T: Serialize> Node<T> {
    pub(super) fn validate_inline(&self, address: &Address<T>) -> Result<Address<&T>> {
        address.validate(address.length)?;
        ensure!(
            matches!(self, Self::Leaf(_)) && address.length <= u64::try_from(INLINE_BYTES)?,
            "invalid inline index"
        );
        let (length, digest) = inline_identity(self)?;
        ensure!(
            length == address.length && digest == address.hash,
            "inline index checksum mismatch"
        );
        self.validate_stats(address)
    }
}
impl<T: Ord + Clone + Serialize> Root<T> {
    pub(super) fn validate(&self) -> Result<()> {
        match (&self.pack, &self.node, &self.inline) {
            (None, None, None) => Ok(()),
            (None, Some(address), Some(node)) => {
                node.check_fences(address, &node.validate_inline(address)?)
            }
            (Some(pack), Some(node), None) => {
                pack.validate()?;
                node.validate(pack.bytes)?;
                ensure!(
                    node.first <= node.last
                        && node.offset.checked_add(node.length) == Some(pack.bytes),
                    "invalid index root range"
                );
                Ok(())
            }
            _ => anyhow::bail!("incomplete immutable index root"),
        }
    }
}

pub(super) async fn warm<K: BatchData, V: BatchData>(
    blocks: &super::BlockCache,
    root: &Root<(K, V)>,
    packed: &[u8],
) -> Result<()> {
    let Some(pack) = &root.pack else { return Ok(()) };
    let cache = &blocks.index;
    let mut head = None;
    let mut pending = root.node.clone().into_iter().collect::<Vec<_>>();
    while let Some(address) = pending.pop() {
        super::work::spend(0).await;
        let start = usize::try_from(address.offset)?;
        let end = start
            .checked_add(usize::try_from(address.length)?)
            .context("generated index range overflow")?;
        let bytes = packed.get(start..end).context("missing generated index node")?;
        super::work::spend(bytes.len()).await;
        if let Some(encoded) = &blocks.encoded {
            frames::verify(&address.hash, address.length, bytes)?;
            encoded.seed(&address.hash, bytes).await;
        } else {
            cache.frames.insert(
                &address.hash,
                address.length,
                std::sync::Arc::new(bytes.to_vec()),
            )?;
        }
        let is_head = address.offset.checked_add(address.length) == Some(pack.bytes);
        if address.depth == 0 && !is_head {
            continue;
        }
        let decoded = super::compression::decode(bytes)?;
        super::work::spend(decoded.len()).await;
        let node: std::sync::Arc<Node<(K, V)>> =
            std::sync::Arc::new(serde_json::from_slice(&decoded)?);
        if let Node::Branch(children) = node.as_ref() {
            pending.extend(children.iter().cloned());
        }
        let node = std::sync::Arc::new(Authenticated::new(node, &address, pack.bytes)?);
        if is_head {
            head = Some((address, node, decoded.len()));
        } else {
            cache.insert(&address.hash, address.length, node, decoded.len())?;
        }
    }
    // Admit the head last so deeper pages cannot evict it during warmup.
    let (address, node, charge) = head.context("missing generated index head")?;
    cache.insert(&address.hash, address.length, node, charge)
}

pub(super) fn ordinal_child<'a, T>(
    children: &'a [Address<T>],
    relative: &mut usize,
) -> Option<&'a Address<T>> {
    for child in children {
        if *relative < child.blocks {
            return Some(child);
        }
        *relative -= child.blocks;
    }
    None
}
async fn append_level<T: Ord + Clone + Serialize + Send + Sync>(
    layer: &[Address<T>],
    bytes: &mut Payload,
    limit: usize,
) -> Result<Vec<Address<T>>> {
    let groups = layer.len().div_ceil(FANOUT);
    let width = layer.len() / groups;
    let remainder = layer.len() % groups;
    let mut next = Vec::new();
    let mut offset = 0;
    for group in 0..groups {
        let end = offset + width + usize::from(group < remainder);
        super::work::spend(0).await;
        next.push(append(&Node::Branch(layer[offset..end].to_vec()), bytes, limit).await?);
        offset = end;
    }
    Ok(next)
}

fn inline_identity(node: &impl Serialize) -> Result<(u64, String)> {
    // GC has no application tuple types. Canonical JSON object order makes the
    // inline identity identical for typed nodes and their opaque JSON views.
    bounded::encoded_identity(&serde_json::to_value(node)?)
}

impl Cache {
    pub(super) fn set_capacity(&mut self, capacity: Option<crate::engine::capacity::Admission>) {
        self.capacity.clone_from(&capacity);
        self.frames.capacity = capacity;
    }
    pub(super) fn reclaim(&self) {
        if let Ok(mut state) = self.state.try_lock() {
            state.entries = hashlink::LinkedHashMap::new();
            state.bytes = 0;
        }
        self.frames.reclaim();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test(start_paused = true)]
    async fn distinct_index_flights_share_capacity_without_blocking_one_another() -> Result<()> {
        use std::time::Duration;
        use tokio::time::timeout;
        let cache = Cache::scan(std::sync::Arc::new(Cache::new(16384, 1, false)));
        let wait = Duration::from_millis(1);
        let mut held = Vec::new();
        for i in 0..16 {
            held.push(timeout(wait, cache.flight(&hash(&[i]))).await??);
        }
        let next = hash(&[16]);
        assert!(timeout(wait, cache.flight(&next)).await.is_err());
        held.pop();
        cache.reclaim();
        assert!(timeout(wait, cache.flight(&hash(&[0]))).await.is_err());
        let _next = timeout(wait, cache.flight(&next)).await??;
        drop(held);
        let _again = timeout(wait, cache.flight(&hash(&[0]))).await??;
        Ok(())
    }

    #[test]
    fn scan_retains_parent_navigation_after_foreground_eviction() -> Result<()> {
        let parent = std::sync::Arc::new(Cache::new(16384, 1, false));
        let child = |value| Address {
            offset: value,
            length: 1,
            hash: "0".repeat(64),
            first: value,
            last: value,
            blocks: 1,
            rows: 1,
            payload_bytes: 1,
            max_weight: 1,
            depth: 0,
        };
        let raw = std::sync::Arc::new(Node::Branch(vec![child(0), child(1)]));
        let mut address = raw.summary()?.into_owned();
        address.offset = 2;
        address.length = 1;
        address.hash = "0".repeat(64);
        let node = std::sync::Arc::new(Authenticated::new(raw, &address, 3)?);
        parent.insert("old", 1, node.clone(), 32)?;
        let scan = Cache::scan(parent.clone());
        let initial = scan.get::<u64>("old", 1)?.context("missing shared navigation")?;
        assert!(std::sync::Arc::ptr_eq(&initial, &node));
        parent.insert("new", 1, node.clone(), 32)?;
        assert!(parent.get::<u64>("old", 1)?.is_none());
        let retained = scan.get::<u64>("old", 1)?.context("lost private navigation")?;
        assert!(std::sync::Arc::ptr_eq(&retained, &node));
        let stats = scan.stats()?;
        assert_eq!(stats.entries, 1);
        assert!(stats.bytes <= scan.bytes);
        assert_eq!(stats.reads, 0);
        Ok(())
    }
    #[tokio::test]
    async fn every_branch_is_balanced_including_a_singleton_tail() -> Result<()> {
        for count in [2_usize, 32, 33, 1025] {
            let layer = (0..count)
                .map(|ordinal| {
                    Ok(Address {
                        offset: u64::try_from(ordinal)?,
                        length: 1,
                        hash: "0".repeat(64),
                        first: ordinal,
                        last: ordinal,
                        blocks: 1,
                        rows: 1,
                        payload_bytes: 1,
                        max_weight: 1,
                        depth: 0,
                    })
                })
                .collect::<Result<Vec<_>>>()?;
            let mut bytes = super::Payload::fixture(None, &vec![0; count], count)?;
            assert!(append_level(&layer, &mut bytes, count).await.is_err());
            assert_eq!(bytes.len(), count);
            let parents = append_level(&layer, &mut bytes, bounded::MAX_BYTES).await?;
            assert_eq!(parents.iter().map(|parent| parent.blocks).sum::<usize>(), count);
            assert!(parents.iter().all(|parent| (2..=FANOUT).contains(&parent.blocks)));
        }
        Ok(())
    }
    #[test]
    fn authenticated_branch_structure_rejects_duplicate_children_and_false_certificates()
    -> Result<()> {
        let child = Address {
            offset: 0,
            length: 1,
            hash: "0".repeat(64),
            first: 0,
            last: 0,
            blocks: 1,
            rows: 1,
            payload_bytes: 1,
            max_weight: 1,
            depth: 0,
        };
        let mut other = child.clone();
        other.offset = 1;
        other.first = 1;
        other.last = 1;
        let parent = Address {
            offset: 2,
            length: 1,
            hash: "0".repeat(64),
            first: 0,
            last: 1,
            blocks: 2,
            rows: 2,
            payload_bytes: 2,
            max_weight: 1,
            depth: 1,
        };
        Node::Branch(vec![child.clone(), other.clone()]).validate(&parent, 3)?;
        assert!(
            Node::Branch(vec![child.clone(), child.clone()])
                .validate_structure(&parent, 3)
                .is_err()
        );
        other.depth = 1;
        assert!(
            Node::Branch(vec![child.clone(), other.clone()])
                .validate_structure(&parent, 3)
                .is_err()
        );
        other.depth = 0;
        other.rows = 2;
        assert!(Node::Branch(vec![child, other]).validate_structure(&parent, 3).is_err());
        Ok(())
    }
}
