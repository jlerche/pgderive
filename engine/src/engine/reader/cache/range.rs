//! Bounded compressed windows amortize reads without pinning decoded pages.
use crate::engine::reader::format::Pack;
use anyhow::{Context as _, Result, ensure};
use object_store::{ObjectStore, ObjectStoreExt as _, path::Path};
use std::{
    collections::BTreeMap,
    ops::Range,
    sync::{Arc, Mutex, Weak},
};

mod pins;
#[cfg(test)]
mod probes;
pub use pins::ReadGuard;
mod prefetch;
pub use prefetch::ReadAhead;

pub(in crate::engine::reader) const WINDOW_BYTES: usize = 256 * 1024;
const STRIPES: usize = 256;
pub(super) const MIN_WINDOW_BYTES: usize = 4 * 1024;
const WIDTH_LEVELS: usize = 7;
// Keep cells for independent run probes; adjacent cells still share one GET.
const TARGET_WINDOWS: usize = 16;
type Identity = (Pack, u64, u64);
type CachedRange = (u64, Arc<Vec<u8>>);
#[derive(Clone, Copy)]
pub(in crate::engine::reader) enum Mode {
    Point,
    NextPoint,
    Window,
    IndexFrame,
    Bypass,
}
enum Read {
    Hit(CachedRange),
    Fetch(Identity),
    Bypass,
}
#[derive(Clone)]
struct Window {
    bytes: Arc<Vec<u8>>,
}
struct State {
    windows: BTreeMap<Identity, Window>,
    charge: usize,
    missed_groups: usize,
    lru: hashlink::LinkedHashMap<Identity, usize>,
    width: usize,
    #[cfg(test)]
    probes: probes::Probes,
    pins: Vec<Weak<pins::Pinned>>,
    #[cfg(test)]
    fetched: BTreeMap<(String, u64, u64), usize>,
    #[cfg(test)]
    flight_wait_us: u128,
    #[cfg(test)]
    flight_groups: usize,
    #[cfg(test)]
    flight_stripes: usize,
}
pub(in crate::engine::reader) struct Ranges {
    pub(in crate::engine::reader) capacity: Option<crate::engine::capacity::Admission>,
    bytes: usize,
    entries: usize,
    #[cfg(test)]
    coalesce: bool,
    #[cfg(test)]
    probe_enabled: std::sync::atomic::AtomicBool,
    pub(in crate::engine::reader) metrics: Arc<super::metrics::Metrics>,
    scan: bool,
    state: Mutex<State>,
    flights: [tokio::sync::Mutex<()>; STRIPES],
}
impl std::fmt::Debug for Ranges {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Ranges")
            .field("bytes", &self.bytes)
            .field("entries", &self.entries)
            .finish_non_exhaustive()
    }
}
impl super::BlockCache {
    pub(in crate::engine::reader) fn invalidate_block(
        &self,
        pack: &Pack,
        range: &Range<u64>,
    ) -> Result<()> {
        // A private scan and a foreground read can cover the same corrupt
        // neighbor. Neither copy can serve the retry.
        self.ranges.invalidate(pack, range)?;
        if self.ranges.scan
            && let Some(parent) = &self.parent
        {
            parent.ranges.invalidate(pack, range)?;
        }
        Ok(())
    }
    // Only borrow complete blocks. A miss leaves the private read-ahead
    // window in charge of the entire request.
    pub(in crate::engine::reader) fn scan_cover(
        &self,
        pack: &Pack,
        range: &Range<u64>,
    ) -> Result<Option<Vec<u8>>> {
        let Some(parent) = self.parent.as_ref().filter(|_| self.ranges.scan) else {
            return Ok(None);
        };
        parent.ranges.resident_block(pack, range)
    }
}
impl Ranges {
    pub(in crate::engine::reader) fn resident_block(
        &self,
        pack: &Pack,
        range: &Range<u64>,
    ) -> Result<Option<Vec<u8>>> {
        let mut result = Vec::new();
        Ok(self.copy_resident(pack, range, |_| Ok(Some(&mut result)))?.then_some(result))
    }
    pub(in crate::engine::reader) fn copy_resident<'a>(
        &self,
        pack: &Pack,
        range: &Range<u64>,
        destination: impl FnOnce(usize) -> Result<Option<&'a mut Vec<u8>>>,
    ) -> Result<bool> {
        if range.is_empty()
            || range.end > pack.bytes
            || range.end - range.start > u64::try_from(self.bytes)?
        {
            return Ok(false);
        }
        let length = usize::try_from(range.end - range.start)?;
        let state = self.state.lock().map_err(|_| anyhow::anyhow!("range cache lock poisoned"))?;
        let Some((key, window)) = state.resident(pack, range.start, range.start + 1)? else {
            return Ok(false);
        };
        let mut position = key.1 + u64::try_from(window.bytes.len())?;
        let mut remaining = range.clone();
        if position >= range.end {
            // A single window can outlive eviction while we grow the upload.
            let (start, bytes) = (key.1, window.bytes.clone());
            drop(state);
            let Some(result) = destination(length)? else { return Ok(false) };
            append_window(result, &mut remaining, start, &bytes)?;
        } else {
            // Check every fragment before modifying the destination.
            while position < range.end {
                let Some((key, window)) = state.resident(pack, position, position + 1)? else {
                    return Ok(false);
                };
                position = key.1 + u64::try_from(window.bytes.len())?;
            }
            let Some(result) = destination(length)? else { return Ok(false) };
            while !remaining.is_empty() {
                let (key, window) = state
                    .resident(pack, remaining.start, remaining.start + 1)?
                    .context("lost resident window")?;
                append_window(result, &mut remaining, key.1, &window.bytes)?;
            }
            drop(state);
        }
        self.metrics.requested(true, range.end - range.start);
        Ok(true)
    }
    pub(in crate::engine::reader) fn new(bytes: usize, entries: usize) -> Self {
        Self {
            capacity: None,
            bytes,
            entries,
            #[cfg(test)]
            coalesce: true,
            #[cfg(test)]
            probe_enabled: std::sync::atomic::AtomicBool::new(false),
            metrics: Arc::default(),
            scan: false,
            state: Mutex::new(State::new(bytes, entries)),
            flights: std::array::from_fn(|_| tokio::sync::Mutex::new(())),
        }
    }
    pub(in crate::engine::reader) fn snapshot(&self) -> Result<(usize, usize, super::ReadStats)> {
        let state = self.state.lock().map_err(|_| anyhow::anyhow!("range cache lock poisoned"))?;
        let retained = (state.charge, state.windows.len());
        drop(state);
        Ok((retained.0, retained.1, self.metrics.snapshot().0))
    }
    pub(in crate::engine::reader) fn scan(
        metrics: Arc<super::metrics::Metrics>,
        capacity: Option<crate::engine::capacity::Admission>,
    ) -> Self {
        Self { capacity, metrics, scan: true, ..Self::new(WINDOW_BYTES + 4096, 1) }
    }
    #[cfg(test)]
    pub(in crate::engine::reader) const fn disable_coalescing(&mut self) {
        self.coalesce = false;
    }
    #[cfg_attr(
        not(test),
        expect(
            clippy::unused_self,
            reason = "the instance flag exists only for the paired test control"
        )
    )]
    pub(in crate::engine::reader) const fn coalesces(&self) -> bool {
        #[cfg(test)]
        {
            self.coalesce
        }
        #[cfg(not(test))]
        {
            true
        }
    }
    #[cfg(test)]
    pub(in crate::engine::reader) async fn read(
        &self,
        store: &Arc<dyn ObjectStore>,
        pack: &Pack,
        range: Range<u64>,
    ) -> Result<Vec<u8>> {
        self.read_with(store, pack, range, Mode::Window).await
    }
    pub(in crate::engine::reader) async fn cached(
        &self,
        blocks: &super::BlockCache,
        pack: &Pack,
        range: &Range<u64>,
        digest: &str,
    ) -> Result<Option<Vec<u8>>> {
        let Some(cache) = &blocks.encoded else { return Ok(None) };
        // An ordinary cursor can own a scan window but still seed shared blocks.
        let private = self.scan && !blocks.admits_encoded();
        if private && let Some(bytes) = self.resident_block(pack, range)? {
            if !crate::engine::reader::format::hash_matches(&bytes, digest) {
                self.invalidate(pack, range)?;
                anyhow::bail!("cached scan checksum mismatch");
            }
            return Ok(Some(bytes));
        }
        let bytes = if private { cache.scan(digest).await } else { cache.get(digest).await };
        if let Some(hit) = &bytes {
            let length = range.end - range.start;
            self.metrics.requested(self.scan, length);
            ensure!(u64::try_from(hit.len())? == length, "encoded range length mismatch");
        }
        Ok(bytes)
    }
    pub(in crate::engine::reader) async fn read_with(
        &self,
        store: &Arc<dyn ObjectStore>,
        pack: &Pack,
        range: Range<u64>,
        mode: Mode,
    ) -> Result<Vec<u8>> {
        ensure!(range.start < range.end, "empty cached pack range");
        ensure!(range.end <= pack.bytes, "cached range exceeds pack");
        self.metrics.requested(self.scan, range.end - range.start);
        if self.bytes == 0
            || self.entries == 0
            || range.end - range.start > u64::try_from(self.bytes)?
        {
            return Ok(self.load(store, &pack.path, range).await?.to_vec());
        }
        let mut result = Vec::new();
        let initial = range.start;
        let mut requested = range;
        while !requested.is_empty() {
            let (start, bytes) = match self.lookup(pack, &requested, initial, mode)? {
                Read::Hit(hit) => hit,
                Read::Fetch(identity) => (identity.1, self.fetch(store, identity).await?),
                Read::Bypass => {
                    result.extend_from_slice(&self.load(store, &pack.path, requested).await?);
                    return Ok(result);
                }
            };
            append_window(&mut result, &mut requested, start, &bytes)?;
        }
        Ok(result)
    }
    pub(in crate::engine::reader) fn invalidate(
        &self,
        pack: &Pack,
        range: &Range<u64>,
    ) -> Result<()> {
        let mut state =
            self.state.lock().map_err(|_| anyhow::anyhow!("range cache lock poisoned"))?;
        state.remove_overlapping(pack, range)?;
        for pin in state.pins.iter().filter_map(Weak::upgrade) {
            pin.windows.lock().map_err(|_| anyhow::anyhow!("pinned range lock poisoned"))?.retain(
                |key, _| {
                    !(key.0 == *pack
                        && key.1 < range.end
                        && key.1.saturating_add(key.2) > range.start)
                },
            );
        }
        drop(state);
        Ok(())
    }
    #[cfg(test)]
    pub(in crate::engine::reader) fn enable_probes(&self) {
        self.probe_enabled.store(true, std::sync::atomic::Ordering::Relaxed);
    }
    #[cfg(test)]
    pub(in crate::engine::reader) fn record_probe<K: super::BatchData, V: super::BatchData>(
        &self,
        schema: &str,
        pack: &str,
        leaf: &crate::engine::reader::index::Leaf<(K, V)>,
        key: &K,
    ) -> Result<()> {
        if !self.probe_enabled.load(std::sync::atomic::Ordering::Relaxed) {
            return Ok(());
        }
        self.state
            .lock()
            .map_err(|_| anyhow::anyhow!("range cache lock poisoned"))?
            .probes
            .record(schema, pack, leaf, key)
    }
    #[cfg(test)]
    pub(in crate::engine::reader) fn fix_width(&self, width: usize) -> Result<()> {
        ensure!(self.widths().contains(&width), "invalid test window width");
        let mut state =
            self.state.lock().map_err(|_| anyhow::anyhow!("range cache lock poisoned"))?;
        state.width = width;
        drop(state);
        Ok(())
    }
    #[cfg(test)]
    pub(in crate::engine::reader) fn take_diagnostics(&self) -> Result<serde_json::Value> {
        let mut state =
            self.state.lock().map_err(|_| anyhow::anyhow!("range cache lock poisoned"))?;
        let probes = state.probes.take();
        let fetched = std::mem::take(&mut state.fetched);
        let flight_wait_us = std::mem::take(&mut state.flight_wait_us);
        let flight_groups = std::mem::take(&mut state.flight_groups);
        let flight_stripes = std::mem::take(&mut state.flight_stripes);
        let (width, resident_bytes, resident_windows, resident_charge) =
            (state.width, state.payload_bytes(), state.windows.len(), state.charge);
        let mut active_batches = 0;
        let mut pinned_bytes = 0;
        let mut pinned_windows = 0;
        for pin in state.pins.iter().filter_map(Weak::upgrade) {
            let windows =
                pin.windows.lock().map_err(|_| anyhow::anyhow!("pinned range lock poisoned"))?;
            active_batches += 1;
            pinned_bytes += windows.values().map(|window| window.bytes.len()).sum::<usize>();
            pinned_windows += windows.len();
        }
        drop(state);
        let (total, unique) = crate::engine::tests::store::range_totals(&fetched)?;
        let mut lengths = BTreeMap::<u64, usize>::new();
        for ((_, start, end), count) in &fetched {
            *lengths.entry(end - start).or_default() += count;
        }
        Ok(serde_json::json!({
            "probes":probes,
            "range_lengths": lengths,
            "fetched_ranges": fetched.iter().map(|((path, start, end), count)| (path, start, end, count)).collect::<Vec<_>>(),
            "active_batches": active_batches,
            "pinned_bytes": pinned_bytes,
            "pinned_windows": pinned_windows,
            "width": width,
            "resident_bytes": resident_bytes,
            "resident_charge": resident_charge,
            "resident_windows": resident_windows,
            "unique_ranges": fetched.len(),
            "flight_wait_us":flight_wait_us,"flight_groups":flight_groups,"flight_stripes":flight_stripes,
            "repeated_ranges": fetched.values().map(|count| count - 1).sum::<usize>(),
            "repeated_bytes": total - unique,
            "unique_bytes": unique
        }))
    }
    fn fitting_width(&self, pack: &Pack, position: u64, maximum: u64) -> Result<Option<u64>> {
        for width in self.widths().into_iter().rev() {
            let width = u64::try_from(width)?;
            if width == 0 || width > maximum {
                continue;
            }
            let start = position / width * width;
            let length = usize::try_from(start.saturating_add(width).min(pack.bytes) - start)?;
            let identity = (pack.clone(), start, width);
            if Window::charge(&identity, length) <= self.bytes {
                return Ok(Some(width));
            }
        }
        Ok(None)
    }
    fn widths(&self) -> [usize; WIDTH_LEVELS] {
        window_widths(self.bytes)
    }
    async fn load(
        &self,
        store: &Arc<dyn ObjectStore>,
        path: &str,
        range: Range<u64>,
    ) -> Result<bytes::Bytes> {
        #[cfg(test)]
        {
            let mut state =
                self.state.lock().map_err(|_| anyhow::anyhow!("range cache lock poisoned"))?;
            *state.fetched.entry((path.to_owned(), range.start, range.end)).or_default() += 1;
        }
        self.metrics.fetching(self.scan);
        let bytes = store.get_range(&Path::from(path), range).await?;
        self.metrics.fetched(self.scan, u64::try_from(bytes.len())?);
        Ok(bytes)
    }
    fn lookup(
        &self,
        pack: &Pack,
        requested: &Range<u64>,
        initial: u64,
        mode: Mode,
    ) -> Result<Read> {
        let mut state =
            self.state.lock().map_err(|_| anyhow::anyhow!("range cache lock poisoned"))?;
        state.pins.retain(|pin| pin.strong_count() > 0);
        // A scan owns one index window. A frame split over two aligned
        // windows would evict its own prefix on every descent.
        let end =
            if matches!(mode, Mode::IndexFrame) { requested.end } else { requested.start + 1 };
        if let Some(hit) = state.hit(pack, requested.start, end)? {
            return Ok(Read::Hit(hit));
        }
        // Prefetch has already attempted admission. A live guard owns its
        // windows independently, so consuming an evicted one should not evict
        // another useful window or charge the same allocation again.
        let lower = if requested.start == initial { 0 } else { requested.start };
        let mut bounds = lower..pack.bytes;
        if let Some((key, window)) = state.pinned_window(pack, requested, Some(&mut bounds))? {
            return Ok(Read::Hit((key.1, window.bytes)));
        }
        let window = u64::try_from(state.width)?;
        let width = match mode {
            Mode::Point if requested.end - requested.start <= u64::try_from(WINDOW_BYTES)? => {
                // Unplanned point misses can share an exact flight. Clip to
                // the requested frame and any neighboring pinned bytes.
                bounds.start = requested.start;
                bounds.end = bounds.end.min(requested.end);
                pack.bytes
            }
            Mode::Window | Mode::NextPoint => {
                let Some(width) = self.fitting_width(pack, requested.start, window)? else {
                    return Ok(Read::Bypass);
                };
                width
            }
            Mode::IndexFrame if requested.end - requested.start <= window => {
                // Small packs place the branch after the leaves it references.
                let start = if pack.bytes <= window { 0 } else { requested.start };
                return Ok(Read::Fetch((pack.clone(), start, window)));
            }
            Mode::Point | Mode::Bypass | Mode::IndexFrame => return Ok(Read::Bypass),
        };
        Ok(Read::Fetch(state.gap(pack, requested.start, width, bounds)?))
    }
    async fn fetch(
        &self,
        store: &Arc<dyn ObjectStore>,
        identity: Identity,
    ) -> Result<Arc<Vec<u8>>> {
        let end = identity.1.saturating_add(identity.2).min(identity.0.bytes);
        let stripe = Self::stripe(&identity)?;
        let _flight = self.flights[stripe].lock().await;
        let cached = self
            .state
            .lock()
            .map_err(|_| anyhow::anyhow!("range cache lock poisoned"))?
            .get_or_cover(&identity)?;
        if let Some(bytes) = cached {
            return Ok(bytes);
        }
        let bytes = self.load(store, &identity.0.path, identity.1..end).await?;
        ensure!(
            u64::try_from(bytes.len())? == end - identity.1,
            "cached pack range length mismatch"
        );
        let bytes = Arc::new(bytes.to_vec());
        self.retain(identity, Window::new(bytes.clone()), true)?;
        Ok(bytes)
    }
    fn stripe(identity: &Identity) -> Result<usize> {
        use std::hash::{Hash as _, Hasher as _};
        let mut hash = std::collections::hash_map::DefaultHasher::new();
        identity.hash(&mut hash);
        Ok(usize::try_from(hash.finish() % u64::try_from(STRIPES)?)?)
    }
    pub(in crate::engine::reader) async fn warm(&self, pack: &Pack, bytes: &[u8]) -> Result<()> {
        if self.entries == 0 || bytes.is_empty() || bytes.len() > self.bytes || self.scan {
            return Ok(());
        }
        let width =
            self.state.lock().map_err(|_| anyhow::anyhow!("range cache lock poisoned"))?.width;
        // Distribute uploaded bytes across the minimum number of windows.
        // A short tail should not compete with a full window for admission.
        let width = bytes.len().div_ceil(bytes.len().div_ceil(width));
        let key = (pack.clone(), 0, u64::try_from(width)?);
        // Skip packs whose own windows would evict one another.
        let minimum = self.bytes.div_ceil(self.entries);
        let mut remaining = self.bytes;
        for chunk in bytes.chunks(width) {
            let charge = Window::charge(&key, chunk.len()).max(minimum);
            let Some(left) = remaining.checked_sub(charge) else { return Ok(()) };
            remaining = left;
        }
        for (index, chunk) in bytes.chunks(width).enumerate() {
            crate::engine::reader::work::spend(chunk.len()).await;
            let key = (pack.clone(), u64::try_from(index * width)?, u64::try_from(width)?);
            self.retain(key, Window::new(Arc::new(chunk.to_vec())), true)?;
        }
        Ok(())
    }
    fn retain(&self, identity: Identity, window: Window, evict: bool) -> Result<()> {
        let charge = Window::charge(&identity, window.bytes.len());
        if self.entries == 0 || charge > self.bytes {
            return Ok(());
        }
        let weight = charge.max(self.bytes.div_ceil(self.entries));
        let mut state =
            self.state.lock().map_err(|_| anyhow::anyhow!("range cache lock poisoned"))?;
        let end = identity
            .1
            .checked_add(u64::try_from(window.bytes.len())?)
            .context("range end overflow")?;
        if state.resident(&identity.0, identity.1, end)?.is_some() {
            return Ok(());
        }
        if !evict && state.charge > self.bytes - weight {
            return Ok(());
        }
        // Optional windows must not evict queries holding live prefetch pins.
        if let Some(pool) = &self.capacity
            && !pool.try_admit(window.bytes.clone(), charge)?
        {
            return Ok(());
        }
        state.remove_contained(&identity, end)?;
        while state.charge > self.bytes - weight {
            state.missed_groups = 0;
            let (key, removed) = state.lru.pop_front().context("empty range eviction")?;
            state.windows.remove(&key).context("missing range payload")?;
            state.charge -= removed;
        }
        state.lru.insert(identity.clone(), weight);
        state.windows.insert(identity, window);
        state.charge += weight;
        drop(state);
        Ok(())
    }
}

fn window_widths(bytes: usize) -> [usize; WIDTH_LEVELS] {
    let mut widths = [bytes.min(MIN_WINDOW_BYTES); WIDTH_LEVELS];
    for index in 1..widths.len() {
        widths[index] = widths[index - 1].saturating_mul(2).min(bytes.min(WINDOW_BYTES));
    }
    widths
}

impl Window {
    // Charge both identity copies (payload map and LRU), the vector,
    // and a conservative fixed node/record overhead. This is an estimate, not RSS.
    const fn charge(identity: &Identity, length: usize) -> usize {
        length
            .saturating_add(std::mem::size_of::<Self>())
            .saturating_add(std::mem::size_of::<Vec<u8>>())
            .saturating_add(std::mem::size_of::<Identity>().saturating_mul(2))
            .saturating_add(identity.0.path.capacity().saturating_mul(2))
            .saturating_add(256)
    }
    const fn new(bytes: Arc<Vec<u8>>) -> Self {
        Self { bytes }
    }
}
impl State {
    fn new(bytes: usize, entries: usize) -> Self {
        let target = (bytes / entries.clamp(1, TARGET_WINDOWS)).max(MIN_WINDOW_BYTES);
        let width = window_widths(bytes)
            .into_iter()
            .rev()
            .find(|width| *width <= target)
            .unwrap_or_else(|| bytes.min(MIN_WINDOW_BYTES));
        Self {
            windows: BTreeMap::new(),
            charge: 0,
            missed_groups: 0,
            lru: hashlink::LinkedHashMap::new(),
            width,
            #[cfg(test)]
            probes: probes::Probes::default(),
            pins: Vec::new(),
            #[cfg(test)]
            fetched: BTreeMap::new(),
            #[cfg(test)]
            flight_wait_us: 0,
            #[cfg(test)]
            flight_groups: 0,
            #[cfg(test)]
            flight_stripes: 0,
        }
    }
    // Uploaded windows distribute the pack tail evenly. Clip aligned misses
    // to resident neighbors and any tighter bounds from the current read.
    fn gap(&self, pack: &Pack, position: u64, width: u64, bounds: Range<u64>) -> Result<Identity> {
        let aligned = position / width * width;
        let mut start = aligned.max(bounds.start);
        let mut end = aligned.saturating_add(width).min(bounds.end);
        let split = (pack.clone(), position, 0);
        if let Some((key, window)) = self.windows.range(..split.clone()).next_back()
            && key.0 == *pack
        {
            start = start.max(key.1 + u64::try_from(window.bytes.len())?);
        }
        if let Some((key, _)) = self.windows.range(split..).next()
            && key.0 == *pack
        {
            end = end.min(key.1);
        }
        // Keep the ordinary fetch identity for an unclipped pack tail.
        let span = if end == pack.bytes && start == aligned { width } else { end - start };
        Ok((pack.clone(), start, span))
    }
    // Admission removes contained windows, so end offsets increase with start
    // offsets within each pack. Only the last start at or before the requested
    // byte can cover the range if any resident window does.
    fn resident(&self, pack: &Pack, start: u64, end: u64) -> Result<Option<(&Identity, &Window)>> {
        Self::cover(&self.windows, pack, start, end)
    }
    fn hit(&mut self, pack: &Pack, start: u64, end: u64) -> Result<Option<CachedRange>> {
        let Some((key, window)) = Self::cover(&self.windows, pack, start, end)? else {
            return Ok(None);
        };
        self.missed_groups = 0;
        self.lru.to_back(key).context("missing range weight")?;
        Ok(Some((key.1, window.bytes.clone())))
    }
    fn cover<'a>(
        windows: &'a BTreeMap<Identity, Window>,
        pack: &Pack,
        start: u64,
        end: u64,
    ) -> Result<Option<(&'a Identity, &'a Window)>> {
        let Some((key, window)) = windows.range(..=(pack.clone(), start, u64::MAX)).next_back()
        else {
            return Ok(None);
        };
        Ok((key.0 == *pack && end - key.1 <= u64::try_from(window.bytes.len())?)
            .then_some((key, window)))
    }
    fn remove_overlapping(&mut self, pack: &Pack, range: &Range<u64>) -> Result<()> {
        let keys = (pack.clone(), 0, 0)..(pack.clone(), range.end, 0);
        self.remove_matching(keys, |key, _| key.1.saturating_add(key.2) > range.start)
    }
    fn remove_contained(&mut self, identity: &Identity, end: u64) -> Result<()> {
        let keys = (identity.0.clone(), identity.1, 0)..(identity.0.clone(), end, 0);
        self.remove_matching(keys, |key, window| {
            u64::try_from(window.bytes.len()).is_ok_and(|length| length <= end - key.1)
        })
    }
    fn remove_matching(
        &mut self,
        keys: Range<Identity>,
        matches: impl FnMut(&Identity, &mut Window) -> bool,
    ) -> Result<()> {
        for (key, _) in self.windows.extract_if(keys, matches) {
            self.charge -= self.lru.remove(&key).context("missing range weight")?;
        }
        Ok(())
    }
    #[cfg(test)]
    fn payload_bytes(&self) -> usize {
        self.windows.values().map(|window| window.bytes.len()).sum()
    }
    fn get_or_cover(&mut self, identity: &Identity) -> Result<Option<Arc<Vec<u8>>>> {
        let end = identity.1.saturating_add(identity.2).min(identity.0.bytes);
        if let Some((start, bytes)) = self.hit(&identity.0, identity.1, end)? {
            return Ok(Some(covered_bytes(start, identity.1..end, bytes)?));
        }
        self.pinned_window(&identity.0, &(identity.1..end), None)?
            .map(|(key, window)| covered_bytes(key.1, identity.1..end, window.bytes))
            .transpose()
    }
}

fn append_window(
    result: &mut Vec<u8>,
    remaining: &mut Range<u64>,
    start: u64,
    bytes: &[u8],
) -> Result<()> {
    let offset = usize::try_from(remaining.start - start)?;
    let needed = usize::try_from(remaining.end - remaining.start)?;
    ensure!(offset < bytes.len(), "window does not cover requested byte");
    let length = needed.min(bytes.len() - offset);
    result.reserve_exact(needed);
    result.extend_from_slice(&bytes[offset..offset + length]);
    remaining.start += u64::try_from(length)?;
    Ok(())
}

fn covered_bytes(start: u64, range: Range<u64>, bytes: Arc<Vec<u8>>) -> Result<Arc<Vec<u8>>> {
    if start == range.start && u64::try_from(bytes.len())? == range.end - range.start {
        return Ok(bytes);
    }
    let first = usize::try_from(range.start - start)?;
    let last = usize::try_from(range.end - start)?;
    Ok(Arc::new(bytes[first..last].to_vec()))
}

#[cfg(test)]
mod tests;

impl Ranges {
    pub(in crate::engine::reader) fn reclaim(&self) {
        if let Ok(mut state) = self.state.try_lock() {
            let pins = std::mem::take(&mut state.pins);
            let width = state.width;
            *state = State::new(self.bytes, self.entries);
            state.pins = pins;
            state.width = width;
        }
    }
}
