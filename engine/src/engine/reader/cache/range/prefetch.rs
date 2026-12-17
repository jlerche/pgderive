//! Reserve actual shared windows, rather than charging a maximum window per page.
use super::{CachedRange, Identity, Pack, Ranges, ReadGuard, Window, pins::Pinned};
use anyhow::{Context as _, Result, ensure};
use futures_util::{TryStreamExt as _, stream};
use object_store::ObjectStore;
use std::{collections::BTreeMap, ops::Range, sync::Arc};

mod coalesce;

const MAX_UNUSED_EDGES: usize = 128 * 1024;

pub struct ReadAhead {
    ranges: Arc<Ranges>,
    width: u64,
    pin: Arc<Pinned>,
    charge: usize,
    windows: BTreeMap<Identity, Planned>,
    bytes: usize,
    missing: usize,
    #[cfg(test)]
    planning_steps: usize,
}
#[derive(Clone)]
struct Planned {
    store: Arc<dyn ObjectStore>,
    bytes: Option<CachedRange>,
    length: usize,
    retain: bool,
    needed: Range<u64>,
}
impl ReadAhead {
    pub(in crate::engine::reader) fn new(ranges: Arc<Ranges>) -> Result<Option<Self>> {
        if ranges.bytes == 0 || ranges.entries == 0 {
            return Ok(None);
        }
        let width = u64::try_from(
            ranges.state.lock().map_err(|_| anyhow::anyhow!("range cache lock poisoned"))?.width,
        )?;
        Ok(Some(Self {
            ranges,
            width,
            pin: Arc::default(),
            charge: 0,
            windows: BTreeMap::new(),
            bytes: 0,
            missing: 0,
            #[cfg(test)]
            planning_steps: 0,
        }))
    }
    pub(in crate::engine::reader) fn shares(&self, ranges: &Arc<Ranges>) -> bool {
        Arc::ptr_eq(&self.ranges, ranges)
    }
    pub(in crate::engine::reader) fn reserve(
        &mut self,
        store: &Arc<dyn ObjectStore>,
        pack: &Pack,
        requested: Range<u64>,
        dense: bool,
    ) -> Result<bool> {
        ensure!(requested.start < requested.end, "empty prefetch range");
        ensure!(requested.end <= pack.bytes, "prefetch range exceeds pack");
        if requested.end - requested.start > u64::try_from(self.ranges.bytes)? {
            return Ok(false);
        }
        let mut pending = Vec::new();
        let mut shared = Vec::new();
        let mut position = requested.start;
        let mut bytes = 0_usize;
        let mut charge = self.charge;
        // A sparse pack may contain unrelated blocks on either side of the selection.
        while position < requested.end {
            #[cfg(test)]
            {
                self.planning_steps += 1;
            }
            let Some((identity, window)) = self.cover(
                store,
                pack,
                position..requested.end,
                dense.then_some(if position == requested.start { 0 } else { position }),
            )?
            else {
                return Ok(false);
            };
            let end = identity
                .1
                .checked_add(u64::try_from(window.length)?)
                .context("prefetch window overflow")?;
            // Each step consumes the entire remainder of its window, so
            // this request cannot select a pending window twice.
            if self.windows.contains_key(&identity) {
                // Defer widening until the entire reservation succeeds.
                if window.bytes.is_none() && window.length > MAX_UNUSED_EDGES {
                    shared.push((identity, position..requested.end.min(end)));
                }
            } else {
                // Budget one pin plus the transient GET response. A resident
                // cover is already charged, but narrowing it can require a copy.
                let response = if window.bytes.is_none() { window.length } else { 0 };
                charge = charge
                    .checked_add(Window::charge(&identity, window.length))
                    .and_then(|n| n.checked_add(response))
                    .context("prefetch workspace overflow")?;
                bytes = bytes.checked_add(window.length).context("prefetch charge overflow")?;
                if pending.len() >= self.ranges.entries - self.windows.len()
                    || bytes > self.ranges.bytes - self.bytes
                {
                    return Ok(false);
                }
                pending.push((identity, window));
            }
            position = requested.end.min(end);
        }
        if !pending.is_empty()
            && let Some(pool) = &self.ranges.capacity
            && !pool.try_admit(self.pin.clone(), charge)?
        {
            return Ok(false);
        }
        for (key, span) in shared {
            let window = self.windows.get_mut(&key).context("missing planned window")?;
            window.needed.start = window.needed.start.min(span.start);
            window.needed.end = window.needed.end.max(span.end);
        }
        self.charge = charge;
        self.bytes += bytes;
        for (identity, window) in pending {
            self.admit_plan(identity, window)?;
        }
        self.ranges.metrics.requested(self.ranges.scan, requested.end - requested.start);
        Ok(true)
    }
    fn admit_plan(&mut self, identity: Identity, mut window: Planned) -> Result<()> {
        if let Some((start, bytes)) = window.bytes.take() {
            let end = identity
                .1
                .checked_add(u64::try_from(window.length)?)
                .context("cached window overflow")?;
            // Materialize only after reservation, before a wider backing
            // allocation can be evicted while this plan waits to run.
            window.bytes = Some((identity.1, super::covered_bytes(start, identity.1..end, bytes)?));
        }
        self.missing = if self.ranges.coalesces() {
            coalesce::missing_after(&self.windows, &identity, &window, self.missing)?
        } else {
            self.missing
                .checked_add(usize::from(window.bytes.is_none()))
                .context("missing-window count overflow")?
        };
        self.windows.insert(identity, window);
        Ok(())
    }
    fn cover(
        &self,
        store: &Arc<dyn ObjectStore>,
        pack: &Pack,
        request: Range<u64>,
        read_ahead_start: Option<u64>,
    ) -> Result<Option<(Identity, Planned)>> {
        let position = request.start;
        // Uploaded windows can be shorter than the aligned fetch width.
        // Reuse planned covers even if the resident copy has been evicted.
        // A pinned neighbor may end inside the aligned fetch but before position.
        let aligned = position / self.width * self.width;
        let start = aligned.saturating_sub(u64::try_from(super::WINDOW_BYTES)?);
        let keys = (pack.clone(), start, 0)..=(pack.clone(), position, u64::MAX);
        let dense = read_ahead_start.is_some();
        let mut lower = read_ahead_start.unwrap_or(position);
        let upper = if dense { pack.bytes } else { request.end };
        for (identity, window) in self.windows.range(keys).rev() {
            lower = lower.max(identity.1 + u64::try_from(window.length)?);
            if position < lower {
                return Ok(Some((identity.clone(), window.clone())));
            }
        }
        let state =
            self.ranges.state.lock().map_err(|_| anyhow::anyhow!("range cache lock poisoned"))?;
        if let Some(hit) = state.resident(pack, position, position + 1)? {
            return self.cached_cover(store, request, hit, dense).map(Some);
        }
        let mut bounds = lower..upper;
        if let Some((key, window)) = state.pinned_window(pack, &request, Some(&mut bounds))? {
            return self.cached_cover(store, request, (&key, &window), dense).map(Some);
        }
        let Some(width) = self.ranges.fitting_width(pack, position, self.width)? else {
            return Ok(None);
        };
        bounds.end = self
            .windows
            .range((pack.clone(), position, 0)..)
            .next()
            .filter(|(key, _)| key.0 == *pack)
            .map_or(bounds.end, |(key, _)| key.1.min(bounds.end));
        let identity = state.gap(pack, position, width, bounds)?;
        drop(state);
        let length = usize::try_from(identity.2.min(pack.bytes - identity.1))?;
        let needed = position..request.end.min(identity.1 + u64::try_from(length)?);
        Ok(Some((
            identity,
            Planned { needed, store: store.clone(), bytes: None, length, retain: dense },
        )))
    }
    fn cached_cover(
        &self,
        store: &Arc<dyn ObjectStore>,
        request: Range<u64>,
        (identity, window): (&Identity, &Window),
        dense: bool,
    ) -> Result<(Identity, Planned)> {
        let identity = identity.clone();
        let start = request.start / self.width * self.width;
        let end = start.saturating_add(self.width).min(identity.0.bytes);
        let cached_end = identity
            .1
            .checked_add(u64::try_from(window.bytes.len())?)
            .context("cached range overflow")?;
        // A block straddling a cached window and a miss needs only the
        // resident suffix. Do not carry the already consumed prefix into
        // the next read-ahead reservation.
        let bytes = Some((identity.1, window.bytes.clone()));
        let (identity, length) =
            if dense && self.width < identity.2 && start >= identity.1 && end <= cached_end {
                ((identity.0, start, self.width), usize::try_from(end - start)?)
            } else if !dense || (request.start > identity.1 && request.end > cached_end) {
                let length = request.end.min(cached_end) - request.start;
                ((identity.0, request.start, length), usize::try_from(length)?)
            } else {
                (identity, window.bytes.len())
            };
        Ok((
            identity,
            Planned { needed: request, store: store.clone(), bytes, length, retain: false },
        ))
    }
    pub(crate) fn ready(plans: &[Self]) -> bool {
        plans.iter().map(|plan| plan.missing).sum::<usize>()
            >= crate::engine::reader::READ_CONCURRENCY
    }
    pub(crate) async fn load(plans: Vec<Self>) -> Result<ReadGuard> {
        let mut pins = Vec::new();
        for plan in &plans {
            if !plan.windows.is_empty() {
                plan.ranges.register(&plan.pin)?;
                pins.push(plan.pin.clone());
            }
        }
        stream::iter(coalesce::groups(plans)?.into_iter().map(Ok))
            .try_for_each_concurrent(crate::engine::reader::READ_CONCURRENCY, coalesce::Group::load)
            .await?;
        Ok(ReadGuard { _pins: pins })
    }
}

#[cfg(test)]
mod tests;
