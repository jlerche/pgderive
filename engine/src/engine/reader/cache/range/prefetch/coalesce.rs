//! Merge only contiguous planned misses; never bridge unread gaps.
use super::{Identity, Pinned, Planned, Ranges, ReadAhead, Window};
use anyhow::{Context as _, Result, ensure};
use std::sync::Arc;

pub(super) struct Group {
    ranges: Arc<Ranges>,
    pin: Arc<Pinned>,
    windows: Vec<(Identity, Planned)>,
}
pub(super) fn groups(plans: Vec<ReadAhead>) -> Result<Vec<Group>> {
    let mut groups: Vec<Group> = Vec::new();
    for plan in plans {
        for (identity, window) in plan.windows {
            let previous = groups
                .last_mut()
                .filter(|group| Arc::ptr_eq(&group.pin, &plan.pin) && plan.ranges.coalesces());
            if let Some(previous) = previous
                && adjacent(
                    {
                        let (key, value) = previous.windows.last().context("empty read group")?;
                        (key, value)
                    },
                    (&identity, &window),
                )?
            {
                previous.windows.push((identity, window));
            } else {
                groups.push(Group {
                    pin: plan.pin.clone(),
                    ranges: plan.ranges.clone(),
                    windows: vec![(identity, window)],
                });
            }
        }
    }
    Ok(groups)
}
pub(super) fn adjacent(left: (&Identity, &Planned), right: (&Identity, &Planned)) -> Result<bool> {
    let (last, prior) = left;
    let (next, window) = right;
    Ok(prior.bytes.is_none()
        && window.bytes.is_none()
        && Arc::ptr_eq(&prior.store, &window.store)
        && last.0 == next.0
        && last.1.checked_add(u64::try_from(prior.length)?).context("read group overflow")?
            == next.1)
}
pub(super) fn missing_after(
    windows: &std::collections::BTreeMap<Identity, Planned>,
    identity: &Identity,
    window: &Planned,
    missing: usize,
) -> Result<usize> {
    use std::ops::Bound::{Excluded, Unbounded};
    let previous = windows.range(..identity.clone()).next_back();
    let next = windows.range((Excluded(identity.clone()), Unbounded)).next();
    let before = previous
        .map(|(key, value)| adjacent((key, value), (identity, window)))
        .transpose()?
        .unwrap_or(false);
    let after = next
        .map(|(key, value)| adjacent((identity, window), (key, value)))
        .transpose()?
        .unwrap_or(false);
    let removed =
        previous.zip(next).map(|(left, right)| adjacent(left, right)).transpose()?.unwrap_or(false);
    missing
        .checked_add(usize::from(window.bytes.is_none()) + usize::from(removed))
        .and_then(|count| count.checked_sub(usize::from(before) + usize::from(after)))
        .context("invalid missing-window components")
}
impl Group {
    pub(super) async fn load(mut self) -> Result<()> {
        // A small demand straddling two wide windows can use the same
        // compact read as an isolated miss. Both reservations stay charged.
        if let [(_, first), (_, last)] = self.windows.as_mut_slice()
            && last.needed.end - first.needed.start <= u64::try_from(super::MAX_UNUSED_EDGES)?
            && first.length > super::MAX_UNUSED_EDGES
            && last.length > super::MAX_UNUSED_EDGES
            && first.retain == last.retain
        {
            first.needed.end = last.needed.end;
            first.length += last.length;
            self.windows.pop();
        }
        if let [(key, plan)] = self.windows.as_mut_slice() {
            if let Some((_, bytes)) = plan.bytes.take() {
                return self.pin.insert(key.clone(), Window::new(bytes));
            }
            // Keep adjacent misses together. Trim isolated reads before taking flight locks.
            let span = plan.needed.end - plan.needed.start;
            let length = usize::try_from(span)?;
            if plan.length > length + super::MAX_UNUSED_EDGES {
                key.1 = plan.needed.start;
                key.2 = span;
                plan.length = length;
            }
        }
        self.load_contiguous().await
    }
    async fn load_contiguous(self) -> Result<()> {
        // Use the same stripes as ordinary window fetches, in one global order.
        // Cancellation releases every guard without advancing a probe cursor.
        let mut stripes = self
            .windows
            .iter()
            // Pin-only reads publish no resident window for a waiter to reuse.
            .filter(|(_, window)| window.retain)
            .map(|(identity, _)| Ranges::stripe(identity))
            .collect::<Result<Vec<_>>>()?;
        stripes.sort_unstable();
        stripes.dedup();
        #[cfg(test)]
        let flight_start = tokio::time::Instant::now();
        #[cfg(test)]
        let stripe_count = stripes.len();
        let mut guards = Vec::new();
        for stripe in stripes {
            guards.push(self.ranges.flights[stripe].lock().await);
        }
        #[cfg(test)]
        {
            let mut state = self
                .ranges
                .state
                .lock()
                .map_err(|_| anyhow::anyhow!("range cache lock poisoned"))?;
            state.flight_wait_us += flight_start.elapsed().as_micros();
            state.flight_groups += 1;
            state.flight_stripes += stripe_count;
        }
        let mut loaded = Vec::with_capacity(self.windows.len());
        let evict = {
            let mut state = self
                .ranges
                .state
                .lock()
                .map_err(|_| anyhow::anyhow!("range cache lock poisoned"))?;
            for (identity, _) in &self.windows {
                loaded.push(state.get_or_cover(identity)?.map(Window::new));
            }
            // Count a contiguous miss once, regardless of size. After one
            // miss per resident window without a hit, allow replacement.
            if self.windows.len() > 1 && loaded.iter().all(Option::is_none) {
                state.missed_groups = state.missed_groups.saturating_add(1);
            }
            self.windows.len() == 1 || state.missed_groups >= state.windows.len()
        };
        let mut position = 0;
        while position < loaded.len() {
            if loaded[position].is_some() {
                position += 1;
                continue;
            }
            let first = position;
            while position < loaded.len() && loaded[position].is_none() {
                position += 1;
            }
            self.load_span(first..position, &mut loaded).await?;
        }
        for ((identity, plan), window) in self.windows.into_iter().zip(loaded) {
            let window = window.context("missing coalesced window")?;
            if plan.retain {
                self.ranges.retain(identity.clone(), window.clone(), evict)?;
            }
            self.pin.insert(identity, window)?;
        }
        drop(guards);
        Ok(())
    }

    async fn load_span(
        &self,
        span: std::ops::Range<usize>,
        loaded: &mut [Option<Window>],
    ) -> Result<()> {
        let (first, request) = &self.windows[span.start];
        let (last, tail) = &self.windows[span.end - 1];
        let end =
            last.1.checked_add(u64::try_from(tail.length)?).context("coalesced end overflow")?;
        let bytes = self.ranges.load(&request.store, &first.0.path, first.1..end).await?;
        ensure!(u64::try_from(bytes.len())? == end - first.1, "coalesced range length mismatch");
        for index in span {
            let (identity, window) = &self.windows[index];
            let start = usize::try_from(identity.1 - first.1)?;
            let part = bytes
                .get(start..start + window.length)
                .context("coalesced window outside response")?;
            loaded[index] = Some(Window::new(Arc::new(part.to_vec())));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::{Group, Planned, Ranges, ReadAhead, groups};
    use crate::engine::tests::store::Store;
    use anyhow::{Context as _, Result};
    use object_store::ObjectStore;
    use std::sync::Arc;

    #[test]
    fn overlapping_covers_and_bridges_keep_readiness_equal_to_missing_groups() -> Result<()> {
        let ranges = Arc::new(Ranges::new(512 * 1024, 8));
        let store: Arc<dyn ObjectStore> = Arc::new(Store::unpaced());
        let mut plan = ReadAhead::new(ranges)?.context("missing planner")?;
        for (start, length, cached) in [
            (0, 65_536, false),
            (131_072, 65_536, false),
            (65_536, 65_536, false),
            (100_000, 100_000, true),
            (196_608, 65_536, false),
        ] {
            let identity = (
                crate::engine::reader::format::Pack { path: "pack".into(), bytes: 300_000 },
                start,
                length,
            );
            let window = Planned {
                needed: start..start + length,
                store: store.clone(),
                bytes: cached.then(|| (start, Arc::new(vec![0; 100_000]))),
                length: usize::try_from(length)?,
                retain: true,
            };
            plan.admit_plan(identity, window)?;
            let snapshot = ReadAhead {
                windows: plan.windows.clone(),
                ..ReadAhead::new(plan.ranges.clone())?.context("missing planner")?
            };
            let actual = groups(vec![snapshot])?
                .iter()
                .filter(|Group { windows, .. }| {
                    windows.iter().any(|(_, window)| window.bytes.is_none())
                })
                .count();
            assert_eq!(plan.missing, actual);
        }
        assert_eq!(plan.missing, 2);
        Ok(())
    }
}
