//! Scoped read-ahead ownership, separate from long-lived cache admission.
use super::{Identity, Pack, Ranges, State, Window};
use anyhow::Result;
use std::{
    collections::BTreeMap,
    ops::Range,
    sync::{Arc, Mutex, Weak},
};

#[derive(Default)]
pub(super) struct Pinned {
    pub(super) windows: Mutex<BTreeMap<Identity, Window>>,
}
/// Keeps planned payloads alive independently of long-lived cache admission.
/// Pooled readers reserve the plan's payload, response and map charges before
/// loading. Each reservation follows its pin through cancellation or guard drop.
#[must_use = "hold the read-ahead guard through consumption of the planned rows"]
pub struct ReadGuard {
    pub(super) _pins: Vec<Arc<Pinned>>,
}
impl Pinned {
    pub(super) fn insert(&self, identity: Identity, window: Window) -> Result<()> {
        self.windows
            .lock()
            .map_err(|_| anyhow::anyhow!("pinned range lock poisoned"))?
            .insert(identity, window);
        Ok(())
    }
}
impl Ranges {
    pub(super) fn register(&self, pin: &Arc<Pinned>) -> Result<()> {
        let mut state =
            self.state.lock().map_err(|_| anyhow::anyhow!("range cache lock poisoned"))?;
        state.pins.retain(|pin| pin.strong_count() > 0);
        state.pins.push(Arc::downgrade(pin));
        drop(state);
        Ok(())
    }
}
impl State {
    pub(super) fn pinned_window(
        &self,
        pack: &Pack,
        requested: &Range<u64>,
        complete: bool,
    ) -> Result<Option<(Identity, Window)>> {
        for pin in self.pins.iter().filter_map(Weak::upgrade) {
            let windows =
                pin.windows.lock().map_err(|_| anyhow::anyhow!("pinned range lock poisoned"))?;
            for (identity, window) in windows.iter() {
                let end = identity.1 + u64::try_from(window.bytes.len())?;
                if identity.0 == *pack
                    && identity.1 <= requested.start
                    && requested.start < end
                    && (!complete || requested.end <= end)
                {
                    return Ok(Some((identity.clone(), window.clone())));
                }
            }
        }
        Ok(None)
    }
}
