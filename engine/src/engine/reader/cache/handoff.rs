//! Generated filters remain private until all sibling uploads succeed.
use super::BlockCache;
use anyhow::{Context, Result, ensure};
use std::sync::Arc;
impl BlockCache {
    /// Reuse a sibling's workspace; never multiply the cap by arrangement count.
    /// Input scans still peek at foreground blocks without admission or LRU changes.
    pub(crate) fn output(parent: Arc<Self>) -> Arc<Self> {
        if parent.staged {
            return parent;
        }
        let parent = parent.parent.clone().unwrap_or(parent);
        let mut filters = super::filter::Filters::new(parent.bytes, parent.entries);
        filters.capacity.clone_from(&parent.capacity);
        Arc::new(Self {
            capacity: parent.capacity.clone(),
            pins: parent.pins.clone(),
            upload: parent.upload.clone(),
            index: parent.index.clone(),
            bytes: parent.bytes,
            entries: parent.entries,
            encoded: parent.encoded.clone(),
            ranges: parent.ranges.clone(),
            points: parent.points.clone(),
            filters: Arc::new(filters),
            parent: Some(parent),
            staged: true,
            state: Arc::default(),
        })
    }
    pub(crate) fn promote(&self) -> Result<()> {
        ensure!(self.staged, "output promotion requires a workspace");
        let parent = self.parent.as_ref().context("output workspace has no foreground cache")?;
        self.filters.promote(&parent.filters)
    }
}
