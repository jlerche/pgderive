//! The charge follows the allocation through the queue and every Bytes clone.
use crate::engine::capacity::Admission;
use anyhow::{Context as _, Result, ensure};
use std::ops::Deref;

pub(in crate::engine::reader) struct Payload {
    data: Vec<u8>,
    pool: Option<Admission>,
}

impl Payload {
    pub(in crate::engine::reader) const fn new(pool: Option<Admission>) -> Self {
        Self { data: Vec::new(), pool }
    }

    pub(in crate::engine::reader) fn compress(&self, bytes: &[u8]) -> Result<Self> {
        // Reserve the same upper bound Zstd needs before allocating output.
        // The payload owns the credit even if compressor setup or encoding fails.
        let capacity = zstd::zstd_safe::compress_bound(bytes.len());
        let mut frame = self.allocate(capacity, true)?.context("missing compression buffer")?;
        zstd::bulk::Compressor::new(6)?.compress_to_buffer(bytes, &mut frame.data)?;
        ensure!(
            frame.len() <= super::super::compression::STORED_LIMIT,
            "compressed block exceeds stored byte limit"
        );
        Ok(frame)
    }

    #[cfg(test)]
    pub(in crate::engine::reader) fn fixture(
        pool: Option<Admission>,
        data: &[u8],
        capacity: usize,
    ) -> Result<Self> {
        let mut frame =
            Self::new(pool).allocate(capacity, true)?.context("missing fixture buffer")?;
        ensure!(data.len() <= capacity, "fixture exceeds allocation");
        frame.data.extend_from_slice(data);
        Ok(frame)
    }

    fn allocate(&self, capacity: usize, required: bool) -> Result<Option<Self>> {
        match &self.pool {
            Some(pool) if required => pool.reserve_upload(capacity)?,
            Some(pool) if !pool.reserve(capacity)? => return Ok(None),
            _ => {}
        }
        Ok(Some(Self { data: Vec::with_capacity(capacity), pool: self.pool.clone() }))
    }

    pub(in crate::engine::reader) fn resident(
        &self,
        ranges: &super::super::cache::range::Ranges,
        pack: &super::Pack,
        range: &std::ops::Range<u64>,
    ) -> Result<Option<Self>> {
        let mut frame = Self::new(self.pool.clone());
        Ok(ranges.copy_resident(pack, range, &mut frame.data, self.pool.as_ref())?.then_some(frame))
    }

    pub(in crate::engine::reader) fn take(&mut self) -> Self {
        let next = Self::new(self.pool.clone());
        std::mem::replace(self, next)
    }

    pub(in crate::engine::reader) fn merge(&mut self, other: Self) -> Result<()> {
        if self.is_empty() {
            *self = other;
            return Ok(());
        }
        self.append(&other, true)?;
        Ok(())
    }

    pub(in crate::engine::reader) fn try_append(&mut self, bytes: &[u8]) -> Result<bool> {
        self.append(bytes, false)
    }

    fn append(&mut self, bytes: &[u8], required: bool) -> Result<bool> {
        let length = self.len().checked_add(bytes.len()).context("upload size overflow")?;
        if length > self.data.capacity() {
            // The old allocation stays live during growth, as does the input
            // of a coalesced sibling. Charge the complete replacement first.
            let capacity =
                length.checked_next_power_of_two().context("upload capacity overflow")?;
            let Some(mut next) = self.allocate(capacity, required)? else { return Ok(false) };
            next.data.extend_from_slice(self);
            *self = next;
        }
        self.data.extend_from_slice(bytes);
        Ok(true)
    }
}

impl Deref for Payload {
    type Target = [u8];
    fn deref(&self) -> &[u8] {
        &self.data
    }
}
impl AsRef<[u8]> for Payload {
    fn as_ref(&self) -> &[u8] {
        self
    }
}
impl Drop for Payload {
    fn drop(&mut self) {
        if let Some(pool) = &self.pool
            && self.data.capacity() > 0
        {
            let bytes = self.data.capacity();
            drop(std::mem::take(&mut self.data));
            pool.release(bytes);
        }
    }
}
