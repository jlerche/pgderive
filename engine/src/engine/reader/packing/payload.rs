//! The charge follows the allocation through the queue and every Bytes clone.
use crate::engine::capacity::Admission;
use anyhow::{Context as _, Result};
use std::ops::Deref;

pub(in crate::engine::reader) struct Payload {
    data: Vec<u8>,
    pool: Option<Admission>,
}

impl Payload {
    pub(in crate::engine::reader) const fn new(pool: Option<Admission>) -> Self {
        Self { data: Vec::new(), pool }
    }

    pub(in crate::engine::reader) fn encoded(
        pool: Option<Admission>,
        data: Vec<u8>,
    ) -> Result<Self> {
        if let Some(pool) = &pool {
            pool.reserve_upload(data.capacity())?;
        }
        Ok(Self { data, pool })
    }

    pub(in crate::engine::reader) fn resident(&self, data: Vec<u8>) -> Result<Option<Self>> {
        if let Some(pool) = &self.pool
            && !pool.reserve(data.capacity())?
        {
            return Ok(None);
        }
        Ok(Some(Self { data, pool: self.pool.clone() }))
    }

    pub(in crate::engine::reader) fn take(&mut self) -> Self {
        let next = Self::new(self.pool.clone());
        std::mem::replace(self, next)
    }

    pub(in crate::engine::reader) fn append_frame(&mut self, data: Vec<u8>) -> Result<()> {
        self.merge(Self::encoded(self.pool.clone(), data)?)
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
            match &self.pool {
                Some(pool) if required => pool.reserve_upload(capacity)?,
                Some(pool) if !pool.reserve(capacity)? => return Ok(false),
                _ => {}
            }
            let mut data = Vec::with_capacity(capacity);
            data.extend_from_slice(self);
            *self = Self { data, pool: self.pool.clone() };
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
