//! Conservative running credits; weak-backed credits retire at bounded sweeps.
use super::{Allocation, Invariant, Owner, Pool};
use anyhow::Result;
use std::{
    collections::BTreeMap,
    sync::{Arc, Weak},
    time::{Duration, Instant},
};

#[derive(Debug)]
pub(super) struct Entry {
    pub(super) allocation: Weak<Allocation>,
    pub(super) tenant: Arc<str>,
    pub(super) bytes: usize,
}
#[derive(Debug, Default)]
pub(super) struct State {
    pub(super) allocations: BTreeMap<usize, Entry>,
    pub(super) owners: Vec<Owner>,
    pub(super) hand: usize,
    pub(super) peak: usize,
    pub(super) total: usize,
    pub(super) tenants: BTreeMap<Arc<str>, usize>,
    broken: bool,
    last_sweep: Option<Instant>,
}
impl State {
    pub(super) fn check(&self) -> Result<()> {
        if self.broken {
            return Err(Invariant("capacity credit accounting broken").into());
        }
        Ok(())
    }
    pub(super) fn fits(&self, tenant: &str, bytes: usize, pool: &Pool) -> bool {
        self.total.checked_add(bytes).is_some_and(|n| n <= pool.limit)
            && !self.tenant_full(tenant, bytes, pool)
    }
    pub(super) fn tenant_full(&self, tenant: &str, bytes: usize, pool: &Pool) -> bool {
        self.tenants
            .get(tenant)
            .copied()
            .unwrap_or(0)
            .checked_add(bytes)
            .is_none_or(|n| n > pool.tenant_limit)
    }
    pub(super) fn charge(&mut self, tenant: &Arc<str>, bytes: usize) -> Result<()> {
        self.check()?;
        if bytes == 0 {
            return Ok(());
        }
        let total = self.total.checked_add(bytes).ok_or(Invariant("capacity credit overflow"))?;
        let charged = self
            .tenants
            .get(tenant)
            .copied()
            .unwrap_or(0)
            .checked_add(bytes)
            .ok_or(Invariant("tenant credit overflow"))?;
        self.total = total;
        self.tenants.insert(tenant.clone(), charged);
        self.peak = self.peak.max(total);
        Ok(())
    }
    fn release(
        total: &mut usize,
        tenants: &mut BTreeMap<Arc<str>, usize>,
        tenant: &str,
        bytes: usize,
    ) -> Result<()> {
        if bytes == 0 {
            return Ok(());
        }
        let remaining = total.checked_sub(bytes).ok_or(Invariant("capacity credit underflow"))?;
        let charged = tenants.get_mut(tenant).ok_or(Invariant("tenant credit missing"))?;
        *charged = charged.checked_sub(bytes).ok_or(Invariant("tenant credit underflow"))?;
        *total = remaining;
        if *charged == 0 {
            tenants.remove(tenant);
        }
        Ok(())
    }
    pub(super) fn sweep(&mut self) -> Result<()> {
        self.check()?;
        for (_, entry) in
            self.allocations.extract_if(.., |_, entry| entry.allocation.strong_count() == 0)
        {
            Self::release(&mut self.total, &mut self.tenants, &entry.tenant, entry.bytes)
                .inspect_err(|_| self.broken = true)?;
        }
        self.last_sweep = Some(Instant::now());
        Ok(())
    }
    pub(super) fn release_owned(&mut self, tenant: &str, bytes: usize) {
        if Self::release(&mut self.total, &mut self.tenants, tenant, bytes).is_err() {
            self.broken = true;
        }
    }
    pub(super) fn observe(&mut self) -> Result<()> {
        self.check()?;
        if self.last_sweep.is_none_or(|at| at.elapsed() >= Duration::from_secs(1)) {
            self.sweep()?;
        }
        Ok(())
    }
}
