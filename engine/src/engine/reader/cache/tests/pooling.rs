use super::super::*;
use crate::engine::capacity::{Pool, Reclaim};
use anyhow::Context as _;
use std::sync::Arc;

fn cache(pool: &Arc<Pool>, tenant: &str) -> Result<Arc<BlockCache>> {
    let admission = pool.tenant(tenant);
    let cache = Arc::new(
        BlockCache::new(8192, 8).with_capacity(Some((admission.clone(), admission.clone())))?,
    );
    let owner: Arc<dyn Reclaim> = cache.clone();
    admission.register(&owner)?;
    Ok(cache)
}

#[test]
fn identical_keys_from_different_tenants_never_share_values() -> Result<()> {
    let pool = Pool::new(4096, 4096)?;
    let alice = cache(&pool, "alice")?;
    let bob = cache(&pool, "bob")?;
    alice.insert("same", "same".into(), Arc::new(vec![((1_i64, 10_i64), 1)]), 1024)?;
    bob.insert("same", "same".into(), Arc::new(vec![((1_i64, 20_i64), 1)]), 1024)?;
    assert_eq!(alice.get::<i64, i64>("same", "same")?.as_deref(), Some(&vec![((1, 10), 1)]));
    assert_eq!(bob.get::<i64, i64>("same", "same")?.as_deref(), Some(&vec![((1, 20), 1)]));
    assert_eq!(pool.stats()?.tenants.len(), 2);
    Ok(())
}

#[test]
fn evicted_cache_rows_keep_credit_until_the_last_pin_drops() -> Result<()> {
    let pool = Pool::new(2048, 2048)?;
    let alice = cache(&pool, "alice")?;
    let bob = cache(&pool, "bob")?;
    let pin = Arc::new(vec![((1_i64, 10_i64), 1)]);
    alice.insert("same", "same".into(), pin.clone(), 1024)?;
    let value = Arc::new(vec![((1_i64, 20_i64), 1)]);
    let pressure = bob
        .insert("same", "same".into(), value.clone(), 1024)
        .err()
        .context("expected pin contention")?;
    assert!(!pressure.is::<crate::engine::execution::CapacityExceeded>());
    assert!(bob.get::<i64, i64>("same", "same")?.is_none());
    assert!(pool.stats()?.tenants.contains_key("alice"));
    drop(pin);
    bob.insert("same", "same".into(), value, 1024)?;
    assert!(bob.get::<i64, i64>("same", "same")?.is_some());
    assert!(!pool.stats()?.tenants.contains_key("alice"));
    assert!(pool.stats()?.peak <= 2048);
    Ok(())
}

#[test]
fn filters_can_reclaim_their_own_previous_entries() -> Result<()> {
    let probe = Pool::new(8192, 8192)?;
    let first = cache(&probe, "alice")?;
    first.filters.remember(
        BlockCache::filter_identity::<i64, i64>("first", "frame"),
        &[((1_i64, 2_i64), 1)],
    )?;
    let charge = probe.stats()?.used;
    assert!(charge > 0);
    let pool = Pool::new(charge, charge)?;
    let owner = cache(&pool, "alice")?;
    owner.filters.remember(
        BlockCache::filter_identity::<i64, i64>("first", "frame"),
        &[((1_i64, 2_i64), 1)],
    )?;
    owner.filters.remember(
        BlockCache::filter_identity::<i64, i64>("other", "frame"),
        &[((3_i64, 4_i64), 1)],
    )?;
    assert_eq!(owner.filters.stats()?.1, 1);
    assert_eq!(pool.stats()?.used, charge);
    Ok(())
}

#[test]
fn oversized_page_does_not_reclaim_its_own_filter() -> Result<()> {
    let pool = Pool::new(8192, 1024)?;
    let owner = cache(&pool, "alice")?;
    let error = owner
        .insert("s", "frame".into(), Arc::new(vec![((1_i64, 2_i64), 1)]), 2048)
        .err()
        .context("expected oversized page")?;
    assert!(error.is::<crate::engine::execution::CapacityExceeded>());
    let stats = owner.stats()?;
    assert_eq!(stats.entries, 0);
    assert_eq!(stats.filter_entries, 1);
    assert_eq!(pool.stats()?.used, stats.filter_bytes);
    Ok(())
}

#[test]
fn disabled_cursor_and_scan_share_pin_credits_until_last_owner() -> Result<()> {
    let pool = Pool::new(1024, 1024)?;
    let disabled = Arc::new(
        BlockCache::new(0, 0).with_capacity(Some((pool.tenant("alice"), pool.tenant("alice"))))?,
    );
    let cursor = BlockCache::cursor(disabled.clone());
    let scan = BlockCache::scan(disabled);
    let held = Arc::new(vec![((1_i64, 2_i64), 1)]);
    cursor.insert("s", "a".into(), held.clone(), 768)?;
    let charged = pool.stats()?.used;
    assert!(charged > 768);
    scan.insert("s", "a".into(), held.clone(), 768)?;
    assert_eq!(pool.stats()?.used, charged);
    drop((cursor, scan));
    assert_eq!(pool.stats()?.used, charged);
    drop(held);
    assert_eq!(pool.stats()?.used, 0);
    Ok(())
}
