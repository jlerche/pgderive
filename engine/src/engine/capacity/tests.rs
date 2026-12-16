use super::*;
use crate::engine::{
    Batch,
    reader::BatchReader,
    trace::{Run, TraceSnapshot},
};
use std::collections::BTreeMap;

#[test]
fn unused_capacity_is_borrowed_but_tenant_ceilings_hold() -> Result<()> {
    let pool = Pool::new(16, 12)?;
    let alice = pool.tenant("alice");
    let bob = pool.tenant("bob");
    let first = Arc::new(vec![1_u8]);
    let second = Arc::new(vec![2_u8]);
    let extra = Arc::new(vec![3_u8]);
    assert!(alice.try_admit(first.clone(), 8)?);
    assert!(bob.try_admit(second.clone(), 8)?);
    assert!(!alice.try_admit(extra.clone(), 4)?);
    drop(second);
    assert!(alice.try_admit(extra.clone(), 4)?);
    assert!(!alice.try_admit(Arc::new(vec![4_u8]), 1)?);
    assert_eq!(pool.stats()?.used, 12);
    assert_eq!(pool.stats()?.peak, 16);
    drop((first, extra));
    assert_eq!(pool.stats()?.used, 0);
    Ok(())
}

#[test]
fn failed_multi_allocation_admission_is_atomic() -> Result<()> {
    let pool = Pool::new(16, 16)?;
    let admission = pool.tenant("alice");
    let first = Arc::new(vec![1_u8]);
    let second = Arc::new(vec![2_u8]);
    assert!(admission.admit_memory(vec![(first.clone(), 10), (second.clone(), 10)]).is_err());
    assert_eq!(pool.stats()?.used, 0);
    let held = Arc::new(vec![3_u8]);
    assert!(admission.try_admit(held.clone(), 8)?);
    assert!(admission.admit_memory(vec![(first.clone(), 6), (second.clone(), 6)]).is_err());
    assert_eq!(pool.stats()?.used, 8);
    drop((first, second, held));
    Ok(())
}

#[tokio::test]
async fn memtable_credit_follows_rows_pinned_by_a_cursor() -> Result<()> {
    let batch = Arc::new(Batch::from_updates([((1_i64, 2_i64), 1)])?);
    let trace = TraceSnapshot::empty().append_validated(Run::Memory(batch.clone()), 1)?;
    let charge = trace.memory_charge();
    let pool = Pool::new(charge, charge)?;
    pool.tenant("alice").admit_memory(trace.memory_allocations()?)?;
    let pin = batch.cursor().await?;
    drop((trace, batch));
    assert_eq!(pool.stats()?.used, charge);
    drop(pin);
    assert_eq!(pool.stats()?.used, 0);
    Ok(())
}

#[test]
fn allocation_identity_cannot_be_reassigned_to_another_tenant() -> Result<()> {
    let pool = Pool::new(16, 16)?;
    let value = Arc::new(vec![1_u8]);
    assert!(pool.tenant("alice").try_admit(value.clone(), 8)?);
    assert!(pool.tenant("bob").try_admit(value, 8).is_err());
    Ok(())
}

#[test]
fn increasing_existing_charge_can_reclaim_from_another_tenant() -> Result<()> {
    #[derive(Debug)]
    struct Reclaimable(Mutex<Option<Arc<Vec<u8>>>>);
    impl Reclaim for Reclaimable {
        fn reclaim(&self) {
            if let Ok(mut allocation) = self.0.lock() {
                drop(allocation.take());
            }
        }
    }

    let pool = Pool::new(16, 12)?;
    let alice = pool.tenant("alice");
    let bob = pool.tenant("bob");
    let live = Arc::new(vec![1_u8]);
    let cached = Arc::new(vec![2_u8]);
    assert!(alice.try_admit(live.clone(), 8)?);
    assert!(bob.try_admit(cached.clone(), 6)?);
    let owner: Arc<dyn Reclaim> = Arc::new(Reclaimable(Mutex::new(Some(cached))));
    bob.register(&owner)?;

    assert!(alice.retain(live.clone(), 12)?);
    assert_eq!(pool.stats()?.tenants, BTreeMap::from([("alice".into(), 12)]));
    drop(live);
    assert_eq!(pool.stats()?.used, 0);
    Ok(())
}

fn sample_pool(
    pool: &crate::engine::capacity::Pool,
    active: &Admission,
    expected: usize,
) -> Result<(u128, u128, u128)> {
    use std::time::Instant;
    let began = Instant::now();
    for _ in 0..20_000 {
        assert!(active.reserve(256)?);
        active.release(256);
    }
    let active_us = began.elapsed().as_micros();
    let expected_json = serde_json::json!(expected);
    let began = Instant::now();
    for _ in 0..1000 {
        let observed = serde_json::to_value(pool.observation("active")?)?;
        assert_eq!(observed["used"], expected_json);
    }
    let diagnostics_us = began.elapsed().as_micros();
    let began = Instant::now();
    for _ in 0..1000 {
        assert_eq!(pool.stats()?.used, expected);
    }
    Ok((active_us, diagnostics_us, began.elapsed().as_micros()))
}

#[test]
#[ignore = "manual weak-cache retained-state admission scaling evidence"]
fn pooled_weak_cache_admission_scaling() -> Result<()> {
    let pool = crate::engine::capacity::Pool::new(64 * 1024 * 1024, 64 * 1024 * 1024)?;
    let admission = pool.tenant("idle");
    let rows = (0..100_000).map(|_| Arc::new(vec![42_u8])).collect::<Vec<_>>();
    for row in &rows {
        assert!(admission.try_admit(row.clone(), 256)?);
    }
    let active = pool.tenant("active");
    let expected = 256 * rows.len();
    let (active_us, diagnostics_us, stats_us) = sample_pool(&pool, &active, expected)?;
    eprintln!(
        "{}",
        serde_json::json!({"retained_cache_entries":rows.len(),"active_20k_us":active_us,"diagnostics_1k_us":diagnostics_us,"explicit_stats_1k_us":stats_us})
    );
    drop(rows);
    assert_eq!(pool.stats()?.used, 0);
    Ok(())
}

#[test]
fn shared_memory_is_charged_once_at_the_largest_requested_size() -> Result<()> {
    let pool = Pool::new(16, 16)?;
    let admission = pool.tenant("alice");
    let a = Arc::new(vec![1_u8]);
    let b = Arc::new(vec![1_u8]);
    admission.admit_memory(vec![(a.clone(), 3), (b.clone(), 7), (a.clone(), 9), (a.clone(), 1)])?;
    assert_eq!(pool.stats()?.used, 16);
    assert!(admission.admit_memory(vec![(a.clone(), 10), (a.clone(), 2)]).is_err());
    drop(b);
    assert_eq!(pool.stats()?.used, 9);
    admission.admit_memory(vec![(a.clone(), 8), (a.clone(), 11)])?;
    assert_eq!(pool.stats()?.used, 11);
    drop(a);
    assert_eq!(pool.stats()?.used, 0);
    Ok(())
}

#[test]
fn empty_admissions_do_not_accumulate_idle_tenants() -> Result<()> {
    let pool = Pool::new(16, 16)?;
    let admission = pool.tenant("empty");
    admission.admit_memory(Vec::new())?;
    assert!(admission.reserve(0)?);
    assert!(pool.stats()?.tenants.is_empty());
    admission.release(0);
    assert!(admission.try_admit(Arc::new(Vec::<u8>::new()), 0)?);
    assert!(pool.stats()?.tenants.is_empty());
    Ok(())
}
