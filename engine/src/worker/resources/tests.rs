use super::*;

#[test]
fn process_limits_reject_zero_inconsistent_and_unknown_settings() -> Result<()> {
    Limits::default().validate()?;
    assert!(Limits { pin_bytes: 0, ..Limits::default() }.validate().is_err());
    assert!(
        Limits { upload_bytes_per_tenant: usize::MAX, ..Limits::default() }.validate().is_err()
    );
    assert!(Limits { max_queries: 0, ..Limits::default() }.validate().is_err());
    assert!(Limits { cache_bytes_per_tenant: usize::MAX, ..Limits::default() }.validate().is_err());
    assert!(serde_json::from_value::<Limits>(serde_json::json!({"unknown":1})).is_err());
    Ok(())
}

#[test]
fn memtable_pressure_wakes_checkpoint_owners_without_evicting_read_caches() -> Result<()> {
    use crate::engine::capacity::Reclaim;
    use std::sync::atomic::{AtomicBool, Ordering};
    #[derive(Debug, Default)]
    struct Cache(AtomicBool);
    impl Reclaim for Cache {
        fn reclaim(&self) {
            self.0.store(true, Ordering::Relaxed);
        }
    }
    let owner = Arc::new(Cache::default());
    let registered: Arc<dyn Reclaim> = owner.clone();
    let cache = Pool::new(16, 8)?;
    let memtable = Pool::new(16, 8)?;
    let pins = Pool::new(16, 8)?;
    let upload = Pool::new(16, 8)?;
    let alice = watch::channel(0).0;
    let bob = watch::channel(0).0;
    let mut alice_watch = alice.subscribe();
    let mut bob_watch = bob.subscribe();
    let resources = Resources {
        query: Query {
            pins: pins.tenant("alice"),
            upload: upload.tenant("alice"),
            cache: cache.tenant("alice"),
            memtable: memtable.tenant("alice"),
        },
        process: Arc::new(Process {
            cache,
            memtable,
            pins,
            upload,
            pressure: [("alice".into(), alice.clone()), ("bob".into(), bob)].into(),
            recovery: Arc::new(Semaphore::new(1)),
        }),
        config: CacheConfig::default(),
        reservation: Arc::new(()),
        encoded: tokio::sync::OnceCell::new(),
        pressure: alice,
    };
    resources.query.cache.register(&registered)?;
    resources.request_checkpoints(true);
    assert!(alice_watch.has_changed()?);
    assert!(!bob_watch.has_changed()?);
    alice_watch.borrow_and_update();
    resources.request_checkpoints(false);
    assert!(alice_watch.has_changed()?);
    assert!(bob_watch.has_changed()?);
    bob_watch.borrow_and_update();
    assert!(!owner.0.load(Ordering::Relaxed));
    Ok(())
}
