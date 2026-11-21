use super::*;
use crate::worker::epoch::tests::{input_work, insert, key_plan, observation, transaction};
use anyhow::Context;
use tokio::sync::mpsc;

struct LogicalClock {
    origin: Instant,
}
impl Clock for LogicalClock {
    fn wall(&self) -> SystemTime {
        SystemTime::UNIX_EPOCH + Duration::from_hours(262_968) + self.origin.elapsed()
    }
}
struct Inputs(mpsc::Receiver<Input>);
impl InputStream for Inputs {
    async fn input(&mut self) -> Result<Input> {
        self.0.recv().await.context("complete source ended")
    }
}
fn input(xid: u32, micros: i64) -> Result<Input> {
    let id = xid.to_string();
    let change = insert("bid", &[("id", Some(&id)), ("auction", Some("1")), ("price", Some("7"))]);
    let mut transaction = transaction(xid, vec![change])?;
    transaction.commit_time_micros = Some(micros);
    transaction.received_at = Some(Instant::now());
    Ok(Input { transaction, decode_us: 1 })
}
fn controller(policy: &Policy) -> Controller {
    let mut controller = Controller::new(policy.clone());
    controller.record(input_work(1), observation(10, 2000));
    controller.record(input_work(32), observation(320, 2000));
    controller.observe(Some(0));
    controller.observe(Some(1000));
    controller
}
#[tokio::test(start_paused = true)]
async fn virtual_time_coalesces_paced_commits_and_preserves_order() -> Result<()> {
    let origin = Instant::now();
    let (send, received) = mpsc::channel(64);
    let producer = tokio::spawn(async move {
        for xid in 1..=2000 {
            tokio::time::sleep_until(origin + Duration::from_millis(u64::from(xid))).await;
            send.send(input(xid, i64::from(xid) * 1000)?).await?;
        }
        // Keep the source connected while the last epoch's deadline expires.
        std::future::pending::<Result<()>>().await
    });
    let mut stream = Inputs(received);
    let mut collector = Collector {
        held: None,
        blocked: None,
        retry: Retry::default(),
        clock: LogicalClock { origin },
        plan: key_plan()?,
    };
    let policy = Policy::default();
    let mut scheduler = controller(&policy);
    let (_stop, mut stop) = watch::channel(false);
    let mut transactions = 0;
    let mut epochs = 0;
    while transactions < 2000 {
        let first = collector.recv(&mut stream).await?;
        let collected = collector
            .gather(
                Some(first),
                &mut stream,
                &mut scheduler,
                Bounds {
                    limits: Limits::default(),
                    policy: &policy,
                    remaining: 2000 - transactions,
                    source_changes: 100_000,
                    single: false,
                    stop: &mut stop,
                },
            )
            .await?;
        assert_eq!(
            u64::try_from(collected.epoch.transaction().changes.len())?,
            collected.epoch.transactions()
        );
        transactions += collected.epoch.transactions();
        epochs += 1;
        assert_eq!(u64::from(collected.epoch.progress()?.xid), transactions);
        assert_eq!(collected.epoch.decode_us(), u128::from(collected.epoch.transactions()));
        assert!(collected.epoch.age() <= Duration::from_millis(50));
        assert_eq!(collected.epoch.received_age(), collected.epoch.age());
        let service = Duration::from_micros(2000 + collected.epoch.transactions() * 10);
        scheduler
            .record(collected.epoch.work(), observation(collected.epoch.transactions() * 10, 2000));
        tokio::time::sleep(service).await;
    }
    producer.abort();
    assert_eq!(transactions, 2000);
    assert!(epochs < transactions / 2, "production collector should coalesce dense input");
    assert!(origin.elapsed() >= Duration::from_secs(2));
    assert!(origin.elapsed() < Duration::from_secs(3));
    Ok(())
}
#[tokio::test(start_paused = true)]
async fn evaluation_errors_are_observable_only_at_evaluated_epoch_boundaries() -> Result<()> {
    for enabled in [false, true] {
        let epoch = transient_division_error(enabled).await?;
        let contract = crate::worker::tests::contract();
        let compiled =
            crate::compiler::compile("SELECT 60 / price AS value FROM source.bid", &contract)?;
        let mut query = crate::worker::program::relational::build(
            &contract,
            &compiled,
            &crate::worker::tests::settings(),
        )?;
        let input = crate::worker::program::relational::inputs(
            &epoch.transaction().batch,
            compiled.relational(),
            1,
        )?;
        let work = query.prepare_memtable(input, 64 * 1024 * 1024).await;
        if enabled {
            assert_eq!(epoch.transactions(), 2);
            assert_eq!(epoch.progress()?.xid, 2);
            let work = work?;
            let rows = work.output().batch.iter().collect::<Vec<_>>();
            assert_eq!(rows.len(), 1);
            assert_eq!(*rows[0].1, 1);
            assert_eq!(
                compiled.output().row(&rows[0].0.1)?,
                vec![Some(crate::compiler::Cell::Integer(10))]
            );
            query.commit(work)?;
            assert_eq!(query.time(), 1);
        } else {
            assert_eq!(epoch.transactions(), 1);
            assert_eq!(epoch.progress()?.xid, 1);
            let Err(error) = work else { anyhow::bail!("zero divisor published") };
            assert!(error.is::<crate::engine::execution::EvaluationFailed>(), "{error:#}");
            assert!(format!("{error:#}").contains("division by zero"));
            assert_eq!(query.time(), 0);
        }
    }
    Ok(())
}

async fn transient_division_error(enabled: bool) -> Result<Epoch> {
    let values = [("id", Some("1")), ("auction", Some("1")), ("price", Some("0"))];
    let bad = insert("bid", &values);
    let repair = crate::transaction::Change {
        operation: crate::transaction::Operation::Update,
        old: bad.new.clone(),
        new: Some(crate::worker::tests::row(&[
            ("id", Some("1")),
            ("auction", Some("1")),
            ("price", Some("6")),
        ])),
        ..bad.clone()
    };
    let mut collector = Collector {
        held: None,
        blocked: None,
        retry: Retry::default(),
        clock: LogicalClock { origin: Instant::now() },
        plan: key_plan()?,
    };
    let policy = Policy { enabled, max_transactions: 2, ..Policy::default() };
    let mut scheduler = controller(&policy);
    let (send, received) = mpsc::channel(2);
    let mut stream = Inputs(received);
    let (_send_stop, mut stop) = watch::channel(false);
    send.send(Input { transaction: transaction(2, vec![repair])?, decode_us: 1 }).await?;
    let first = Input { transaction: transaction(1, vec![bad])?, decode_us: 1 };
    Ok(collector
        .gather(
            Some(first),
            &mut stream,
            &mut scheduler,
            Bounds {
                limits: Limits::default(),
                policy: &policy,
                remaining: 2,
                source_changes: 100_000,
                single: false,
                stop: &mut stop,
            },
        )
        .await?
        .epoch)
}

#[tokio::test(start_paused = true)]
async fn virtual_time_idle_deadline_shutdown_and_held_input() -> Result<()> {
    let origin = Instant::now();
    let mut collector = Collector {
        held: None,
        blocked: None,
        retry: Retry::default(),
        clock: LogicalClock { origin },
        plan: key_plan()?,
    };
    let policy = Policy { max_transactions: 2, ..Policy::default() };
    let mut scheduler = controller(&policy);
    let (send, received) = mpsc::channel(8);
    let mut stream = Inputs(received);
    let (stop_send, mut stop) = watch::channel(false);
    let first = input(1, 0)?;
    send.send(input(2, 0)?).await?;
    let collected = collector
        .gather(
            Some(first),
            &mut stream,
            &mut scheduler,
            Bounds {
                limits: Limits { output_bytes: 24, ..Limits::default() },
                policy: &policy,
                remaining: 2,
                source_changes: 100,
                single: false,
                stop: &mut stop,
            },
        )
        .await?;
    assert_eq!(collected.reason, "resource_ceiling");
    assert_eq!(collected.epoch.transactions(), 1);
    let held = collector.recv(&mut stream).await?;
    assert_eq!(held.transaction.xid, 2);
    tokio::time::advance(Duration::from_hours(12)).await;
    stop_send.send(true)?;
    let collected = collector
        .gather(
            Some(held),
            &mut stream,
            &mut scheduler,
            Bounds {
                limits: Limits::default(),
                policy: &policy,
                remaining: 2,
                source_changes: 100,
                single: false,
                stop: &mut stop,
            },
        )
        .await?;
    assert_eq!(collected.reason, "shutdown");
    assert!(collected.epoch.received_age() >= Duration::from_hours(12));
    assert!(collected.epoch.age() >= Duration::from_hours(12));
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn virtual_idle_uses_production_predicted_arrival_deadline() -> Result<()> {
    let origin = Instant::now();
    let mut collector = Collector {
        held: None,
        blocked: None,
        retry: Retry::default(),
        clock: LogicalClock { origin },
        plan: key_plan()?,
    };
    let policy = Policy::default();
    let mut scheduler = controller(&policy);
    let (_send, received) = mpsc::channel(8);
    let mut stream = Inputs(received);
    let (_stop_send, mut stop) = watch::channel(false);
    let collected = collector
        .gather(
            Some(input(1, 0)?),
            &mut stream,
            &mut scheduler,
            Bounds {
                limits: Limits::default(),
                policy: &policy,
                remaining: 100,
                source_changes: 100,
                single: false,
                stop: &mut stop,
            },
        )
        .await?;
    assert_eq!(collected.reason, "predicted_arrival");
    assert_eq!(collected.epoch.transactions(), 1);
    // Tokio timers have millisecond granularity, even when time is paused.
    assert!(origin.elapsed() >= Duration::from_micros(1250));
    assert!(origin.elapsed() <= Duration::from_micros(2250));
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn blocked_epoch_extends_with_later_input_until_its_ceiling() -> Result<()> {
    let origin = Instant::now();
    let mut collector = Collector {
        held: None,
        blocked: None,
        retry: Retry::default(),
        clock: LogicalClock { origin },
        plan: key_plan()?,
    };
    let policy = Policy { max_transactions: 1, ..Policy::default() };
    let mut scheduler = controller(&policy);
    let (_send, received) = mpsc::channel(8);
    let mut stream = Inputs(received);
    let (_stop_send, mut stop) = watch::channel(false);
    let first = collector
        .gather(
            Some(input(1, 0)?),
            &mut stream,
            &mut scheduler,
            Bounds {
                limits: Limits::default(),
                policy: &policy,
                remaining: 8,
                source_changes: 100,
                single: false,
                stop: &mut stop,
            },
        )
        .await?;
    collector.block(first.epoch, anyhow::anyhow!("blocked by a row"));
    assert!(collector.blocked());
    let extended = collector
        .gather(
            Some(input(2, 0)?),
            &mut stream,
            &mut scheduler,
            Bounds {
                limits: Limits::default(),
                policy: &policy,
                remaining: 8,
                source_changes: 100,
                single: false,
                stop: &mut stop,
            },
        )
        .await?;
    assert!(!collector.blocked());
    assert_eq!(extended.epoch.transactions(), 2);
    assert_eq!(extended.epoch.progress()?.xid, 2);
    collector.block(extended.epoch, anyhow::anyhow!("blocked by a row"));
    let refused = collector
        .gather(
            Some(input(3, 0)?),
            &mut stream,
            &mut scheduler,
            Bounds {
                limits: Limits { output_bytes: 32, ..Limits::default() },
                policy: &policy,
                remaining: 8,
                source_changes: 100,
                single: false,
                stop: &mut stop,
            },
        )
        .await;
    let refused = refused.err().context("ceiling accepted")?;
    let refused_permanently = refused.is::<crate::engine::execution::CapacityExceeded>();
    let error = format!("{refused:#}");
    assert!(error.contains("resource ceiling") && error.contains("blocked by a row"), "{error}");
    assert!(refused_permanently, "ceiling must be permanent");
    Ok(())
}

fn bounds<'a>(policy: &'a Policy, stop: &'a mut watch::Receiver<bool>) -> Bounds<'a> {
    Bounds {
        limits: Limits::default(),
        policy,
        remaining: 8,
        source_changes: 100,
        single: false,
        stop,
    }
}

#[tokio::test(start_paused = true)]
async fn blocked_input_merges_during_backoff_and_retries_once_when_it_passes() -> Result<()> {
    let origin = Instant::now();
    let mut collector = Collector {
        held: None,
        blocked: None,
        retry: Retry::default(),
        clock: LogicalClock { origin },
        plan: key_plan()?,
    };
    let policy = Policy { max_transactions: 1, ..Policy::default() };
    let mut scheduler = controller(&policy);
    let (_send, received) = mpsc::channel(8);
    let mut stream = Inputs(received);
    let (_stop_send, mut stop) = watch::channel(false);
    let first = collector
        .gather(Some(input(1, 0)?), &mut stream, &mut scheduler, bounds(&policy, &mut stop))
        .await?;
    collector.block(first.epoch, anyhow::anyhow!("blocked by a row"));
    assert!(collector.retry_at().is_none(), "unchanged input retried");
    assert!(collector.absorb(input(2, 0)?, &mut scheduler, &bounds(&policy, &mut stop))?.is_none());
    let retry_at = collector.retry_at().context("merged input has no retry")?;
    assert_eq!(retry_at - Instant::now(), Duration::from_millis(100));
    tokio::time::advance(Duration::from_millis(100)).await;
    assert!(collector.absorb(input(3, 0)?, &mut scheduler, &bounds(&policy, &mut stop))?.is_some());
    let retried =
        collector.gather(None, &mut stream, &mut scheduler, bounds(&policy, &mut stop)).await?;
    assert_eq!(retried.epoch.transactions(), 2);
    collector.block(retried.epoch, anyhow::anyhow!("blocked by a row"));
    assert!(collector.absorb(input(4, 0)?, &mut scheduler, &bounds(&policy, &mut stop))?.is_none());
    let backoff = collector.retry_at().context("merged input has no retry")? - Instant::now();
    assert_eq!(backoff, Duration::from_millis(200));
    collector.published();
    assert_eq!(collector.retry.failures, 0);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn narrowed_epochs_hold_one_transaction_despite_queued_input() -> Result<()> {
    let origin = Instant::now();
    let mut collector = Collector {
        held: None,
        blocked: None,
        retry: Retry::default(),
        clock: LogicalClock { origin },
        plan: key_plan()?,
    };
    let policy = Policy::default();
    let mut scheduler = controller(&policy);
    let (send, received) = mpsc::channel(8);
    let mut stream = Inputs(received);
    send.send(input(2, 0)?).await?;
    let (_stop_send, mut stop) = watch::channel(false);
    let narrowed = Bounds { single: true, ..bounds(&policy, &mut stop) };
    let collected =
        collector.gather(Some(input(1, 0)?), &mut stream, &mut scheduler, narrowed).await?;
    assert_eq!(collected.epoch.transactions(), 1);
    assert_eq!(collected.reason, "single_transaction");
    Ok(())
}
