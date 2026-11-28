use super::{Fixture, mvp};
use crate::{
    Config,
    acknowledged::Stream,
    catalog::{Catalog, Progress},
    engine::{dataflow::TimedBatch as Tick, plan::Settings},
};
use anyhow::{Context, Result, ensure};
use object_store::ObjectStore;
use std::{sync::Arc, time::Duration};
use tokio_postgres::Client;

pub(super) async fn check(
    sql: &mut crate::catalog::Connection,
    fixture: &Fixture,
    config: &Config,
    store: Arc<dyn ObjectStore>,
) -> Result<crate::catalog::Lsn> {
    let plan = mvp::registered_plan()?;
    let catalog = Catalog::new(&fixture.schema, "atomic_grouped")?;
    let durable =
        catalog.load_durable(sql, &plan).await?.context("missing durable resume boundary")?;
    let mut graph = mvp::Query::reopen(
        plan,
        mvp::operators(),
        Settings {
            store,
            block_rows: 3,
            limits: config.execution,
            capacity: None,
            encoded_cache: None,
        },
        durable.stored.checkpoint.clone(),
    )
    .await?;
    let stale = catalog.claim(sql, graph.plan(), durable.binding.clone()).await?;
    let mut writer = catalog.claim(sql, graph.plan(), durable.binding).await?;
    let verified = writer.confirmed(sql, graph.plan()).await?;
    let mut wrong = verified.clone();
    wrong.binding.source.slot.push_str("_different");
    ensure!(
        Stream::connect(config, &wrong).await.is_err(),
        "resume accepted a different source registration"
    );
    let mut stream = Stream::connect(config, &verified).await?;
    ensure!(
        stream.acknowledge(sql, &stale, graph.plan()).await.is_err(),
        "replaced writer authorized acknowledgement"
    );

    idle_resume(sql, (config, fixture), &mut graph, &mut writer, stream).await
}

async fn idle_resume(
    sql: &mut crate::catalog::Connection,
    source: (&Config, &Fixture),
    graph: &mut mvp::Query,
    writer: &mut crate::catalog::Writer,
    mut stream: Stream,
) -> Result<crate::catalog::Lsn> {
    let (config, fixture) = source;
    let (mut concurrent, task) = super::connect(config).await?;
    let tx = concurrent.transaction().await?;
    tx.batch_execute(&format!(
        "INSERT INTO {}.person VALUES(1000,'spans idle marker')",
        fixture.schema
    ))
    .await?;
    let xid = tx
        .query_one("SELECT pg_current_xact_id()::xid::text", &[])
        .await?
        .try_get::<_, String>(0)?
        .parse()?;
    let result = exercise(sql, fixture, graph, writer, &mut stream).await;
    let shutdown = stream.shutdown().await;
    drop(stream);
    let end = crate::outcome::combine(result, shutdown, "acknowledged source shutdown")?;
    let resumed = writer.confirmed(sql, graph.plan()).await?;
    let result = verify_resumed(config, &resumed, tx, xid).await;
    drop(concurrent);
    let disconnected =
        task.await.context("concurrent SQL fixture driver failed")?.map_err(Into::into);
    crate::outcome::combine(result, disconnected, "concurrent SQL fixture disconnect")?;
    Ok(end)
}

async fn exercise(
    sql: &mut crate::catalog::Connection,
    fixture: &Fixture,
    graph: &mut mvp::Query,
    writer: &mut crate::catalog::Writer,
    stream: &mut Stream,
) -> Result<crate::catalog::Lsn> {
    super::cases::insert_acknowledged_person(sql, fixture).await?;
    let transaction = tokio::time::timeout(Duration::from_secs(20), stream.recv())
        .await
        .context("waiting for acknowledged source transaction")??;
    let progress = Progress::new(transaction.xid, &transaction.commit_lsn, &transaction.end_lsn)?;
    ensure!(
        transaction.changes.len() == 1 && transaction.changes[0].table == "person",
        "resume replayed previously published source changes"
    );
    let marker =
        verify_unpublished(sql, graph.plan(), writer, stream, (&fixture.slot, progress.end))
            .await?;
    let upload = writer.protect_upload(sql, "acknowledged-resume").await?;
    let prepared = graph
        .prepare_protected(
            Tick {
                time: graph.time() + 1,
                batch: vec![
                    mvp::input(&transaction.batch, "auction", "id")?,
                    mvp::input(&transaction.batch, "bid", "auction")?,
                ],
            },
            &upload,
        )
        .await?;
    graph.publish_prepared(sql, writer, prepared, &progress).await?;
    upload.published(sql, writer, graph.plan(), &graph.checkpoint()?).await?;
    stream.acknowledge(sql, writer, graph.plan()).await?;
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if flush(sql, &fixture.slot).await? >= progress.end {
                return Ok::<_, anyhow::Error>(());
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .context("waiting for durable replication acknowledgement")??;
    verify_idle(sql, graph, writer, stream, (&fixture.slot, marker)).await?;
    ensure!(graph.time() == 17, "resume advanced wrong logical clock");
    eprintln!(
        "MVP resumed from durable tick 16; received rows remained unacknowledged until atomic tick 17 publication"
    );
    Ok(progress.end)
}
async fn verify_unpublished(
    sql: &mut crate::catalog::Connection,
    plan: &crate::engine::plan::Plan,
    writer: &mut crate::catalog::Writer,
    stream: &mut Stream,
    boundary: (&str, crate::catalog::Lsn),
) -> Result<crate::catalog::Lsn> {
    let (slot, end) = boundary;
    // Let pgwire send periodic feedback while this transaction is merely received.
    tokio::time::sleep(Duration::from_millis(350)).await;
    let received = flush(sql, slot).await?;
    ensure!(received < end, "receiving an unprocessed transaction acknowledged it");
    stream.acknowledge(sql, writer, plan).await?;
    tokio::time::sleep(Duration::from_millis(250)).await;
    ensure!(
        flush(sql, slot).await? < end,
        "old durable capability acknowledged newer received transaction"
    );
    let marker = marker(sql).await?;
    tokio::time::timeout(Duration::from_secs(10), stream.wait_for_idle_marker(marker))
        .await
        .context("waiting for decoded idle marker")??;
    stream.advance_idle(sql, writer, plan).await?;
    ensure!(flush(sql, slot).await? < end, "idle marker crossed unpublished input");
    Ok(marker)
}

async fn marker(sql: &Client) -> Result<crate::catalog::Lsn> {
    sql.query_one(
        "SELECT pg_catalog.pg_logical_emit_message(false, $1, ''::text, true)::text",
        &[&crate::acknowledged::IDLE_MARKER],
    )
    .await?
    .try_get::<_, String>(0)?
    .parse()
}

async fn verify_idle(
    sql: &mut crate::catalog::Connection,
    graph: &mvp::Query,
    writer: &mut crate::catalog::Writer,
    stream: &mut Stream,
    boundary: (&str, crate::catalog::Lsn),
) -> Result<()> {
    let (slot, marker) = boundary;
    let prior = writer.confirmed(sql, graph.plan()).await?;
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            stream.advance_idle(sql, writer, graph.plan()).await?;
            let observed = flush(sql, slot).await?;
            let mut durable = writer.confirmed(sql, graph.plan()).await?;
            ensure!(observed <= durable.resume_end(), "slot crossed durable idle position");
            if observed >= marker {
                ensure!(durable.idle_end.is_some_and(|end| end >= marker), "idle progress missing");
                durable.idle_end = prior.idle_end;
                ensure!(durable == prior, "idle feedback changed published progress");
                return Ok::<_, anyhow::Error>(());
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .context("waiting for durable idle acknowledgement")?
}

async fn verify_resumed(
    config: &Config,
    durable: &crate::catalog::Durable,
    tx: tokio_postgres::Transaction<'_>,
    xid: u32,
) -> Result<()> {
    ensure!(durable.resume_end() > durable.end, "idle cursor did not advance beyond publication");
    let mut stream = Stream::connect(config, durable).await?;
    let result = async {
        tx.commit().await?;
        let transaction = tokio::time::timeout(Duration::from_secs(10), stream.recv())
            .await
            .context("waiting for transaction spanning idle resume")??;
        ensure!(
            transaction.xid == xid
                && transaction.changes.len() == 1
                && transaction.changes[0].table == "person",
            "idle resume skipped or replayed a source transaction"
        );
        ensure!(
            transaction.commit_lsn.parse::<crate::catalog::Lsn>()? >= durable.resume_end(),
            "idle resume delivered a transaction before its boundary"
        );
        Ok(())
    }
    .await;
    let shutdown = stream.shutdown().await;
    drop(stream);
    crate::outcome::combine(result, shutdown, "idle resume stream shutdown")
}

async fn flush(sql: &Client, slot: &str) -> Result<crate::catalog::Lsn> {
    sql.query_one(
        "SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name=$1",
        &[&slot],
    )
    .await?
    .try_get::<_, String>(0)?
    .parse()
}
