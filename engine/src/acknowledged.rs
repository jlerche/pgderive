//! Registered source stream whose feedback follows verified durable publication.
mod idle;
mod reader;
use crate::replication::Client as ReplicationClient;
use crate::{
    Config,
    catalog::{Durable, Lsn, Writer},
    engine::plan::Plan,
    transaction::Transaction,
};
use anyhow::{Context, Result, ensure};
pub use idle::IDLE_MARKER;

pub struct Stream {
    queue: tokio::sync::mpsc::Receiver<reader::Decoded>,
    task: Option<tokio::task::JoinHandle<Result<()>>>,
    stop: tokio::sync::watch::Sender<bool>,
    feedback: Box<dyn Fn(pgwire_replication::Lsn) + Send + Sync>,
    source: crate::source::Contract,
    acknowledged: Lsn,
    received: Lsn,
    decode_us: u128,
    idle: idle::Progress,
}
impl Stream {
    pub(crate) async fn connect(config: &Config, durable: &Durable) -> Result<Self> {
        config.validate()?;
        let source = durable.binding.source.clone();
        source.validate()?;
        ensure!(
            source.publication == config.replication.publication
                && source.slot == config.replication.slot
                && source.identity.database == config.postgres.database,
            "registered source identity changed"
        );
        source.identity.validate_resume(config, durable.resume_end()).await?;
        let replication = config
            .replication_config()
            .with_start_lsn(durable.resume_end().to_string().parse()?)
            // Wire-frame allocation remains bounded independently of the decoded
            // transaction queue. Neither queue authorizes replication feedback.
            .with_buffer_size(1)
            .with_status_interval(std::time::Duration::from_millis(100))
            .with_wakeup_interval(std::time::Duration::from_millis(100));
        let client = ReplicationClient::connect(replication);
        let feedback = Box::new(client.durable_feedback());
        let bytes = config
            .worker
            .as_ref()
            .map_or(8 * 1024 * 1024, |w| w.epoch.max_bytes)
            .min(config.execution.output_bytes);
        let bytes = u32::try_from(bytes.max(1))?;
        let (send, received) = tokio::sync::mpsc::channel(64);
        let (stop, signal) = tokio::sync::watch::channel(false);
        let (markers, latest) = tokio::sync::watch::channel(None);
        let reader = reader::Reader::new(client, config, durable, markers);
        let task = tokio::spawn(reader.run(send, signal, bytes));
        Ok(Self {
            feedback,
            queue: received,
            stop,
            task: Some(task),
            source,
            acknowledged: durable.resume_end(),
            received: durable.resume_end(),
            decode_us: 0,
            idle: idle::Progress::new(latest),
        })
    }
    pub(crate) async fn recv(&mut self) -> Result<Transaction> {
        if let Some(decoded) = self.queue.recv().await {
            self.decode_us = decoded.decode_us;
            self.received = self.received.max(decoded.transaction.end_lsn.parse()?);
            return Ok(decoded.transaction);
        }
        self.finish().await?;
        anyhow::bail!("durable source reader ended")
    }
    pub(crate) const fn decode_us(&self) -> u128 {
        self.decode_us
    }
    pub(crate) async fn acknowledge(
        &mut self,
        sql: &mut crate::catalog::Connection,
        writer: &Writer,
        plan: &Plan,
    ) -> Result<()> {
        let durable = writer.confirmed(sql, plan).await?;
        ensure!(durable.binding.source == self.source, "acknowledgement source mismatch");
        let position = durable.resume_end();
        ensure!(
            position >= self.acknowledged && position <= self.received,
            "acknowledgement outside received durable boundary"
        );
        (self.feedback)(position.to_string().parse()?);
        self.acknowledged = position;
        Ok(())
    }
    pub(crate) async fn shutdown(&mut self) -> Result<()> {
        let _closed = self.stop.send(true);
        // The stop watch cancels blocked delivery. Keep its receiver alive until
        // the reader joins, so normal shutdown cannot become a send failure.
        self.finish().await
    }
    async fn finish(&mut self) -> Result<()> {
        if let Some(task) = self.task.take() {
            task.await.context("source reader task failed")??;
        }
        Ok(())
    }
}
