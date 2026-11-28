//! Idle feedback requires a decoded WAL record, never a server keepalive.
use super::Stream;
use crate::{
    catalog::{Connection, Lsn, Writer},
    engine::plan::Plan,
};
use anyhow::Result;
use tokio::{
    sync::watch,
    time::{Duration, Instant},
};
use tokio_postgres::error::SqlState;

pub const IDLE_MARKER: &str = "pgderive.idle.v1";
const INTERVAL: Duration = Duration::from_secs(30);
const MIN_BYTES: i64 = 1_048_576;

#[derive(Clone, Copy)]
pub(super) struct Marker {
    pub(super) position: Lsn,
    pub(super) preceding_transaction: Lsn,
}
pub(super) struct Progress {
    latest: watch::Receiver<Option<Marker>>,
    deadline: Instant,
    permitted: bool,
}
impl Progress {
    pub(super) fn new(latest: watch::Receiver<Option<Marker>>) -> Self {
        Self { latest, deadline: Instant::now() + INTERVAL, permitted: true }
    }
}

impl Stream {
    pub(crate) async fn wait_for_idle_marker(&mut self, position: Lsn) -> Result<()> {
        self.idle
            .latest
            .wait_for(|marker| marker.is_some_and(|value| value.position >= position))
            .await?;
        Ok(())
    }

    pub(crate) const fn idle_deadline(&self) -> Instant {
        self.idle.deadline
    }

    pub(crate) async fn advance_idle(
        &mut self,
        sql: &mut Connection,
        writer: &mut Writer,
        plan: &Plan,
    ) -> Result<()> {
        self.idle.deadline = Instant::now() + INTERVAL;
        let durable = writer.confirmed(sql, plan).await?;
        if durable.checkpoint_end != durable.end {
            return Ok(());
        }
        let latest = *self.idle.latest.borrow();
        if let Some(marker) = latest.filter(|marker| {
            marker.position > durable.resume_end()
                && marker.preceding_transaction <= durable.checkpoint_end
        }) {
            writer.advance_idle(sql, marker.position, marker.preceding_transaction).await?;
            self.received = self.received.max(marker.position);
            return self.acknowledge(sql, writer, plan).await;
        }
        if self.idle.permitted {
            self.emit_idle_marker(sql, durable.resume_end()).await?;
        }
        Ok(())
    }

    async fn emit_idle_marker(&mut self, sql: &Connection, position: Lsn) -> Result<()> {
        let result = sql.query_one(
            "SELECT CASE WHEN pg_catalog.pg_wal_lsn_diff(pg_catalog.pg_current_wal_lsn(), $1::text::pg_lsn) >= $2::bigint
             THEN pg_catalog.pg_logical_emit_message(false, $3, ''::text)::text END",
            &[&position.to_string(), &MIN_BYTES, &IDLE_MARKER],
        ).await;
        match result {
            Err(error) if error.code() == Some(&SqlState::INSUFFICIENT_PRIVILEGE) => {
                self.idle.permitted = false;
                Ok(())
            }
            result => result.map(|_| ()).map_err(Into::into),
        }
    }
}
