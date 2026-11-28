use super::{Binding, Catalog, Lsn, Progress, Publication, Stored, read};
use crate::engine::plan::{Checkpoint, Plan};
use anyhow::{Context, Result, ensure};
use tokio_postgres::IsolationLevel;
#[cfg(test)]
pub(super) mod tests;

/// One consistent durable publication boundary, including its source contract.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Durable {
    /// Coarse arrangement membership and publication epoch.
    pub stored: Stored,
    /// Immutable source and destination registration.
    pub binding: Binding,
    /// Worker ownership counter observed in the same snapshot.
    pub fence: i64,
    /// Last source commit address; equal to end at an empty bootstrap boundary.
    pub commit: Lsn,
    /// Last durably published source end address.
    pub end: Lsn,
    /// Source end covered by immutable object membership; bounds replication feedback.
    pub checkpoint_end: Lsn,
    /// Durable decoded idle position, independent of publication and logical time.
    pub idle_end: Option<Lsn>,
    /// Logical time of the published sink, possibly ahead of object membership.
    pub published_time: u64,
    /// Last committed transaction identity; absent only at bootstrap.
    pub xid: Option<u32>,
}
/// Authoritative resolution of one uncertain publication attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Resolution {
    /// Exact candidate, transaction identity and source position are durable.
    Committed,
    /// Exact prior boundary remains durable; the attempt did not commit.
    NotCommitted,
}
impl Durable {
    /// The highest source position safe to use for slot feedback and recovery.
    #[must_use]
    pub fn resume_end(&self) -> Lsn {
        self.checkpoint_end.max(self.idle_end.unwrap_or(self.checkpoint_end))
    }

    /// Decide whether a replayed committed transaction is already durably covered.
    /// The replication source must match this boundary's verified source registration.
    ///
    /// # Errors
    /// Rejects overlapping positions or a conflicting identity at the exact durable end.
    pub fn covers(&self, progress: &Progress) -> Result<bool> {
        ensure!(progress.end >= progress.commit, "invalid replay transaction positions");
        if progress.end < self.end {
            return Ok(true);
        }
        if progress.end == self.end {
            if self.xid.is_none() && self.published_time == 1 {
                return Ok(true);
            }
            ensure!(
                self.commit == progress.commit && self.xid == Some(progress.xid),
                "conflicting transaction at durable source end"
            );
            return Ok(true);
        }
        ensure!(
            progress.commit >= self.end.max(self.resume_end()),
            "source transaction overlaps durable boundary"
        );
        Ok(false)
    }
}
impl Catalog {
    /// Read arrangements and source progress from one repeatable-read snapshot.
    /// No object bytes are opened here; cold reopen remains mandatory before execution.
    ///
    /// # Errors
    /// Rejects missing/incompatible progress, invalid positions or corrupt membership.
    pub async fn load_durable(
        &self,
        sql: &mut crate::catalog::Connection,
        plan: &Plan,
    ) -> Result<Option<Durable>> {
        load(self, sql, plan, false).await
    }
}
async fn load(
    catalog: &Catalog,
    sql: &mut crate::catalog::Connection,
    plan: &Plan,
    lock: bool,
) -> Result<Option<Durable>> {
    let tx = sql
        .build_transaction()
        .isolation_level(if lock {
            IsolationLevel::ReadCommitted
        } else {
            IsolationLevel::RepeatableRead
        })
        .read_only(!lock)
        .start()
        .await?;
    if lock {
        super::storage::shared(&tx, catalog).await?;
        tx.query_opt(
            &format!(
                "SELECT query_id FROM {}.pgderive_queries WHERE query_id=$1 FOR UPDATE",
                catalog.schema
            ),
            &[&catalog.query],
        )
        .await?;
    }
    let durable = read::durable(&tx, catalog, plan, false).await?;
    tx.commit().await?;
    Ok(durable)
}

impl super::Writer {
    /// Recheck this capability against the authoritative boundary before feedback.
    ///
    /// # Errors
    /// Rejects uncertain publication, replaced writers or changed membership/progress.
    pub async fn confirmed(
        &self,
        sql: &mut crate::catalog::Connection,
        plan: &Plan,
    ) -> Result<Durable> {
        ensure!(!self.uncertain, "uncertain publication cannot authorize acknowledgement");
        let durable = self
            .catalog
            .load_durable(sql, plan)
            .await?
            .context("missing acknowledgement boundary")?;
        ensure!(durable == self.boundary, "acknowledgement capability is stale or incompatible");
        Ok(durable)
    }
    /// Resolve physical maintenance without advancing logical/source progress.
    ///
    /// # Errors
    /// Rejects replaced writers or any boundary other than the exact prior/candidate.
    pub async fn reconcile_maintenance(
        &mut self,
        sql: &mut crate::catalog::Connection,
        plan: &Plan,
        candidate: &Checkpoint,
    ) -> Result<Resolution> {
        super::maintenance::validate(&self.boundary.stored.checkpoint, candidate, plan)?;
        let durable = load(&self.catalog, sql, plan, true)
            .await?
            .context("missing maintenance resolution boundary")?;
        ensure!(
            durable.binding == self.boundary.binding
                && durable.fence == self.boundary.fence
                && durable.end == self.boundary.end
                && durable.commit == self.boundary.commit
                && durable.xid == self.boundary.xid
                && durable.checkpoint_end == self.boundary.checkpoint_end
                && durable.idle_end == self.boundary.idle_end
                && durable.published_time == self.boundary.published_time,
            "maintenance ownership/source progress changed"
        );
        let resolution = if durable.stored.epoch == self.boundary.stored.epoch
            && durable.stored.checkpoint == self.boundary.stored.checkpoint
        {
            Resolution::NotCommitted
        } else {
            ensure!(
                self.boundary.stored.epoch.checked_add(1) == Some(durable.stored.epoch)
                    && durable.stored.checkpoint == *candidate,
                "maintenance has nonmatching authoritative outcome"
            );
            Resolution::Committed
        };
        if resolution == Resolution::Committed {
            self.boundary.stored.epoch = durable.stored.epoch;
            self.boundary.stored.checkpoint = durable.stored.checkpoint;
        }
        self.uncertain = false;
        Ok(resolution)
    }
    /// Resolve an uncertain COMMIT using the authoritative publication boundary.
    ///
    /// Exact committed candidates update this capability's durable position. An exact
    /// unchanged prior boundary permits retry; replaced workers or other outcomes fail.
    /// No destination DML or replication acknowledgement occurs during resolution.
    ///
    /// # Errors
    /// Rejects incompatible, superseded, or nonmatching outcomes and database failures.
    pub async fn reconcile(
        &mut self,
        sql: &mut crate::catalog::Connection,
        plan: &Plan,
        attempt: Publication<'_>,
    ) -> Result<Resolution> {
        attempt.checkpoint.validate(plan)?;
        let durable = load(&self.catalog, sql, plan, true)
            .await?
            .context("missing durable query during resolution")?;
        ensure!(
            durable.binding == self.boundary.binding && durable.fence == self.boundary.fence,
            "publication worker replaced during resolution"
        );
        let resolution = resolve(self, &durable, attempt.checkpoint, attempt.progress)?;
        if resolution == Resolution::Committed {
            self.boundary = durable;
        }
        self.uncertain = false;
        Ok(resolution)
    }
}
fn resolve(
    writer: &super::Writer,
    durable: &Durable,
    checkpoint: &Checkpoint,
    progress: &Progress,
) -> Result<Resolution> {
    ensure!(
        writer.boundary.stored.checkpoint.time.checked_add(1) == Some(checkpoint.time),
        "resolution attempt clock mismatch"
    );
    ensure!(
        progress.end > writer.boundary.end && progress.end >= progress.commit,
        "resolution attempt source position mismatch"
    );
    ensure!(
        progress.commit >= writer.boundary.end.max(writer.boundary.resume_end()),
        "resolution commit precedes prior end"
    );
    if durable == &writer.boundary {
        return Ok(Resolution::NotCommitted);
    }
    ensure!(
        writer.boundary.stored.epoch.checked_add(1) == Some(durable.stored.epoch)
            && durable.stored.checkpoint == *checkpoint
            && durable.commit == progress.commit
            && durable.end == progress.end
            && durable.xid == Some(progress.xid)
            && durable.idle_end == writer.boundary.idle_end
            && durable.checkpoint_end == progress.end
            && durable.published_time == checkpoint.time,
        "uncertain publication has a nonmatching authoritative outcome"
    );
    Ok(Resolution::Committed)
}
