//! Persist a decoded source boundary without changing publication or DBSP time.
use super::{Connection, Lsn, Writer};
use anyhow::{Result, ensure};

impl Writer {
    pub(crate) async fn advance_idle(
        &mut self,
        sql: &mut Connection,
        position: Lsn,
        preceding_transaction: Lsn,
    ) -> Result<()> {
        let prior = &self.boundary;
        ensure!(!self.uncertain, "uncertain publication cannot advance idle progress");
        ensure!(
            prior.checkpoint_end == prior.end
                && preceding_transaction <= prior.checkpoint_end
                && position > prior.resume_end()
                && position >= preceding_transaction,
            "idle boundary crosses uncheckpointed source transactions"
        );
        let tx = sql.transaction().await?;
        super::storage::shared(&tx, &self.catalog).await?;
        tx.batch_execute("SET LOCAL synchronous_commit=on").await?;
        let changed = tx
            .execute(
                &format!(
                    "UPDATE {}.pgderive_progress SET idle_end=$2::text::pg_lsn
                WHERE query_id=$1 AND fence=$3 AND end_lsn=$4::text::pg_lsn
                AND checkpoint_lsn=end_lsn AND idle_end IS NOT DISTINCT FROM $5::text::pg_lsn",
                    self.catalog.schema
                ),
                &[
                    &self.catalog.query,
                    &position.to_string(),
                    &prior.fence,
                    &prior.end.to_string(),
                    &prior.idle_end.map(|value| value.to_string()),
                ],
            )
            .await?;
        ensure!(changed == 1, "idle progress fenced or durable boundary changed");
        self.commit(tx, "idle source progress").await?;
        self.boundary.idle_end = Some(position);
        Ok(())
    }
}
