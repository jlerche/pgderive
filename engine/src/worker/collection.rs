//! One bounded physical collector, independent of transaction publication.
use super::sql::Session;
use crate::{
    Config,
    catalog::{Catalog, Collection, GcCache, GcLimits},
};
use anyhow::{Context, Result};

use std::sync::Arc;
use tokio::{
    sync::Mutex,
    task::JoinHandle,
    time::{Duration, timeout},
};

type CollectionTask =
    JoinHandle<Result<(Collection, usize, crate::engine::execution::service::Report)>>;

#[derive(Default)]
pub(super) struct Collector {
    session: Option<Arc<Mutex<CollectionSession>>>,
    task: Option<CollectionTask>,
    next: Option<tokio::time::Instant>,
}
struct CollectionSession {
    sql: Session,
    roots: GcCache,
}
impl Collector {
    pub(super) async fn connect(config: &Config) -> Result<Self> {
        Ok(Self {
            session: Some(Arc::new(Mutex::new(CollectionSession {
                sql: Session::connect(config).await?,
                roots: GcCache::default(),
            }))),
            task: None,
            next: Some(tokio::time::Instant::now()),
        })
    }

    pub(super) fn deadline(&self) -> tokio::time::Instant {
        self.next.unwrap_or_else(tokio::time::Instant::now)
    }
    pub(super) const fn waiting(&self) -> bool {
        self.task.is_none()
    }
    pub(super) fn start(
        &mut self,
        catalog: Catalog,
        store: Arc<dyn crate::storage::PageStore>,
        timing: (u64, u64),
        query: &super::program::relational::Query,
    ) -> Result<()> {
        if self.task.is_some() || tokio::time::Instant::now() < self.deadline() {
            return Ok(());
        }
        let (seconds, interval_ms) = timing;
        let session = self.session.as_ref().context("collector has no SQL session")?.clone();
        self.next = Some(tokio::time::Instant::now() + Duration::from_millis(interval_ms));
        let workspaces = query.workspaces();
        // Waiting for a workspace must not pin an old generation of memtables.
        let snapshot = Arc::downgrade(&query.snapshot());
        let collect = async move {
            let _workspace = workspaces.background().await?;
            let mut session = session.lock().await;
            let CollectionSession { sql, roots } = &mut *session;
            let limits = GcLimits::default();
            let (result, service) =
                crate::engine::execution::service::scope(workspaces.clone(), async {
                    if let Some(snapshot) = snapshot.upgrade() {
                        let objects: Arc<dyn object_store::ObjectStore> = store.clone();
                        roots.seed(&objects, limits, snapshot.objects()).await?;
                    }
                    catalog.collect(&mut sql.client, store, limits, roots).await
                })
                .await;
            let cache_bytes = roots.resident_bytes();
            drop(session);
            result.map(|collection| (collection, cache_bytes, service))
        };
        self.task = Some(tokio::spawn(async move {
            timeout(Duration::from_secs(seconds), collect)
                .await
                .context("worker background collection timed out")?
        }));
        Ok(())
    }
    // Await by mutable reference: cancelling a select branch keeps ownership of
    // the running task, so it cannot become an untracked detached collector.
    pub(super) async fn completed(&mut self) -> Result<()> {
        let Some(task) = self.task.as_mut() else {
            return std::future::pending().await;
        };
        let result = task.await;
        self.task = None;
        let (collection, cache_bytes, service) =
            result.context("worker background collection task failed")??;
        super::drive::emit(
            &serde_json::json!({"event":"collection","collection":collection,"gc_cache_bytes":cache_bytes,"service":service}),
        )
    }
    pub(super) async fn drain(&mut self) -> Result<()> {
        if self.task.is_some() {
            self.completed().await?;
        }
        Ok(())
    }
}
impl Drop for Collector {
    fn drop(&mut self) {
        if let Some(task) = &self.task {
            task.abort();
        }
    }
}

#[cfg(test)]
mod tests;
