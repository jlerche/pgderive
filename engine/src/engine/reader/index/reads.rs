//! Combine contiguous index misses from one bounded probe group. Every page
//! still goes through its own digest and parent-summary checks before use.
use super::Pack;
use crate::engine::reader::cache::{metrics::Metrics, range::WINDOW_BYTES};
use anyhow::{Context as _, Result, ensure};
use bytes::Bytes;
use futures_util::future::try_join_all;
use object_store::{ObjectStore, ObjectStoreExt as _, path::Path};
use std::{cell::RefCell, future::poll_fn, ops::Range, sync::Arc, task::Poll};
use tokio::sync::oneshot;

struct Request {
    store: Arc<dyn ObjectStore>,
    pack: Pack,
    metrics: Arc<Metrics>,
    range: Range<u64>,
    reply: Option<oneshot::Sender<Bytes>>,
}

tokio::task_local! {
    static PENDING: RefCell<Vec<Request>>;
}

// Drive the callers and their reads in the same scope. A failed GET or
// cancelled group drops all pending responses and releases the flight locks.
pub(in crate::engine) async fn index_batch<T>(work: impl Future<Output = Result<T>>) -> Result<T> {
    PENDING
        .scope(RefCell::default(), async {
            tokio::pin!(work);
            loop {
                let result = poll_fn(|cx| match work.as_mut().poll(cx) {
                    Poll::Ready(result) => Poll::Ready(Some(result)),
                    Poll::Pending if PENDING.with(|q| !q.borrow().is_empty()) => Poll::Ready(None),
                    Poll::Pending => Poll::Pending,
                })
                .await;
                if let Some(result) = result {
                    return result;
                }
                let mut requests = PENDING.with(RefCell::take);
                requests.sort_unstable_by(|a, b| {
                    (&a.pack, a.range.start).cmp(&(&b.pack, b.range.start))
                });
                let width = u64::try_from(WINDOW_BYTES)?;
                let groups = requests.chunk_by_mut(|a, b| adjacent(a, b, width));
                // A direct read may own the only store permit. Keep driving it
                // and consuming completed replies while other GETs are pending.
                tokio::select! {
                    biased;
                    loaded = try_join_all(groups.map(load)) => { loaded?; }
                    result = &mut work => return result,
                }
            }
        })
        .await
}

fn adjacent(a: &Request, b: &Request, width: u64) -> bool {
    if a.range.end != b.range.start {
        return false;
    }
    Arc::ptr_eq(&a.store, &b.store)
        && Arc::ptr_eq(&a.metrics, &b.metrics)
        && a.pack == b.pack
        && a.range.start / width == (b.range.end - 1) / width
}

async fn load(requests: &mut [Request]) -> Result<()> {
    let first = &requests[0];
    let start = first.range.start;
    let end = requests.last().context("empty index batch")?.range.end;
    let bytes = fetch(&first.store, &first.pack, &first.metrics, start..end).await?;
    for request in requests {
        let range = usize::try_from(request.range.start - start)?
            ..usize::try_from(request.range.end - start)?;
        let reply = request.reply.take().context("missing index receiver")?;
        let _closed = reply.send(bytes.slice(range));
    }
    Ok(())
}

pub(super) async fn read(
    store: &Arc<dyn ObjectStore>,
    pack: &Pack,
    metrics: &Arc<Metrics>,
    range: Range<u64>,
) -> Result<Bytes> {
    // Large standalone frames must not wait for slower siblings while pinned.
    if range.end - range.start <= u64::try_from(WINDOW_BYTES)?
        && let Ok(response) = PENDING.try_with(|pending| {
            let (reply, response) = oneshot::channel();
            pending.borrow_mut().push(Request {
                store: store.clone(),
                pack: pack.clone(),
                metrics: metrics.clone(),
                range: range.clone(),
                reply: Some(reply),
            });
            response
        })
    {
        return response.await.context("index batch dropped");
    }
    fetch(store, pack, metrics, range).await
}

async fn fetch(
    store: &Arc<dyn ObjectStore>,
    pack: &Pack,
    metrics: &Metrics,
    range: Range<u64>,
) -> Result<Bytes> {
    let length = range.end - range.start;
    metrics.fetching(false);
    let bytes = store.get_range(&Path::from(pack.path.clone()), range).await?;
    let actual = u64::try_from(bytes.len())?;
    metrics.fetched(false, actual);
    ensure!(actual == length, "index frame length mismatch");
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::tests::store::Store;
    use object_store::limit::LimitStore;
    use std::time::Duration;

    #[tokio::test(start_paused = true)]
    async fn large_and_queued_frames_progress_with_one_store_permit() -> Result<()> {
        let mut backend = Store::unpaced();
        backend.read_delay = Duration::from_millis(10);
        let store: Arc<dyn ObjectStore> = Arc::new(LimitStore::new(backend, 1));
        let size = WINDOW_BYTES + 2;
        let pack = Pack { path: "mixed-index".into(), bytes: u64::try_from(size)? };
        store.put(&Path::from(pack.path.clone()), vec![7; size].into()).await?;
        let metrics = Arc::new(Metrics::default());
        let split = pack.bytes - 1;
        let work = index_batch(try_join_all(
            [0..split, split..pack.bytes].map(|range| read(&store, &pack, &metrics, range)),
        ));
        let frames = tokio::time::timeout(Duration::from_secs(1), work).await??;
        assert_eq!(frames[0].len(), size - 1);
        assert_eq!(frames[1].as_ref(), &[7]);
        assert_eq!(metrics.total_io().gets, 2);
        Ok(())
    }
}
