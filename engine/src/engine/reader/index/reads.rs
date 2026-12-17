//! Combine nearby index misses from one bounded probe group. Every page
//! still goes through its own digest and parent-summary checks before use.
use super::{Address, Cache, Identity, Pack};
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
    cache: Arc<Cache>,
    siblings: Vec<Identity>,
    range: Range<u64>,
    reply: Option<oneshot::Sender<Bytes>>,
}

type Seed = (Arc<Cache>, Identity, Vec<u8>);

#[derive(Default)]
struct Batch {
    requests: Vec<Request>,
    seeds: Vec<Seed>,
    seed_bytes: usize,
}

tokio::task_local! {
    static PENDING: RefCell<Batch>;
}

pub(in crate::engine::reader) fn siblings<T>(
    address: &Address<T>,
    children: &[Address<T>],
) -> Vec<Identity> {
    if PENDING.try_with(|_| ()).is_err() {
        return Vec::new();
    }
    let mut offset = address.offset + address.length;
    let mut frames = Vec::new();
    for child in &children[children.partition_point(|child| child.offset < offset)..] {
        if child.offset != offset {
            break;
        }
        frames.push((child.hash.clone(), child.length));
        offset += child.length;
    }
    frames
}

// Drive the callers and their reads in the same scope. A failed GET or
// cancelled group drops all pending responses and releases the flight locks.
pub(in crate::engine) async fn index_batch<T>(work: impl Future<Output = Result<T>>) -> Result<T> {
    PENDING
        .scope(RefCell::default(), async {
            tokio::pin!(work);
            let output = loop {
                let result = poll_fn(|cx| match work.as_mut().poll(cx) {
                    Poll::Ready(result) => Poll::Ready(Some(result)),
                    Poll::Pending if PENDING.with(|q| !q.borrow().requests.is_empty()) => {
                        Poll::Ready(None)
                    }
                    Poll::Pending => Poll::Pending,
                })
                .await;
                if let Some(result) = result {
                    break result?;
                }
                // A cooperative yield can split adjacent misses between polls.
                // Finish gathering the bounded group before issuing its GETs.
                if !tokio::task::coop::has_budget_remaining() {
                    tokio::task::yield_now().await;
                    continue;
                }
                let mut requests = PENDING.with(|q| std::mem::take(&mut q.borrow_mut().requests));
                requests.sort_unstable_by(|a, b| {
                    (&a.pack, a.range.start).cmp(&(&b.pack, b.range.start))
                });
                let width = u64::try_from(WINDOW_BYTES)?;
                let mut credit = None;
                let groups = requests.chunk_by_mut(|a, b| {
                    credit = extend(a, b, width, credit);
                    credit.is_some()
                });
                // A direct read may own the only store permit. Keep driving it
                // and consuming completed replies while other GETs are pending.
                tokio::select! {
                    biased;
                    loaded = try_join_all(groups.map(load)) => { loaded?; }
                    result = &mut work => break result?,
                }
            };
            // Demand gets first claim on both local and tenant capacity.
            for (cache, identity, bytes) in PENDING.with(RefCell::take).seeds {
                cache.frames.seed(identity, bytes)?;
            }
            Ok(output)
        })
        .await
}

// Keep each GET strictly smaller than twice its requested bytes. Only
// unspent bytes from this same contiguous group can fund the next gap.
fn extend(a: &Request, b: &Request, width: u64, credit: Option<u64>) -> Option<u64> {
    if !Arc::ptr_eq(&a.store, &b.store)
        || !Arc::ptr_eq(&a.cache, &b.cache)
        || a.pack != b.pack
        || a.range.start / width != (b.range.end - 1) / width
    {
        return None;
    }
    let gap = b.range.start.checked_sub(a.range.end)?;
    let available = credit.unwrap_or(a.range.end - a.range.start) + (b.range.end - b.range.start);
    if gap == 0 {
        return Some(available);
    }
    if gap >= available {
        return None;
    }
    let mut remaining = gap;
    for frame in &a.siblings {
        remaining = remaining.checked_sub(frame.1)?;
        if !a.cache.frames.vacant(frame) {
            return None;
        }
        if remaining == 0 {
            return Some(available - gap);
        }
    }
    None
}

async fn load(requests: &mut [Request]) -> Result<()> {
    let first = &requests[0];
    let start = first.range.start;
    let end = requests.last().context("empty index batch")?.range.end;
    let bytes = fetch(&first.store, &first.pack, &first.cache.metrics, start..end).await?;
    let mut remaining = requests;
    while let Some((request, rest)) = remaining.split_first_mut() {
        remaining = rest;
        let mut offset = request.range.end;
        let stop = remaining.first().map_or(end, |next| next.range.start);
        for frame in request.siblings.drain(..) {
            if offset == stop {
                break;
            }
            let next = offset + frame.1;
            let gap = usize::try_from(offset - start)?..usize::try_from(next - start)?;
            PENDING.with(|pending| {
                let mut batch = pending.borrow_mut();
                // Share the 128 KiB speculative budget across all GETs in the group.
                if batch.seeds.len() < crate::engine::reader::READ_CONCURRENCY
                    && batch.seed_bytes + gap.len() <= 128 * 1024
                {
                    batch.seed_bytes += gap.len();
                    batch.seeds.push((request.cache.clone(), frame, bytes[gap].to_vec()));
                }
            });
            offset = next;
        }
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
    cache: &Arc<Cache>,
    range: Range<u64>,
    siblings: Vec<Identity>,
) -> Result<Bytes> {
    // Large standalone frames must not wait for slower siblings while pinned.
    if range.end - range.start <= u64::try_from(WINDOW_BYTES)?
        && let Ok(response) = PENDING.try_with(|pending| {
            let (reply, response) = oneshot::channel();
            pending.borrow_mut().requests.push(Request {
                store: store.clone(),
                pack: pack.clone(),
                cache: cache.clone(),
                siblings,
                range: range.clone(),
                reply: Some(reply),
            });
            response
        })
    {
        return response.await.context("index batch dropped");
    }
    fetch(store, pack, &cache.metrics, range).await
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

    fn page(offset: u64, length: u64, data: &[u8]) -> Address<()> {
        Address {
            offset,
            length,
            hash: crate::engine::reader::format::hash(data),
            first: (),
            last: (),
            blocks: 1,
            rows: 1,
            payload_bytes: 1,
            max_weight: 1,
            depth: 0,
        }
    }

    #[tokio::test(start_paused = true)]
    async fn skipped_frames_share_one_byte_budget_across_rounds() -> Result<()> {
        let store: Arc<dyn ObjectStore> = Arc::new(Store::unpaced());
        let cache = Arc::new(Cache::new(1024 * 1024, 8, false));
        let width = 72 * 1024;
        let data = [vec![1; WINDOW_BYTES], vec![2; WINDOW_BYTES]].concat();
        let pack = Pack { path: "rounds".into(), bytes: u64::try_from(data.len())? };
        store.put(&Path::from(pack.path.clone()), data.clone().into()).await?;
        index_batch(async {
            for (i, chunk) in data.chunks(WINDOW_BYTES).enumerate() {
                let start = u64::try_from(i * WINDOW_BYTES)?;
                let len = u64::try_from(width)?;
                let first = page(start, len, &chunk[..width]);
                let next = page(start + len, len, &chunk[width..2 * width]);
                let gap = siblings(&first, &[next]);
                try_join_all([
                    read(&store, &pack, &cache, start..start + len, gap),
                    read(&store, &pack, &cache, start + 2 * len..start + 3 * len, vec![]),
                ])
                .await?;
            }
            Ok(())
        })
        .await?;
        assert_eq!(cache.metrics.total_io().gets, 2);
        assert_eq!(cache.frames.stats().1, 1);
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn gap_budget_is_spent_once_and_resets_on_each_get() -> Result<()> {
        use crate::engine::reader::format::hash;
        let store: Arc<dyn ObjectStore> = Arc::new(Store::unpaced());
        let pack = Pack { path: "groups".into(), bytes: 17 };
        let data = (0..17_u8).collect::<Vec<_>>();
        store.put(&Path::from(pack.path.clone()), data.clone().into()).await?;
        let cache = Arc::new(Cache::new(8192, 8, false));
        // Two requested pairs can each cover a three-byte gap. Extending
        // either to a third frame would fetch six gap bytes for six demanded.
        let gaps = [2..5, 7..10, 12..15].map(|r| {
            let (head, tail) = data[r].split_at(1);
            vec![(hash(head), 1), (hash(tail), 2)]
        });
        let frames = index_batch(try_join_all((0_u8..4).map(|i| {
            let start = u64::from(i) * 5;
            let siblings = gaps.get(usize::from(i)).cloned().unwrap_or_default();
            read(&store, &pack, &cache, start..start + 2, siblings)
        })))
        .await?;
        assert_eq!(frames.len(), 4);
        let io = cache.metrics.total_io();
        assert_eq!((io.gets, io.fetched_bytes), (2, 14));
        for (i, gap) in gaps.iter().enumerate() {
            for (digest, length) in gap {
                assert_eq!(cache.frames.get(digest, *length).is_some(), i != 1);
            }
        }
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn demanded_frames_take_priority_over_gap_under_pressure() -> Result<()> {
        use crate::engine::{
            capacity::{Pool, Reclaim},
            reader::BlockCache,
        };
        let store: Arc<dyn ObjectStore> = Arc::new(Store::unpaced());
        let pack = Pack { path: "pressure".into(), bytes: 4 };
        store.put(&Path::from(pack.path.clone()), vec![0, 1, 2, 3].into()).await?;
        let pages = [0_u8, 1, 2, 3].map(|i| page(u64::from(i), 1, &[i]));
        // Each frame weighs at least 1 KiB. Exercise each ceiling independently.
        for (local, shared) in [(16384, 8192), (32768, 3072)] {
            let pool = Pool::new(shared, shared)?;
            let tenant = pool.tenant("reader");
            let cache = Arc::new(
                BlockCache::new(local, 3)
                    .with_capacity(Some((tenant.clone(), pool.tenant("reader"))))?,
            );
            let owner: Arc<dyn Reclaim> = cache.clone();
            tenant.register(&owner)?;
            cache.read_index(&store, &pack, (&pages[3], vec![]), true).await?;
            let gap = vec![(pages[1].hash.clone(), pages[1].length)];
            index_batch(try_join_all([
                cache.read_index(&store, &pack, (&pages[0], gap), true),
                cache.read_index(&store, &pack, (&pages[2], vec![]), true),
            ]))
            .await?;
            assert_eq!(cache.stats()?.index_reads, 2);
            for (i, page) in pages.iter().enumerate() {
                assert_eq!(cache.index.frame(page).is_some(), i != 1);
            }
        }
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn large_and_queued_frames_progress_with_one_store_permit() -> Result<()> {
        let mut backend = Store::unpaced();
        backend.read_delay = Duration::from_millis(10);
        let store: Arc<dyn ObjectStore> = Arc::new(LimitStore::new(backend, 1));
        let size = WINDOW_BYTES + 2;
        let pack = Pack { path: "mixed-index".into(), bytes: u64::try_from(size)? };
        store.put(&Path::from(pack.path.clone()), vec![7; size].into()).await?;
        let cache = Arc::new(Cache::new(4096, 4, false));
        let split = pack.bytes - 1;
        let work = index_batch(try_join_all(
            [0..split, split..pack.bytes].map(|range| read(&store, &pack, &cache, range, vec![])),
        ));
        let frames = tokio::time::timeout(Duration::from_secs(1), work).await??;
        assert_eq!(frames[0].len(), size - 1);
        assert_eq!(frames[1].as_ref(), &[7]);
        assert_eq!(cache.metrics.total_io().gets, 2);
        Ok(())
    }
}
