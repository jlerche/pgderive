use super::format::hash_matches;
use anyhow::{Context, Result, ensure};
use foyer::{
    BlockEngineConfig, DeviceBuilder as _, FsDeviceBuilder, HybridCache, PsyncIoEngineConfig,
};
use futures_util::{
    FutureExt as _,
    future::{BoxFuture, Shared},
};
use serde::Deserialize;
use std::{fs::File, path::PathBuf, sync::Arc};

// One Foyer flusher rotates two aligned buffers. Keep the write queue
// small even for large disk caches. Oversized blocks bypass this tier.
const IO_BYTES: usize = 256 * 1024;

/// Disposable encoded-block cache shared by one tenant in a worker.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub struct CacheConfig {
    /// Dedicated local directory. Omit for private temporary storage.
    pub directory: Option<PathBuf>,
    /// Weighted memory tier in bytes, at least 256 KiB.
    pub memory_bytes: usize,
    /// Local disk capacity in bytes (at least 64 MiB, a multiple of 16 MiB).
    pub disk_bytes: usize,
}
impl Default for CacheConfig {
    fn default() -> Self {
        Self { directory: None, memory_bytes: 1024 * 1024, disk_bytes: 128 * 1024 * 1024 }
    }
}
/// Foyer memory/disk cache of immutable encoded blocks, never authoritative state.
#[derive(Clone, Debug)]
pub struct EncodedCache {
    cache: HybridCache<String, Vec<u8>>,
    namespace: Option<String>,
    staging: Arc<tokio::sync::Mutex<Staging>>,
    // Retain ownership until the hybrid cache has been dropped/closed.
    _ownership: Arc<File>,
}
#[derive(Debug, Default)]
struct Staging {
    bytes: usize,
    drain: Option<Shared<BoxFuture<'static, ()>>>,
}
struct DeviceOwnership {
    lock: Arc<File>,
    _capacity: Option<Arc<()>>,
}
impl CacheConfig {
    pub(crate) fn reservation(&self) -> Result<usize> {
        // Two write buffers, the corresponding retained input pieces, the
        // submission threshold and one extra entry crossing that threshold.
        self.memory_bytes.checked_add(6 * IO_BYTES).context("encoded cache reservation overflow")
    }
    pub(crate) fn validate(&self) -> Result<()> {
        ensure!(
            self.directory.as_ref().is_none_or(|path| !path.as_os_str().is_empty())
                && self.memory_bytes >= IO_BYTES
                && self.disk_bytes >= 64 * 1024 * 1024
                && self.disk_bytes.is_multiple_of(16 * 1024 * 1024),
            "invalid Foyer cache directory or capacity"
        );
        Ok(())
    }
    pub(crate) async fn open_with_capacity(
        &self,
        capacity: Option<Arc<()>>,
        namespace: Option<String>,
    ) -> Result<EncodedCache> {
        self.validate()?;
        let (directory, temporary) = if let Some(path) = &self.directory {
            std::fs::create_dir_all(path)?;
            (path.clone(), None)
        } else {
            let root = std::env::var_os("TMPDIR").unwrap_or_else(|| "/var/tmp".into());
            let mut builder = tempfile::Builder::new();
            #[cfg(unix)]
            builder.permissions(std::os::unix::fs::PermissionsExt::from_mode(0o700));
            let dir = builder.prefix("pgderive-foyer-").tempdir_in(root)?;
            (dir.path().to_owned(), Some(dir))
        };
        let lock = File::options()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(directory.join("pgderive.lock"))?;
        lock.try_lock().context("Foyer directory already owned by another worker")?;
        let lock = Arc::new(lock);
        let device = FsDeviceBuilder::new(directory.join("blocks"))
            .with_capacity(self.disk_bytes)
            .build()?;
        let ownership = Arc::new(DeviceOwnership { lock: lock.clone(), _capacity: capacity });
        let cache = HybridCache::<String, Vec<u8>>::builder()
            .with_name("pgderive-encoded")
            .with_policy(foyer::HybridCachePolicy::WriteOnInsertion)
            .memory(self.memory_bytes)
            // Foyer retains at least one entry per shard even when overweight.
            // One shard fits every admissible frame, including disk promotions.
            .with_shards(1)
            .with_weighter(move |key: &String, value: &Vec<u8>| charge(&ownership.lock, key, value))
            .storage()
            .with_io_engine_config(PsyncIoEngineConfig::new())
            .with_engine_config(
                BlockEngineConfig::new(device)
                    .with_block_size(16 * 1024 * 1024)
                    .with_buffer_pool_size(IO_BYTES)
                    .with_submit_queue_size_threshold(IO_BYTES),
            )
            .build()
            .await?;
        // Foyer opens all block partitions during build. Unlink disposable
        // files now so the OS reclaims them even if the worker is killed.
        if let Some(dir) = temporary {
            dir.close()?;
        }
        Ok(EncodedCache { cache, namespace, staging: Arc::default(), _ownership: lock })
    }
}
impl EncodedCache {
    pub(crate) fn scoped(&self, namespace: String) -> Arc<Self> {
        Arc::new(Self { namespace: Some(namespace), ..self.clone() })
    }

    #[cfg(test)]
    pub(crate) fn usage(&self) -> serde_json::Value {
        let io = self.cache.statistics();
        serde_json::json!({
            "memory_bytes": self.cache.memory().usage(),
            "disk_read_bytes": io.disk_read_bytes(), "disk_write_bytes": io.disk_write_bytes(),
        })
    }

    fn key(&self, key: &str) -> String {
        self.namespace
            .as_ref()
            .map_or_else(|| key.to_owned(), |namespace| format!("{namespace}:{key}"))
    }
    // An approximate presence check only suppresses speculative object reads.
    // The ordinary read still verifies cached payload integrity or fetches it.
    pub(super) fn may_contain(&self, key: &str) -> bool {
        self.cache.contains(&self.key(key))
    }

    // A private scan must not fill the shared memory tier with disk promotions.
    pub(super) async fn scan(&self, digest: &str) -> Option<Vec<u8>> {
        let key = self.key(digest);
        let bytes = if let Some(hit) = self.cache.memory().get(&key) {
            hit.value().clone()
        } else {
            match self.cache.storage().load(&key).await.ok()? {
                foyer::Load::Entry { value, .. } => value,
                foyer::Load::Piece { piece, .. } => piece.value().clone(),
                foyer::Load::Throttled | foyer::Load::Miss => return None,
            }
        };
        self.checked(&key, digest, bytes)
    }

    pub(super) async fn get(&self, digest: &str) -> Option<Vec<u8>> {
        let key = self.key(digest);
        let entry = self.cache.get(&key).await.ok().flatten()?;
        self.checked(&key, digest, entry.value().clone())
    }
    fn checked(&self, key: &str, digest: &str, bytes: Vec<u8>) -> Option<Vec<u8>> {
        if !hash_matches(&bytes, digest) {
            self.cache.remove(key);
            return None;
        }
        Some(bytes)
    }
    fn admission(&self, digest: &str, value: &[u8]) -> Option<(String, usize)> {
        let key = self.key(digest);
        let bytes = key.len().saturating_add(value.len());
        // Reserve the serialized header and round each entry to a disk page.
        (bytes <= IO_BYTES - 4096).then(|| (key, (bytes + 64).next_multiple_of(4096)))
    }

    // Give the shared disk flusher a chance to drain before another upload
    // burst fills it. Foreground read-through never waits for write staging.
    pub(super) async fn seed(&self, digest: &str, value: &[u8]) {
        let _ =
            tokio::time::timeout(std::time::Duration::from_millis(10), self.stage(digest, value))
                .await;
    }
    async fn stage(&self, digest: &str, value: &[u8]) {
        let Some((key, charge)) = self.admission(digest, value) else { return };
        let mut staging = self.staging.lock().await;
        // Cancellation can leave a drain marker in Foyer. Poll the same drain
        // on subsequent uploads instead of queuing more work on a slow disk.
        if let Some(drain) = &mut staging.drain {
            if drain.now_or_never().is_none() {
                return;
            }
            *staging = Staging::default();
        }
        if staging.bytes + charge > IO_BYTES {
            let storage = self.cache.storage().clone();
            staging.drain.insert(async move { storage.wait().await }.boxed().shared()).await;
            *staging = Staging::default();
        }
        self.cache.insert(key, value.to_vec());
        staging.bytes += charge;
    }

    pub(super) fn insert(&self, key: &str, value: &[u8]) {
        if let Some((key, _)) = self.admission(key, value) {
            self.cache.insert(key, value.to_vec());
        }
    }
}

// Foyer clones its memory cache into asynchronous shutdown. The weighter owns
// this lease too, so dropping our wrapper cannot unlock before shutdown finishes.
const fn charge(_ownership: &File, key: &str, value: &[u8]) -> usize {
    key.len().saturating_add(value.len())
}
#[cfg(test)]
#[path = "tests/hybrid.rs"]
mod tests;
