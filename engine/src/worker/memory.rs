//! Cache relief and admission in a private, bounded cgroup v2 namespace.
use crate::engine::capacity::Pool;
use std::{fs, io, path::Path, time::Duration};

fn bytes(path: &Path) -> Option<u64> {
    fs::read_to_string(path).ok()?.trim().parse().ok()
}

fn sample(root: &Path) -> Option<(u64, u64)> {
    let maximum = fs::read_to_string(root.join("memory.max")).ok()?;
    if maximum.trim() == "max" {
        return Some((0, u64::MAX));
    }
    let limit = maximum.trim().parse().ok()?;
    let current = bytes(&root.join("memory.current"))?;
    let stats = fs::read_to_string(root.join("memory.stat")).ok()?;
    let cold = stats.lines().find_map(|line| line.strip_prefix("inactive_file "))?.parse().ok()?;
    Some((current.saturating_sub(cold), limit))
}

/// Container-wide working set signal shared by admission and cache eviction.
#[derive(Default)]
pub struct MemoryPressure(bool);

impl MemoryPressure {
    const fn update(&mut self, used: u64, limit: u64) -> bool {
        let previous = self.0;
        if used >= limit - limit / 8 {
            self.0 = true;
        } else if used <= limit - limit / 4 {
            self.0 = false;
        }
        self.0 != previous
    }

    /// Suspend new starts at 7/8 of the ceiling and resume at 3/4.
    /// Without a finite private cgroup, only the configured query count applies.
    pub fn allows_start(&mut self) -> bool {
        if let Some((used, limit)) = sample(Path::new("/sys/fs/cgroup"))
            && self.update(used, limit)
        {
            eprintln!(
                "{}",
                serde_json::json!({"event":"worker_memory_pressure","active":self.0,"working_set_bytes":used,"limit_bytes":limit})
            );
        }
        !self.0
    }
}

pub(super) async fn monitor(cache: &Pool) -> io::Result<()> {
    if !Path::new("/sys/fs/cgroup/memory.max").exists() {
        return std::future::pending().await;
    }
    let mut pressure = MemoryPressure::default();
    loop {
        tokio::time::sleep(Duration::from_secs(1)).await;
        let active = pressure.0;
        if !pressure.allows_start() && !active {
            for owner in cache.reclaimers(None).map_err(io::Error::other)? {
                owner.reclaim();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exclude_cold_file_pages_and_sweep_once_per_pressure_episode() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let root = dir.path();
        fs::write(root.join("memory.max"), "max\n")?;
        fs::write(root.join("memory.current"), "4096\n")?;
        fs::write(root.join("memory.stat"), "anon 3000\ninactive_file 512\n")?;
        assert_eq!(sample(root), Some((0, u64::MAX)));
        fs::write(root.join("memory.max"), "4096\n")?;
        assert_eq!(sample(root), Some((3584, 4096)));
        let mut pressure = MemoryPressure::default();
        for (used, changed, active) in [
            (3583, false, false),
            (3584, true, true),
            (4096, false, true),
            (3073, false, true),
            (3072, true, false),
            (3600, true, true),
        ] {
            assert_eq!(pressure.update(used, 4096), changed);
            assert_eq!(pressure.0, active);
        }
        Ok(())
    }
}
