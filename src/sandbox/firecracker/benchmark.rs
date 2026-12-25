//! Admission for a dedicated Firecracker benchmark worker.
use std::fs;
use std::time::Duration;

use anyhow::{ensure, Context, Result};
use nix::sched::{sched_getaffinity, CpuSet};
use nix::unistd::Pid;
use tokio::sync::{OnceCell, Semaphore, SemaphorePermit};
use tracing::info;

use crate::sandbox::envd::EnvdInstance;

static AVAILABLE: Semaphore = Semaphore::const_new(1);

fn node(cpu: usize) -> Result<usize> {
    for entry in fs::read_dir(format!("/sys/devices/system/cpu/cpu{cpu}"))? {
        if let Some(n) = entry?.file_name().to_string_lossy().strip_prefix("node") {
            return Ok(n.parse()?);
        }
    }
    anyhow::bail!("no NUMA topology for CPU {cpu}")
}

fn local_pages(maps: &str, node: usize) -> Result<(u64, u64)> {
    let mut total = 0u64;
    let mut local = 0u64;
    // File mappings can mix anonymous COW pages with clean file pages.
    // Their per-node counts include both, so they cannot measure locality here.
    for line in maps
        .lines()
        .filter(|line| line.contains(" anon=") && !line.contains(" file="))
    {
        for field in line.split_whitespace().filter_map(|s| s.strip_prefix('N')) {
            let (id, pages) = field.split_once('=').context("invalid NUMA count")?;
            let pages = pages.parse::<u64>()?;
            total += pages;
            if id.parse::<usize>()? == node {
                local += pages;
            }
        }
    }
    ensure!(
        total > 0 && local * 100 >= total * 98,
        "benchmark NUMA locality below 98% ({local}/{total})"
    );
    Ok((local, total))
}

#[derive(Clone, Copy, Debug)]
pub(super) struct Placement {
    node: usize,
}

impl Placement {
    pub fn detect() -> Result<Self> {
        let allowed = sched_getaffinity(Pid::from_raw(0))?;
        let mut cpus = (0..CpuSet::count()).filter(|&cpu| allowed.is_set(cpu).unwrap_or(false));
        let selected = node(cpus.next().context("empty CPU affinity")?)?;
        for cpu in cpus {
            ensure!(node(cpu)? == selected, "benchmark CPUs span NUMA nodes");
        }
        Ok(Self { node: selected })
    }

    // Called on the short-lived launcher thread, never a Tokio worker.
    // Its memory policy is inherited across the prlimit and Firecracker execs.
    pub fn bind_memory(self) -> std::io::Result<()> {
        if fs::read_to_string("/sys/devices/system/node/online")?.trim() == self.node.to_string() {
            return Ok(());
        }
        let (mask, maxnode) = node_mask(self.node);
        const MPOL_BIND: libc::c_int = 2;
        // SAFETY: mask contains enough native words for the node count and
        // remains alive throughout this synchronous call on the current thread.
        let rc =
            unsafe { libc::syscall(libc::SYS_set_mempolicy, MPOL_BIND, mask.as_ptr(), maxnode) };
        if rc != 0 {
            return Err(std::io::Error::last_os_error());
        }
        Ok(())
    }

    async fn verify_memory(self, pid: Pid) -> Result<()> {
        // Reading numa_maps can walk the entire VMM page table.
        let (local, total) = tokio::task::spawn_blocking(move || {
            let maps = fs::read_to_string(format!("/proc/{pid}/numa_maps"))?;
            local_pages(&maps, self.node)
        })
        .await
        .context("join benchmark NUMA check")??;
        info!(%pid, node = self.node, local, total, "benchmark memory placement verified");
        Ok(())
    }
}

fn node_mask(node: usize) -> (Vec<libc::c_ulong>, usize) {
    // Linux get_nodes() subtracts one from maxnode before copying the mask.
    let maxnode = node + 2;
    let bits = libc::c_ulong::BITS as usize;
    let mut mask = vec![0; maxnode.div_ceil(bits)];
    mask[node / bits] = 1 << (node % bits);
    (mask, maxnode)
}

/// Hold until the VMM exits, including detached teardown and error paths.
pub(super) struct Slot {
    pub placement: Placement,
    _permit: SemaphorePermit<'static>,
    prepared: OnceCell<()>,
}

impl Slot {
    pub fn acquire() -> Result<Self> {
        Self::reserve(Placement::detect()?)
    }

    #[cfg(test)]
    pub fn fixture() -> Result<Self> {
        Self::reserve(Placement { node: 0 })
    }

    fn reserve(placement: Placement) -> Result<Self> {
        let permit = AVAILABLE
            .try_acquire()
            .context("benchmark worker already occupied")?;
        Ok(Self {
            placement,
            _permit: permit,
            prepared: OnceCell::new(),
        })
    }

    pub async fn prepare(&self, pid: Pid, envd: &EnvdInstance) -> Result<()> {
        self.prepared
            .get_or_try_init(|| async {
                let binary = std::env::current_exe()?.with_file_name("benchmark-pretouch");
                ensure!(
                    binary.is_file(),
                    "missing benchmark-pretouch next to server"
                );
                let (ns, rss_kib, faults) =
                    tokio::time::timeout(Duration::from_secs(30), envd.benchmark_pretouch(binary))
                        .await
                        .context("benchmark pre-touch timed out")??;
                info!(ns, rss_kib, faults, "benchmark guest pre-touch complete");
                Ok::<_, anyhow::Error>(())
            })
            .await?;
        self.placement.verify_memory(pid).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn benchmark_node_mask_handles_nonzero_words() {
        let bits = libc::c_ulong::BITS as usize;
        assert_eq!(node_mask(0), (vec![1], 2));
        assert_eq!(node_mask(bits - 1), (vec![1 << (bits - 1), 0], bits + 1));
        assert_eq!(node_mask(bits + 3), (vec![0, 8], bits + 5));
    }

    #[test]
    fn benchmark_excludes_mixed_file_mappings() -> Result<()> {
        let mixed = "01 default file=lib anon=1 mapped=101 N0=1 N1=100";
        assert_eq!(
            local_pages(&format!("{mixed}\n02 default anon=8 N0=8"), 0)?,
            (8, 8)
        );
        assert!(local_pages(mixed, 0).is_err());
        assert!(local_pages(&format!("{mixed}\n03 default anon=1 N0=1"), 1).is_err());
        Ok(())
    }

    #[test]
    fn benchmark_requires_local_anonymous_memory() -> Result<()> {
        let maps = "01 default anon=100 N0=98 N1=2\n02 file=lib N1=999";
        assert_eq!(local_pages(maps, 0)?, (98, 100));
        assert!(local_pages(maps, 1).is_err());
        assert!(local_pages("03 default file=other N0=22", 0).is_err());
        Ok(())
    }
}
