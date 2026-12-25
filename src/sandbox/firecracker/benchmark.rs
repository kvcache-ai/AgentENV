//! Admission for a dedicated Firecracker benchmark worker.
use std::fs;
use std::sync::OnceLock;
use std::time::Duration;

use anyhow::{ensure, Context, Result};
use nix::sched::{sched_getaffinity, sched_setaffinity, CpuSet};
use nix::unistd::Pid;
use tokio::sync::{OnceCell, Semaphore, SemaphorePermit};
use tracing::info;

use crate::sandbox::envd::EnvdInstance;

static AVAILABLE: Semaphore = Semaphore::const_new(1);

fn single(cpu: usize) -> Result<CpuSet> {
    let mut mask = CpuSet::new();
    mask.set(cpu)?;
    Ok(mask)
}

fn pair(allowed: CpuSet) -> Result<(usize, usize)> {
    let cpus: Vec<_> = (0..CpuSet::count())
        .filter(|&i| allowed.is_set(i).unwrap_or(false))
        .collect();
    let [timed, helper] = cpus.as_slice() else {
        anyhow::bail!("benchmark_mode requires exactly two CPUs in the server launch affinity");
    };
    Ok((*timed, *helper))
}

fn node(cpu: usize) -> Result<usize> {
    for entry in fs::read_dir(format!("/sys/devices/system/cpu/cpu{cpu}"))? {
        if let Some(n) = entry?.file_name().to_string_lossy().strip_prefix("node") {
            return Ok(n.parse()?);
        }
    }
    anyhow::bail!("no NUMA topology for CPU {cpu}")
}

fn siblings(cpu: usize) -> Result<String> {
    Ok(fs::read_to_string(format!(
        "/sys/devices/system/cpu/cpu{cpu}/topology/thread_siblings_list"
    ))?
    .trim()
    .to_owned())
}

fn threads(pid: Pid) -> Result<Vec<Pid>> {
    fs::read_dir(format!("/proc/{pid}/task"))?
        .map(|entry| {
            let tid = entry?.file_name().to_string_lossy().parse()?;
            Ok(Pid::from_raw(tid))
        })
        .collect()
}

// A helper can retire between the task listing and a syscall or procfs read.
// Only ignore disappearance errors after confirming departure from this VMM
// or server. Losing the process itself must still fail the check.
fn check_thread(pid: Pid, tid: Pid, result: Result<()>) -> Result<()> {
    let Err(error) = result else {
        return Ok(());
    };
    let disappeared = error.downcast_ref::<nix::errno::Errno>() == Some(&nix::errno::Errno::ESRCH)
        || matches!(
            error
                .downcast_ref::<std::io::Error>()
                .and_then(std::io::Error::raw_os_error),
            Some(libc::ENOENT | libc::ESRCH)
        );
    if disappeared && !threads(pid)?.contains(&tid) {
        return Ok(());
    }
    Err(error)
}

fn visit_threads(pid: Pid, mut visit: impl FnMut(Pid) -> Result<()>) -> Result<()> {
    for tid in threads(pid)? {
        check_thread(pid, tid, visit(tid))?;
    }
    Ok(())
}

fn vcpu_zero(pid: Pid) -> Result<Pid> {
    let mut found = None;
    visit_threads(pid, |tid| {
        if fs::read_to_string(format!("/proc/{pid}/task/{tid}/comm"))?.trim() == "fc_vcpu 0" {
            ensure!(found.is_none(), "ambiguous Firecracker vCPU 0");
            found = Some(tid);
        }
        Ok(())
    })?;
    found.context("missing Firecracker vCPU 0")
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
    timed: usize,
}

impl Placement {
    pub fn detect() -> Result<Self> {
        let allowed = sched_getaffinity(Pid::from_raw(0))?;
        let (timed, helper) = pair(allowed)?;
        ensure!(
            siblings(timed)? != siblings(helper)?,
            "benchmark CPUs share a physical core"
        );
        let selected = node(timed)?;
        ensure!(selected == node(helper)?, "benchmark CPUs span NUMA nodes");
        Ok(Self {
            node: selected,
            timed,
        })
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
    timed_tid: OnceLock<Pid>,
}

impl Slot {
    pub fn acquire() -> Result<Self> {
        Self::reserve(Placement::detect()?)
    }

    #[cfg(test)]
    pub fn fixture() -> Result<Self> {
        Self::reserve(Placement { node: 0, timed: 0 })
    }

    fn reserve(placement: Placement) -> Result<Self> {
        let permit = AVAILABLE
            .try_acquire()
            .context("benchmark worker already occupied")?;
        Ok(Self {
            placement,
            _permit: permit,
            prepared: OnceCell::new(),
            timed_tid: OnceLock::new(),
        })
    }

    pub fn pin(&self, pid: Pid) -> Result<()> {
        let tid = vcpu_zero(pid)?;
        sched_setaffinity(tid, &single(self.placement.timed)?)?;
        self.timed_tid
            .set(tid)
            .map_err(|_| anyhow::anyhow!("benchmark vCPU was already pinned"))?;
        self.verify_cpu(pid)
    }

    fn verify_cpu(&self, pid: Pid) -> Result<()> {
        let tid = vcpu_zero(pid)?;
        ensure!(
            Some(&tid) == self.timed_tid.get()
                && sched_getaffinity(tid)? == single(self.placement.timed)?,
            "benchmark vCPU changed or lost affinity"
        );
        Ok(())
    }

    pub async fn verify(&self, pid: Pid) -> Result<()> {
        self.verify_cpu(pid)?;
        self.placement.verify_memory(pid).await
    }

    pub async fn prepare(&self, pid: Pid, envd: &EnvdInstance) -> Result<()> {
        self.verify_cpu(pid)?;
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
        self.verify(pid).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn benchmark_requires_an_explicit_cpu_pair() -> Result<()> {
        let mut mask = single(9)?;
        assert!(pair(mask).is_err());
        mask.set(3)?;
        assert_eq!(pair(mask)?, (3, 9));
        mask.set(12)?;
        assert!(pair(mask).is_err());
        Ok(())
    }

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

    #[test]
    fn benchmark_only_skips_confirmed_thread_departures() -> Result<()> {
        let pid = Pid::this();
        let absent = Pid::from_raw(i32::MAX);
        let current = nix::unistd::gettid();
        let esrch = || Err(nix::errno::Errno::ESRCH.into());
        let enoent = || Err(std::io::Error::from_raw_os_error(libc::ENOENT).into());
        check_thread(pid, absent, esrch())?;
        check_thread(pid, absent, enoent())?;
        assert!(check_thread(pid, current, esrch()).is_err());
        assert!(check_thread(pid, current, enoent()).is_err());
        assert!(check_thread(pid, absent, Err(nix::errno::Errno::EPERM.into())).is_err());
        assert!(check_thread(absent, absent, esrch()).is_err());
        Ok(())
    }

    #[tokio::test]
    async fn benchmark_pins_only_vcpu_zero_and_detects_drift() -> Result<()> {
        // Run in a separate process. Never change the suite's own affinity.
        const CHILD: &str = "AENV_TEST_BENCHMARK_CHILD";
        if std::env::var_os(CHILD).is_none() {
            let name = std::thread::current().name().unwrap().to_owned();
            let result = std::process::Command::new(std::env::current_exe()?)
                .env(CHILD, "1")
                .args(["--exact", &name, "--nocapture"])
                .output()?;
            ensure!(
                result.status.success()
                    && String::from_utf8_lossy(&result.stdout).contains("1 passed"),
                "affinity subprocess failed: {}",
                String::from_utf8_lossy(&result.stderr)
            );
            return Ok(());
        }

        let this = Pid::from_raw(0);
        let allowed = sched_getaffinity(this)?;
        let mut choices = (0..CpuSet::count()).filter(|&cpu| allowed.is_set(cpu).unwrap_or(false));
        let Some(first) = choices.next() else {
            return Ok(());
        };
        let Some(other) = choices.find(|&c| {
            siblings(c).ok() != siblings(first).ok() && node(c).ok() == node(first).ok()
        }) else {
            eprintln!("affinity fixture needs two visible cores on one NUMA node");
            return Ok(());
        };
        let mut mask = single(first)?;
        mask.set(other)?;
        sched_setaffinity(this, &mask)?;
        let worker = Placement::detect()?;
        let pid = Pid::this();
        let slot = Slot::reserve(worker)?;
        assert!(slot.pin(pid).is_err());
        let (ready, start) = std::sync::mpsc::channel();
        let (stop, done) = std::sync::mpsc::channel::<()>();
        let thread = std::thread::Builder::new()
            .name("fc_vcpu 0".into())
            .spawn(move || {
                ready.send(()).unwrap();
                let _ = done.recv();
            })?;
        start.recv_timeout(Duration::from_secs(5))?;
        slot.pin(pid)?;
        assert_eq!(sched_getaffinity(this)?, mask);
        let tid = vcpu_zero(pid)?;
        assert_eq!(sched_getaffinity(tid)?, single(first)?);
        sched_setaffinity(tid, &single(other)?)?;
        assert!(slot.verify(pid).await.is_err());
        drop(stop);
        thread.join().unwrap();
        assert!(slot.verify_cpu(pid).is_err());
        Ok(())
    }
}
