//! Admission for a dedicated Firecracker benchmark worker.
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use anyhow::{ensure, Context, Result};
use nix::sched::{sched_getaffinity, sched_setaffinity, CpuSet};
use nix::unistd::Pid;
use tokio::sync::{OnceCell, Semaphore, SemaphorePermit};
use tracing::info;

use crate::sandbox::envd::EnvdInstance;

static WORKER: OnceLock<Placement> = OnceLock::new();
static AVAILABLE: Semaphore = Semaphore::const_new(1);

pub(super) fn pretouch_binary() -> Result<PathBuf> {
    let path = std::env::current_exe()?.with_file_name("benchmark-pretouch");
    check_pretouch_file(&path)?;
    Ok(path)
}

fn check_pretouch_file(path: &Path) -> Result<()> {
    let metadata = path
        .metadata()
        .with_context(|| format!("inspect {}", path.display()))?;
    ensure!(
        metadata.is_file(),
        "{} is not a regular file",
        path.display()
    );
    Ok(())
}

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

fn ticks(stat: &str, cpu: usize) -> Result<(u64, u64)> {
    let name = format!("cpu{cpu}");
    let values = stat
        .lines()
        .find_map(|line| {
            let mut fields = line.split_whitespace();
            (fields.next()? == name).then_some(fields)
        })
        .context("missing benchmark CPU counters")?
        .take(8)
        .map(str::parse::<u64>)
        .collect::<Result<Vec<_>, _>>()?;
    ensure!(values.len() == 8, "incomplete CPU counters");
    Ok((values.iter().sum(), values[3]))
}

fn check_idle(before: (u64, u64), after: (u64, u64)) -> Result<()> {
    let elapsed = after
        .0
        .checked_sub(before.0)
        .context("CPU counters reset")?;
    let idle = after
        .1
        .checked_sub(before.1)
        .context("idle counters reset")?;
    ensure!(
        elapsed > 0 && idle <= elapsed && idle * 100 >= elapsed * 98,
        "benchmark CPU below 98% idle or counters unavailable ({idle}/{elapsed})"
    );
    Ok(())
}

// Linux sysfs CPU lists contain comma-separated IDs and inclusive ranges.
fn cpu_list(list: &str) -> Result<BTreeSet<usize>> {
    let mut cpus = BTreeSet::new();
    for group in list.trim().split(',') {
        let (start, end) = group.split_once('-').unwrap_or((group, group));
        let start = start.parse::<usize>()?;
        let end = end.parse::<usize>()?;
        ensure!(start <= end, "invalid CPU range {group}");
        cpus.extend(start..=end);
    }
    Ok(cpus)
}

type CoreSample = BTreeMap<usize, (u64, u64)>;

fn core_sample(timed: usize, siblings: &str, online: &str, stat: &str) -> Result<CoreSample> {
    let siblings = cpu_list(siblings)?;
    let online = cpu_list(online)?;
    ensure!(
        siblings.contains(&timed) && online.contains(&timed),
        "timed CPU {timed} missing or offline"
    );
    siblings
        .intersection(&online)
        .map(|&cpu| {
            let counters = ticks(stat, cpu).with_context(|| format!("sample CPU {cpu}"))?;
            Ok((cpu, counters))
        })
        .collect()
}

fn check_core_idle(before: &CoreSample, after: &CoreSample) -> Result<()> {
    ensure!(
        !before.is_empty() && before.keys().eq(after.keys()),
        "benchmark core topology changed during sampling"
    );
    for (&cpu, &start) in before {
        check_idle(start, after[&cpu]).with_context(|| format!("benchmark core CPU {cpu}"))?;
    }
    Ok(())
}

fn check_helpers(pid: Pid, skip: Option<Pid>, helper: usize) -> Result<()> {
    let mask = single(helper)?;
    visit_threads(pid, |tid| {
        if Some(tid) != skip {
            ensure!(
                sched_getaffinity(tid)? == mask,
                "unexpected helper affinity on thread {tid}"
            );
        }
        Ok(())
    })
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
    helper: usize,
}

impl Placement {
    fn detect() -> Result<Self> {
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
            helper,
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

    // The KVM memory helper can inherit the vCPU mask during boot. Only
    // correct this known thread in the current VMM before the guest is ready.
    fn place_boot_helpers(self, pid: Pid, vcpu: Pid) -> Result<()> {
        let helper = single(self.helper)?;
        visit_threads(pid, |tid| {
            if tid == vcpu || sched_getaffinity(tid)? == helper {
                return Ok(());
            }
            let task = format!("/proc/{pid}/task/{tid}");
            ensure!(
                fs::read_to_string(format!("{task}/comm"))?.trim() == "kvm-nx-lpage-re",
                "unexpected helper affinity on thread {tid}"
            );
            let status = fs::read_to_string(format!("{task}/status"))?;
            ensure!(
                status.lines().any(|line| {
                    line.strip_prefix("Tgid:")
                        .and_then(|v| v.trim().parse::<i32>().ok())
                        == Some(pid.as_raw())
                }),
                "KVM helper changed owner during boot"
            );
            sched_setaffinity(tid, &helper)?;
            Ok(())
        })
    }

    fn sample_core(self) -> Result<CoreSample> {
        let members = core_sample(
            self.timed,
            &siblings(self.timed)?,
            &fs::read_to_string("/sys/devices/system/cpu/online")?,
            &fs::read_to_string("/proc/stat")?,
        )?;
        ensure!(
            !members.contains_key(&self.helper),
            "helper shares the timed core"
        );
        Ok(members)
    }

    fn verify_memory(self, pid: Pid) -> Result<()> {
        // Reading numa_maps can walk the entire VMM page table.
        let maps = fs::read_to_string(format!("/proc/{pid}/numa_maps"))?;
        let (local, total) = local_pages(&maps, self.node)?;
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

// Do this before starting any node services. Existing Tokio and allocator
// threads must also move so that future children inherit the helper mask.
pub(super) fn configure() -> Result<()> {
    ensure!(
        WORKER.get().is_none(),
        "benchmark worker already configured"
    );
    let placement = Placement::detect()?;
    let helper = single(placement.helper)?;
    visit_threads(Pid::this(), |tid| {
        ensure!(
            sched_getaffinity(tid)?.is_set(placement.helper)?,
            "server thread excludes helper CPU"
        );
        sched_setaffinity(tid, &helper)?;
        Ok(())
    })?;
    check_helpers(Pid::this(), None, placement.helper)?;
    WORKER
        .set(placement)
        .map_err(|_| anyhow::anyhow!("benchmark worker already configured"))?;
    info!(?placement, "benchmark worker configured");
    Ok(())
}

/// Hold until the VMM exits, including detached teardown and error paths.
pub(super) struct Slot {
    pub placement: Placement,
    permit: Arc<SemaphorePermit<'static>>,
    prepared: OnceCell<()>,
    timed_tid: OnceLock<Pid>,
}

impl Slot {
    pub async fn acquire() -> Result<Self> {
        let placement = *WORKER.get().context("benchmark worker not configured")?;
        let slot = Self::reserve(placement)?;
        let before = slot.blocking(Placement::sample_core).await?;
        tokio::time::sleep(Duration::from_secs(3)).await;
        let after = slot.blocking(Placement::sample_core).await?;
        check_core_idle(&before, &after)?;
        Ok(slot)
    }

    #[cfg(test)]
    pub fn fixture() -> Result<Self> {
        Self::reserve(Placement {
            node: 0,
            timed: 0,
            helper: 1,
        })
    }

    fn reserve(placement: Placement) -> Result<Self> {
        let permit = AVAILABLE
            .try_acquire()
            .context("benchmark worker already occupied")?;
        Ok(Self {
            placement,
            permit: Arc::new(permit),
            prepared: OnceCell::new(),
            timed_tid: OnceLock::new(),
        })
    }

    // A blocking pass can outlive a cancelled await. Keep the worker reserved
    // until the pass exits, even on detached teardown.
    async fn blocking<T: Send + 'static>(
        &self,
        work: impl FnOnce(Placement) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let placement = self.placement;
        let permit = Arc::clone(&self.permit);
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            work(placement)
        })
        .await
        .context("join benchmark placement pass")?
    }

    async fn settle_boot(&self, pid: Pid) -> Result<()> {
        let tid = *self.timed_tid.get().context("missing timed thread")?;
        for _ in 0..10 {
            tokio::time::sleep(Duration::from_millis(5)).await;
            self.blocking(move |p| p.place_boot_helpers(pid, tid))
                .await?;
        }
        self.verify_cpu(pid).await
    }

    pub async fn pin(&self, pid: Pid) -> Result<()> {
        let tid = self
            .blocking(move |p| {
                let tid = vcpu_zero(pid)?;
                p.place_boot_helpers(pid, tid)?;
                check_helpers(pid, None, p.helper)?;
                sched_setaffinity(tid, &single(p.timed)?)?;
                Ok(tid)
            })
            .await?;
        self.timed_tid
            .set(tid)
            .map_err(|_| anyhow::anyhow!("benchmark vCPU was already pinned"))?;
        self.settle_boot(pid).await
    }

    async fn verify_cpu(&self, pid: Pid) -> Result<()> {
        let expected = *self.timed_tid.get().context("missing timed thread")?;
        self.blocking(move |p| {
            let tid = vcpu_zero(pid)?;
            ensure!(
                tid == expected && sched_getaffinity(tid)? == single(p.timed)?,
                "benchmark vCPU changed or lost affinity"
            );
            check_helpers(pid, Some(tid), p.helper)?;
            if pid != Pid::this() {
                check_helpers(Pid::this(), None, p.helper)?;
            }
            Ok(())
        })
        .await
    }

    pub async fn verify(&self, pid: Pid) -> Result<()> {
        self.verify_cpu(pid).await?;
        self.blocking(move |p| p.verify_memory(pid)).await
    }

    pub async fn prepare(&self, pid: Pid, envd: &EnvdInstance) -> Result<()> {
        self.prepared
            .get_or_try_init(|| async {
                self.settle_boot(pid).await?;
                let binary = self.blocking(|_| pretouch_binary()).await?;
                let (ns, rss_kib, faults) =
                    tokio::time::timeout(Duration::from_secs(30), envd.benchmark_pretouch(binary))
                        .await
                        .context("benchmark pre-touch timed out")??;
                info!(ns, rss_kib, faults, "benchmark guest pre-touch complete");
                self.settle_boot(pid).await
            })
            .await?;
        self.verify(pid).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn benchmark_helper_reports_path_and_preserves_io_errors() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("benchmark-pretouch");
        let error = check_pretouch_file(&path).unwrap_err();
        assert!(error.to_string().contains(&path.display().to_string()));
        assert_eq!(
            error.downcast::<std::io::Error>()?.kind(),
            std::io::ErrorKind::NotFound
        );
        let error = check_pretouch_file(dir.path()).unwrap_err();
        assert!(error.to_string().contains("not a regular file"));
        fs::write(&path, [])?;
        check_pretouch_file(&path)
    }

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
    fn benchmark_idle_uses_the_selected_cpu_and_rejects_stale_samples() -> Result<()> {
        let before = ticks("cpu12 100 0 0 0 0 0 0 0\ncpu1 1 0 2 200 1 2 3 4 8 9", 1)?;
        assert_eq!(before, (213, 200));
        check_idle(before, (313, 298))?;
        assert!(check_idle(before, (313, 297)).is_err());
        assert!(check_idle(before, before).is_err());
        assert!(check_idle(before, (200, 199)).is_err());
        assert!(ticks("cpu12 1 2 3 4 5 6 7 8", 1).is_err());
        Ok(())
    }

    #[test]
    fn benchmark_requires_every_online_sibling_to_be_idle() -> Result<()> {
        let first = "cpu2 0 0 0 0 0 0 0 0\ncpu6 0 0 0 0 0 0 0 0";
        let last = "cpu2 0 0 0 100 0 0 0 0\ncpu6 3 0 0 97 0 0 0 0";
        let sample = |online, stat| core_sample(2, "2,6-7", online, stat);
        let before = sample("0-6", first)?;
        let busy = sample("0-6", last)?;
        let error = check_core_idle(&before, &busy).unwrap_err();
        assert!(error.to_string().contains("CPU 6"));
        let boundary = "cpu2 0 0 0 100 0 0 0 0\ncpu6 2 0 0 98 0 0 0 0";
        let idle = sample("0-6", boundary)?;
        check_core_idle(&before, &idle)?;
        check_core_idle(&sample("0-5", first)?, &sample("0-5", last)?)?;
        assert!(check_core_idle(&before, &sample("0-5", last)?).is_err());
        assert!(sample("0-7", last).is_err());
        assert!(sample("0-1,6", first).is_err());
        assert!(cpu_list("6-2").is_err());
        Ok(())
    }

    #[tokio::test]
    async fn benchmark_cancelled_wait_keeps_slot_until_blocking_work_exits() -> Result<()> {
        static TEST_SLOT: Semaphore = Semaphore::const_new(1);
        let slot = Slot {
            placement: Placement {
                node: 0,
                timed: 0,
                helper: 1,
            },
            permit: Arc::new(TEST_SLOT.try_acquire()?),
            prepared: OnceCell::new(),
            timed_tid: OnceLock::new(),
        };
        let (started, ready) = tokio::sync::oneshot::channel();
        let (release, wait) = std::sync::mpsc::channel();
        let task = tokio::spawn(async move {
            slot.blocking(move |_| {
                let _ = started.send(());
                wait.recv_timeout(Duration::from_secs(5))?;
                Ok(())
            })
            .await
        });
        ready.await?;
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert!(TEST_SLOT.try_acquire().is_err());
        release.send(())?;
        drop(tokio::time::timeout(Duration::from_secs(5), TEST_SLOT.acquire()).await??);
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
        configure()?;
        let worker = *WORKER.get().unwrap();
        let pid = Pid::this();
        let slot = Slot::reserve(worker)?;
        let caller = std::thread::current().id();
        let runner = slot.blocking(|_| Ok(std::thread::current().id())).await?;
        assert_ne!(caller, runner);
        assert!(slot.pin(pid).await.is_err());
        let (ready, start) = std::sync::mpsc::channel();
        let (stop, done) = std::sync::mpsc::channel::<()>();
        let thread = std::thread::Builder::new()
            .name("fc_vcpu 0".into())
            .spawn(move || {
                ready.send(()).unwrap();
                let _ = done.recv();
            })?;
        start.recv_timeout(Duration::from_secs(5))?;
        let (ready, ready_rx) = std::sync::mpsc::channel();
        let (finish, finished) = std::sync::mpsc::channel::<()>();
        let kvm = std::thread::Builder::new()
            .name("kvm-nx-lpage-re".into())
            .spawn(move || {
                ready.send(nix::unistd::gettid()).unwrap();
                let _ = finished.recv();
            })?;
        let helper = ready_rx.recv_timeout(Duration::from_secs(5))?;
        sched_setaffinity(helper, &single(first)?)?;
        slot.pin(pid).await?;
        assert_eq!(sched_getaffinity(helper)?, single(other)?);
        assert_eq!(sched_getaffinity(this)?, single(other)?);
        let tid = vcpu_zero(pid)?;
        assert_eq!(sched_getaffinity(tid)?, single(first)?);
        sched_setaffinity(helper, &single(first)?)?;
        assert!(slot.verify_cpu(pid).await.is_err());
        assert_eq!(sched_getaffinity(helper)?, single(first)?);
        sched_setaffinity(helper, &single(other)?)?;
        sched_setaffinity(tid, &single(other)?)?;
        assert!(slot.verify(pid).await.is_err());
        drop(finish);
        kvm.join().unwrap();
        drop(stop);
        thread.join().unwrap();
        assert!(slot.verify_cpu(pid).await.is_err());
        Ok(())
    }
}
