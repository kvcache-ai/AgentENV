//! One watcher per running VM. Never own the child or keep a detached VM alive.
use super::*;
use crate::sandbox::{ProbeOutcome, RuntimeProbe};
use nix::sys::wait::{waitid, Id, WaitPidFlag, WaitStatus};
use nix::unistd::Pid;
use std::os::fd::{AsFd, FromRawFd, OwnedFd};
use tokio::io::{unix::AsyncFd, Interest};
use tokio::time::{self, Instant};

const FAILED_RETENTION: Duration = Duration::from_secs(3600);
const REMINDER: Duration = Duration::from_secs(300);

fn watch_pid(pid: Pid) -> std::io::Result<AsyncFd<OwnedFd>> {
    // SAFETY: pidfd_open takes a scalar PID and flags, and returns a new fd on success.
    let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, pid.as_raw(), 0u32) };
    if fd < 0 {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: this is the sole owner of the descriptor returned above.
    AsyncFd::with_interest(
        unsafe { OwnedFd::from_raw_fd(fd as i32) },
        Interest::READABLE,
    )
}

// Observe only. The backend remains the sole reaper.
fn child_status(id: Id<'_>) -> std::io::Result<Option<WaitStatus>> {
    match waitid(
        id,
        WaitPidFlag::WEXITED | WaitPidFlag::WNOHANG | WaitPidFlag::WNOWAIT,
    ) {
        Ok(status) => Ok(Some(status)),
        // An intentional stop may already have reaped the child.
        Err(nix::errno::Errno::ECHILD) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

async fn wait_for_exit(fd: &AsyncFd<OwnedFd>) -> std::io::Result<Option<WaitStatus>> {
    loop {
        let mut ready = fd.readable().await?;
        match child_status(Id::PIDFd(fd.as_fd())) {
            Ok(Some(WaitStatus::StillAlive)) => ready.clear_ready(),
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
            status => return status,
        }
    }
}

fn isolation_deadline(timeout: Duration) -> Option<SystemTime> {
    if timeout.is_zero() {
        return None;
    }
    SystemTime::now().checked_add(timeout)
}

enum HealthChange<'a> {
    Isolate {
        version: Option<u64>,
        timeout: Duration,
    },
    Recover(&'a ProxyTarget),
    Exit(SandboxLogEntry),
}

#[derive(Default)]
struct Health {
    consecutive: u8,
    last_warning: Option<Instant>,
}

impl Health {
    fn observe(&mut self, state: SandboxState, success: bool) -> Option<SandboxState> {
        let recovering = state == SandboxState::Unhealthy;
        if success != recovering {
            self.consecutive = 0;
            return None;
        }
        self.consecutive += 1;
        if self.consecutive < if recovering { 2 } else { 3 } {
            return None;
        }
        self.consecutive = 0;
        Some(if recovering {
            SandboxState::Running
        } else {
            SandboxState::Unhealthy
        })
    }
}

fn event(backend: &'static str, level: LogLevel, message: &str) -> SandboxLogEntry {
    SandboxLogEntry {
        timestamp: chrono::Utc::now(),
        level,
        message: message.to_owned(),
        fields: [
            ("source".into(), backend.into()),
            ("backend".into(), backend.into()),
        ]
        .into(),
    }
}

impl<S, F, P> Orchestrator<S, F, P>
where
    S: MetadataStore + 'static,
    F: SandboxBackendFactory,
    P: SandboxPersister + 'static,
{
    pub(super) async fn start_liveness(
        self: &Arc<Self>,
        id: SandboxId,
        handle: &SandboxHandle,
        target: ProxyTarget,
    ) {
        // Keep the backend locked until watch_runtime has opened the pidfd.
        let backend = handle.lock().await;
        let Some(probe) = backend.runtime_probe() else {
            return;
        };
        self.watch_vmm(id, handle, target, probe);
    }

    pub(super) fn watch_vmm(
        self: &Arc<Self>,
        id: SandboxId,
        handle: &SandboxHandle,
        target: ProxyTarget,
        probe: RuntimeProbe,
    ) {
        let config = &ConfigManager::global_config().orchestrator;
        let interval = Duration::from_secs(config.liveness_interval_secs.max(1));
        let unhealthy_timeout = Duration::from_secs(config.unhealthy_timeout_secs);
        let weak = Arc::downgrade(self);
        let handle = Arc::downgrade(handle);
        let mut shutdown = self.shutdown_tx.subscribe();
        let pid = probe.pid;
        let pidfd = watch_pid(pid);
        tokio::spawn(async move {
            let exit = async {
                let result = match pidfd {
                    Ok(fd) => wait_for_exit(&fd).await,
                    Err(error) => Err(error),
                };
                match result {
                    Ok(status) => return status,
                    Err(error) => {
                        warn!(%id, %pid, %error, "pidfd unavailable, polling VMM at probe interval")
                    }
                }
                loop {
                    time::sleep(interval).await;
                    let handle = handle.upgrade()?;
                    // A numeric PID is safe only while this backend owns the child.
                    let Ok(backend) = handle.try_lock() else {
                        continue;
                    };
                    if backend.runtime_probe()?.pid != pid {
                        return None;
                    }
                    match child_status(Id::Pid(pid)) {
                        Ok(Some(WaitStatus::StillAlive)) => continue,
                        Ok(status) => return status,
                        Err(error) => warn!(%id, %pid, %error, "cannot poll VMM child status"),
                    }
                }
            };
            tokio::pin!(exit);
            let jitter = interval.mul_f64(rand::random::<f64>());
            let mut timer = time::interval_at(Instant::now() + jitter, interval);
            timer.set_missed_tick_behavior(MissedTickBehavior::Skip);
            let mut health = Health::default();
            loop {
                let status = tokio::select! {
                    biased;
                    _ = shutdown.changed() => break,
                    status = &mut exit => Some(status),
                    _ = timer.tick() => None,
                };
                let (Some(this), Some(handle)) = (weak.upgrade(), handle.upgrade()) else {
                    break;
                };
                if this.is_shutting_down() {
                    break;
                }
                if let Some(status) = status {
                    if let Some(status) = status {
                        this.handle_unexpected_vmm_exit(id, &handle, status).await;
                    }
                    break;
                }
                let (state, backend) = match this
                    .store
                    .get_with(&id, |m| (m.state, m.backend.as_str()))
                    .await
                {
                    Ok(Some(fields)) => fields,
                    Ok(None) => break,
                    Err(error) => {
                        warn!(sandbox_id = %id, %error, "cannot check sandbox state for liveness");
                        continue;
                    }
                };
                if !matches!(state, SandboxState::Running | SandboxState::Unhealthy) {
                    health.consecutive = 0;
                    continue;
                }
                let generation = this
                    .proxy_routes
                    .read()
                    .await
                    .route(&id)
                    .map(ProxyRoute::version);
                let result = tokio::select! {
                    biased;
                    _ = shutdown.changed() => break,
                    status = &mut exit => {
                        if let Some(status) = status {
                            this.handle_unexpected_vmm_exit(id, &handle, status).await;
                        }
                        break;
                    }
                    result = probe.check() => result,
                };
                if matches!(result, Ok(ProbeOutcome::Skipped)) {
                    continue;
                }
                if let Err(error) = &result {
                    if state == SandboxState::Running && health.consecutive == 0 {
                        warn!(sandbox_id=%id, backend, %pid, %error, "VMM health probe failed");
                    } else if health
                        .last_warning
                        .is_some_and(|last| last.elapsed() >= REMINDER)
                    {
                        warn!(sandbox_id=%id, backend, %pid, %error, "VMM remains unresponsive");
                        health.last_warning = Some(Instant::now());
                    }
                }
                let Some(next) = health.observe(state, result.is_ok()) else {
                    continue;
                };
                let change = if next == SandboxState::Unhealthy {
                    HealthChange::Isolate {
                        version: generation,
                        timeout: unhealthy_timeout,
                    }
                } else {
                    HealthChange::Recover(&target)
                };
                let deletion = this.deletion_progress(id).await;
                let progress = deletion.lock().await;
                if !matches!(*progress, DeleteProgress::Capture) {
                    break;
                }
                if let Err(error) = this.apply_health_change(id, &handle, state, change).await {
                    debug!(sandbox_id=%id, %error, "discarding stale health result");
                    continue;
                }
                health.last_warning = (next == SandboxState::Unhealthy).then(Instant::now);
            }
        });
    }

    // Hold both tables in detach order while comparing the current runtime and
    // publishing the state change. No control socket I/O is done under these locks.
    async fn apply_health_change(
        &self,
        id: SandboxId,
        handle: &SandboxHandle,
        from: SandboxState,
        change: HealthChange<'_>,
    ) -> Result<()> {
        let handles = self.sandboxes.read().await;
        if !handles
            .get(&id)
            .is_some_and(|current| Arc::ptr_eq(handle, current))
        {
            return Err(OrchestratorError::SandboxNotFound(id));
        }
        if self.is_shutting_down() {
            return Err(OrchestratorError::ShuttingDown);
        }
        let mut routes = self.proxy_routes.write().await;
        let (next, deadline, transition) = match &change {
            HealthChange::Isolate { version, timeout }
                if routes.route(&id).map(ProxyRoute::version) == *version =>
            {
                (
                    SandboxState::Unhealthy,
                    isolation_deadline(*timeout),
                    "unhealthy",
                )
            }
            HealthChange::Recover(_) if routes.route(&id).is_none() => {
                (SandboxState::Running, None, "recovered")
            }
            HealthChange::Exit(_) => (SandboxState::Failing, None, "exited"),
            _ => {
                return Err(OrchestratorError::InvalidSandboxState {
                    sandbox_id: id,
                    state: from,
                })
            }
        };
        let target = match &change {
            HealthChange::Recover(target) => Some(*target),
            _ => None,
        };
        let update = self
            .store
            .update_if_state(&id, &[from], |m| {
                m.state = next;
                m.fault_deadline = deadline;
                let backend = m.backend.as_str();
                let entry = match change {
                    HealthChange::Isolate { .. } => event(
                        backend,
                        LogLevel::Warn,
                        "VMM unresponsive after three consecutive probes",
                    ),
                    HealthChange::Recover(_) => event(backend, LogLevel::Info, "VMM recovered"),
                    HealthChange::Exit(entry) => {
                        // A cleanup error is retried by the normal eviction scan.
                        m.expires_at = Some(SystemTime::now());
                        entry
                    }
                };
                m.record_runtime_event(entry);
            })
            .await?;
        if let Some(target) = target {
            routes.upsert(
                id,
                target.clone(),
                self.next_proxy_route_version
                    .fetch_add(1, Ordering::Relaxed),
            );
        } else {
            routes.remove(&id);
        }
        drop(routes);
        drop(handles);
        let backend = update.current.backend.as_str();
        if next == SandboxState::Unhealthy {
            warn!(sandbox_id=%id, backend, ?from, "VMM isolated");
        } else if next == SandboxState::Running {
            info!(sandbox_id=%id, backend, "VMM recovered");
        }
        metrics::counter!("agentenv_vmm_health_transitions_total", "backend" => backend, "transition" => transition).increment(1);
        Ok(())
    }

    async fn handle_unexpected_vmm_exit(
        self: &Arc<Self>,
        id: SandboxId,
        handle: &SandboxHandle,
        status: WaitStatus,
    ) {
        let (reason, value) = match status {
            WaitStatus::Exited(_, code) => ("exitCode", code.to_string()),
            WaitStatus::Signaled(_, signal, _) => ("signal", (signal as i32).to_string()),
            _ => return,
        };
        let timestamp = chrono::Utc::now();
        // A capture or pause can roll back to Running. Keep the exit
        // notification until the operation commits or restores this handle.
        let mut shutdown = self.shutdown_tx.subscribe();
        while !self.is_shutting_down() {
            let transitions = [
                SandboxState::Pausing,
                SandboxState::Snapshotting,
                SandboxState::Forking,
                SandboxState::Killing,
            ];
            let current = tokio::select! {
                _ = shutdown.changed() => return,
                current = self.store.wait_while_in_states(&id, &transitions) => current,
            };
            let Ok(Some(m)) = current else {
                return;
            };
            if !matches!(m.state, SandboxState::Running | SandboxState::Unhealthy)
                || !self
                    .sandboxes
                    .read()
                    .await
                    .get(&id)
                    .is_some_and(|h| Arc::ptr_eq(h, handle))
            {
                return;
            }
            let deletion = self.deletion_progress(id).await;
            let mut progress = deletion.lock().await;
            if !matches!(*progress, DeleteProgress::Capture) {
                return;
            }
            let backend = m.backend.as_str();
            let mut entry = event(backend, LogLevel::Error, "VMM exited unexpectedly");
            entry.timestamp = timestamp;
            entry.fields.insert(reason.into(), value.clone());
            if self
                .apply_health_change(id, handle, m.state, HealthChange::Exit(entry))
                .await
                .is_err()
            {
                drop(progress);
                time::sleep(Duration::from_millis(50)).await;
                continue;
            }
            tracing::error!(sandbox_id=%id, backend, ?status, "VMM exited unexpectedly");
            // No guest remains to freeze or seal writable volumes.
            *progress = DeleteProgress::Stop {
                capture_failed: true,
            };
            if let Err(error) = self
                .delete_sandbox_impl(id, SandboxState::Failing, &mut progress, true)
                .await
            {
                warn!(sandbox_id=%id, backend, %error, "failed runtime cleanup will be retried");
            }
            return;
        }
    }

    pub(super) async fn retain_failed(&self, id: SandboxId) -> Result<()> {
        self.persister.delete_record_and_artifacts(&id).await?;
        let update = self
            .store
            .update_if_state(&id, &[SandboxState::Failing], |m| {
                m.state = SandboxState::Failed;
                m.fault_deadline = Some(SystemTime::now() + FAILED_RETENTION);
            })
            .await?;
        if let (Some(pinner), Ok(snapshot)) = (
            &self.snapshot_pinner,
            SnapshotId::parse(&update.current.snapshot_id),
        ) {
            pinner.unpin(&snapshot);
        }
        self.image_cache.unpin(RuntimeImageOwner::Paused(id));
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn isolation_deadline_is_optional() {
        assert_eq!(isolation_deadline(Duration::ZERO), None);
        let timeout = Duration::from_secs(3600);
        let start = SystemTime::now();
        let deadline = isolation_deadline(timeout).unwrap();
        assert!((start + timeout..=SystemTime::now() + timeout).contains(&deadline));
    }

    #[tokio::test]
    async fn pidfd_observes_exit_without_reaping_and_detects_backend_reap() -> anyhow::Result<()> {
        let mut child = tokio::process::Command::new("sh")
            .args(["-c", "exit 42"])
            .kill_on_drop(true)
            .spawn()?;
        let pid = Pid::from_raw(child.id().unwrap() as i32);
        let fd = watch_pid(pid)?;
        let deadline = Duration::from_secs(3);
        assert_eq!(
            time::timeout(deadline, wait_for_exit(&fd)).await??,
            Some(WaitStatus::Exited(pid, 42))
        );
        assert_eq!(
            child_status(Id::Pid(pid))?,
            Some(WaitStatus::Exited(pid, 42))
        );
        assert_eq!(child.wait().await?.code(), Some(42));
        assert_eq!(child_status(Id::Pid(pid))?, None);
        assert_eq!(time::timeout(deadline, wait_for_exit(&fd)).await??, None);
        Ok(())
    }
}
