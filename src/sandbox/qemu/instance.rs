//! The QEMU process and its QMP socket.
//!
//! Mirrors [`FirecrackerInstance`](crate::sandbox::firecracker): the sandbox
//! owns storage, network and guest services; this owns the VMM process.

use std::fs;
use std::io::{Read, Seek, SeekFrom};
use std::os::fd::AsRawFd;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use anyhow::{bail, ensure, Context, Result};
use nix::libc;
use nix::unistd::Pid;
use serde_json::{json, Value};
use tokio::process::{Child, Command};
use tracing::debug;

use super::args::QMP_SOCKET_FILE_NAME;
use super::qmp::{self, QmpUnavailable};
use crate::sandbox::memory_snapshot::DirtyMemoryRanges;
use crate::sandbox::ProbeOutcome;

const STDOUT_LOG_FILE_NAME: &str = "qemu-stdout.log";
const STDERR_LOG_FILE_NAME: &str = "qemu-stderr.log";
/// Error output quoted when QEMU exits before it is ready.
const STDERR_TAIL_BYTES: u64 = 4096;
/// Longest Unix socket path `connect` accepts: `sun_path` less its NUL.
const MAX_SOCKET_PATH_BYTES: usize = 107;
/// `query-status` run states in which the guest can no longer make progress.
const STOPPED_RUN_STATES: [&str; 4] = ["internal-error", "io-error", "guest-panicked", "shutdown"];
/// Bound on writing a guest's state; guest RAM is not part of it.
pub(super) const MIGRATION_TIMEOUT: Duration = Duration::from_secs(60);
const MIGRATION_POLL_INTERVAL: Duration = Duration::from_millis(10);

pub(super) struct QemuInstance {
    work_dir: PathBuf,
    socket_path: PathBuf,
    log_dir: PathBuf,
    /// Keep the guest console; otherwise it is discarded, as Firecracker's
    /// output is without a log level, so a noisy guest cannot fill the disk.
    capture_console: bool,
    process: Option<Child>,
    qmp_gate: std::sync::Arc<tokio::sync::Mutex<()>>,
}

impl QemuInstance {
    pub(super) fn new(work_dir: &Path, log_dir: &Path, capture_console: bool) -> Self {
        Self {
            work_dir: work_dir.to_owned(),
            socket_path: work_dir.join(QMP_SOCKET_FILE_NAME),
            log_dir: log_dir.to_owned(),
            capture_console,
            process: None,
            qmp_gate: Default::default(),
        }
    }

    /// Where the guest console is written, when it is kept.
    pub(super) fn console_path(&self) -> Option<PathBuf> {
        self.capture_console
            .then(|| self.log_dir.join(STDOUT_LOG_FILE_NAME))
    }

    fn stderr_path(&self) -> PathBuf {
        self.log_dir.join(STDERR_LOG_FILE_NAME)
    }

    /// Spawn QEMU with `args` inside the network namespace `netns`, in the
    /// work directory, logging the guest console and QEMU errors.
    pub(super) async fn spawn(
        &mut self,
        binary: &Path,
        args: &[String],
        netns: &Path,
    ) -> Result<()> {
        if self.process.is_some() {
            bail!("QEMU process already started");
        }
        // QEMU binds the socket relative to its working directory, but QMP
        // clients connect by full path, which Linux bounds.
        ensure!(
            self.socket_path.as_os_str().len() <= MAX_SOCKET_PATH_BYTES,
            "QEMU QMP socket path {} exceeds {MAX_SOCKET_PATH_BYTES} bytes; configure a shorter qemu.work_dir",
            self.socket_path.display()
        );
        let netns = fs::File::open(netns)
            .with_context(|| format!("open QEMU network namespace {}", netns.display()))?;
        fs::create_dir_all(&self.log_dir)
            .with_context(|| format!("create QEMU log directory {}", self.log_dir.display()))?;
        let mut command = Command::new(binary);
        command
            .args(args)
            .current_dir(&self.work_dir)
            .process_group(0)
            .stdin(Stdio::null())
            .stdout(match self.console_path() {
                Some(path) => Stdio::from(fs::File::create(path)?),
                None => Stdio::null(),
            })
            .stderr(fs::File::create(self.stderr_path())?);
        let child = crate::privileges::spawn_tokio_command_scoped(command, &[], move || {
            // SAFETY: `netns` is an open network namespace descriptor and
            // this short-lived launcher thread has not spawned a child yet.
            if unsafe { libc::setns(netns.as_raw_fd(), libc::CLONE_NEWNET) } != 0 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        })
        .await
        .with_context(|| format!("spawn QEMU {}", binary.display()))?;
        debug!(pid = ?child.id(), "QEMU process spawned");
        self.process = Some(child);
        Ok(())
    }

    /// Wait until QEMU reports a running guest, failing fast when QEMU
    /// exits, rejects the query, or reports a guest that cannot run.
    pub(super) async fn wait_for_ready(
        &mut self,
        timeout: Duration,
        poll_interval: Duration,
    ) -> Result<()> {
        let deadline = tokio::time::Instant::now() + timeout;
        let mut last_state = String::from("no QMP reply");
        loop {
            let process = self.process.as_mut().context("QEMU process not started")?;
            if let Some(status) = process.try_wait()? {
                self.process = None;
                bail!("QEMU exited ({status}): {}", self.stderr_tail());
            }
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                bail!("QEMU did not report a running guest within {timeout:?}: {last_state}");
            }
            match qmp::execute_with_timeout(&self.socket_path, "query-status", None, remaining)
                .await
            {
                Ok(status) if status["running"] == true => return Ok(()),
                Ok(status) => {
                    let state = status["status"].as_str().unwrap_or("unknown");
                    ensure!(
                        !STOPPED_RUN_STATES.contains(&state),
                        "QEMU guest stopped in state {state}: {}",
                        self.stderr_tail()
                    );
                    last_state = format!("guest state {state}");
                }
                Err(error) if error.is::<QmpUnavailable>() => last_state = format!("{error:#}"),
                Err(_) if tokio::time::Instant::now() >= deadline => {
                    bail!("QEMU did not report a running guest within {timeout:?}: {last_state}");
                }
                Err(error) => return Err(error.context("query QEMU status")),
            }
            ensure!(
                tokio::time::Instant::now() < deadline,
                "QEMU did not report a running guest within {timeout:?}: {last_state}"
            );
            tokio::time::sleep_until(deadline.min(tokio::time::Instant::now() + poll_interval))
                .await;
        }
    }

    pub(super) async fn wait_for_qmp(
        &mut self,
        timeout: Duration,
        poll_interval: Duration,
    ) -> Result<()> {
        let deadline = tokio::time::Instant::now() + timeout;
        let mut last_error = String::from("no QMP reply");
        loop {
            let process = self.process.as_mut().context("QEMU process not started")?;
            if let Some(status) = process.try_wait()? {
                self.process = None;
                bail!("QEMU exited ({status}): {}", self.stderr_tail());
            }
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                bail!("QEMU QMP socket did not answer within {timeout:?}: {last_error}");
            }
            match qmp::execute_with_timeout(&self.socket_path, "query-status", None, remaining)
                .await
            {
                Ok(_) => return Ok(()),
                Err(error) if error.is::<QmpUnavailable>() => last_error = format!("{error:#}"),
                Err(_) if tokio::time::Instant::now() >= deadline => {
                    bail!("QEMU QMP socket did not answer within {timeout:?}: {last_error}");
                }
                Err(error) => return Err(error.context("query QEMU status")),
            }
            ensure!(
                tokio::time::Instant::now() < deadline,
                "QEMU QMP socket did not answer within {timeout:?}: {last_error}"
            );
            tokio::time::sleep_until(deadline.min(tokio::time::Instant::now() + poll_interval))
                .await;
        }
    }

    pub(super) fn runtime_probe(&self) -> Option<crate::sandbox::RuntimeProbe> {
        let socket = self.socket_path.clone();
        let gate = self.qmp_gate.clone();
        Some(crate::sandbox::RuntimeProbe::new(
            self.pid().ok()?,
            move || {
                let socket = socket.clone();
                let gate = gate.clone();
                async move {
                    // A busy local QMP session says nothing about the VM's health.
                    let Ok(_guard) = gate.try_lock() else {
                        return Ok(ProbeOutcome::Skipped);
                    };
                    let status = qmp::execute(&socket, "query-status", None).await?;
                    ensure!(
                        status["running"] == true,
                        "unexpected QEMU run state {}",
                        status["status"].as_str().unwrap_or("unknown")
                    );
                    Ok(ProbeOutcome::Healthy)
                }
            },
        ))
    }

    pub(super) async fn qmp(&self, command: &str) -> Result<Value> {
        // QMP accepts a single session. Serialize an in-flight probe with stop/cont.
        let _guard = self.qmp_gate.lock().await;
        qmp::execute(&self.socket_path, command, None).await
    }

    /// Stop the guest's vCPUs. QEMU drains and flushes block I/O first.
    pub(super) async fn pause(&self) -> Result<()> {
        self.qmp("stop").await.context("stop QEMU guest")?;
        Ok(())
    }

    /// Run the guest; a no-op when it already runs.
    pub(super) async fn resume(&self) -> Result<()> {
        self.qmp("cont").await.context("continue QEMU guest")?;
        Ok(())
    }

    /// Write the stopped guest's CPU and device state, without guest RAM,
    /// to `vm_state_path`, waiting at most `timeout`.
    pub(super) async fn create_state_only_snapshot(
        &self,
        vm_state_path: &Path,
        timeout: Duration,
    ) -> Result<()> {
        let deadline = tokio::time::Instant::now() + timeout;
        let wait = async {
            qmp::execute(
                &self.socket_path,
                "migrate",
                Some(json!({"uri": format!("file:{}", vm_state_path.display())})),
            )
            .await
            .context("write QEMU guest state; QEMU needs the AgentENV patch")?;
            loop {
                if migration_completed(&self.qmp("query-migrate").await?)? {
                    return Ok(());
                }
                tokio::time::sleep(MIGRATION_POLL_INTERVAL).await;
            }
        };
        match tokio::time::timeout_at(deadline, wait).await {
            Ok(result) => result,
            Err(_) => bail!("QEMU guest state was not written within {timeout:?}"),
        }
    }

    /// Guest RAM written since boot or the last [`load_state`](Self::load_state).
    pub(super) async fn get_dirty_memory_ranges(&self) -> Result<DirtyMemoryRanges> {
        let ranges = self
            .qmp("dirty-memory-ranges")
            .await
            .context("query QEMU dirty memory ranges; QEMU needs the AgentENV patch")?;
        serde_json::from_value(ranges).context("decode QEMU dirty memory ranges")
    }

    /// Load the state written by
    /// [`create_state_only_snapshot`](Self::create_state_only_snapshot)
    /// into a stopped guest whose RAM maps the matching memory image.
    pub(super) async fn load_state(&self, vm_state_path: &Path) -> Result<()> {
        qmp::execute(
            &self.socket_path,
            "restore",
            Some(json!({"vm-state": vm_state_path})),
        )
        .await
        .context("restore QEMU guest state; QEMU needs the AgentENV patch")?;
        Ok(())
    }

    /// The QEMU process, whose memory holds guest RAM.
    pub(super) fn pid(&self) -> Result<Pid> {
        let pid = self
            .process
            .as_ref()
            .and_then(Child::id)
            .context("QEMU process not running")?;
        Ok(Pid::from_raw(i32::try_from(pid)?))
    }

    /// Ask QEMU to quit, killing it after `timeout`. Idempotent.
    pub(super) async fn stop(&mut self, timeout: Duration) -> Result<()> {
        let Some(process) = self.process.as_mut() else {
            return Ok(());
        };
        let deadline = tokio::time::Instant::now() + timeout;
        let _ =
            tokio::time::timeout_at(deadline, qmp::execute(&self.socket_path, "quit", None)).await;
        match tokio::time::timeout_at(deadline, process.wait()).await {
            Ok(result) => {
                result.context("wait for QEMU exit")?;
            }
            Err(_) => process
                .kill()
                .await
                .context("kill QEMU after quit timeout")?,
        }
        self.process = None;
        let _ = fs::remove_file(&self.socket_path);
        Ok(())
    }

    /// Take the process for asynchronous teardown on drop.
    pub(super) fn take_process(&mut self) -> Option<Child> {
        self.process.take()
    }

    /// The last bytes of QEMU's error output, read without loading the log.
    fn stderr_tail(&self) -> String {
        let read_tail = || -> std::io::Result<Vec<u8>> {
            let mut file = fs::File::open(self.stderr_path())?;
            let len = file.metadata()?.len().min(STDERR_TAIL_BYTES);
            file.seek(SeekFrom::End(-(len as i64)))?;
            let mut tail = Vec::with_capacity(len as usize);
            file.read_to_end(&mut tail)?;
            Ok(tail)
        };
        match read_tail() {
            Ok(tail) => String::from_utf8_lossy(&tail).trim().to_owned(),
            Err(error) => format!("QEMU error output unavailable ({error})"),
        }
    }
}

/// Whether the `query-migrate` reply `status` reports a completed migration.
fn migration_completed(status: &Value) -> Result<bool> {
    match status.get("status").and_then(Value::as_str) {
        Some("completed") => Ok(true),
        Some(state @ ("failed" | "cancelled")) => bail!(
            "QEMU migration {state}: {}",
            status
                .get("error-desc")
                .and_then(Value::as_str)
                .unwrap_or("no error description")
        ),
        _ => Ok(false),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn stop_enforces_deadline_when_qmp_does_not_respond() {
        let dir = tempfile::tempdir().unwrap();
        let mut instance = QemuInstance::new(dir.path(), dir.path(), false);
        let listener = tokio::net::UnixListener::bind(&instance.socket_path).unwrap();
        instance.process = Some(
            Command::new("sleep")
                .arg("30")
                .kill_on_drop(true)
                .spawn()
                .unwrap(),
        );
        let stalled_peer = async {
            let (_socket, _) = listener.accept().await.unwrap();
            std::future::pending::<()>().await;
        };
        tokio::select! {
            () = stalled_peer => unreachable!(),
            result = tokio::time::timeout(Duration::from_secs(1), instance.stop(Duration::from_millis(50))) => {
                result.expect("stop must bound the stalled QMP request").unwrap();
            }
        }
        assert!(instance.take_process().is_none());
    }

    #[tokio::test]
    async fn stop_without_process_is_a_no_op() {
        let dir = tempfile::tempdir().unwrap();
        let mut instance = QemuInstance::new(dir.path(), &dir.path().join("logs"), false);
        instance.stop(Duration::from_millis(10)).await.unwrap();
        assert!(instance.take_process().is_none());
        assert!(instance
            .wait_for_ready(Duration::from_millis(10), Duration::from_millis(1))
            .await
            .unwrap_err()
            .to_string()
            .contains("not started"));
    }

    fn sleeping_instance(dir: &Path) -> QemuInstance {
        let mut instance = QemuInstance::new(dir, dir, false);
        instance.process = Some(
            Command::new("sleep")
                .arg("30")
                .kill_on_drop(true)
                .spawn()
                .unwrap(),
        );
        instance
    }

    /// Answer one QMP session, replying to `query-status` with `reply`.
    fn serve_query_status(listener: tokio::net::UnixListener, reply: &'static str) {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
        tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let mut io = BufReader::new(socket);
            io.write_all(b"{\"QMP\":{}}\n").await.unwrap();
            let mut line = String::new();
            io.read_line(&mut line).await.unwrap();
            io.write_all(b"{\"return\":{},\"id\":0}\n").await.unwrap();
            line.clear();
            io.read_line(&mut line).await.unwrap();
            io.write_all(reply.as_bytes()).await.unwrap();
            std::future::pending::<()>().await;
        });
    }

    #[tokio::test]
    async fn ready_requires_a_running_guest() {
        let dir = tempfile::tempdir().unwrap();
        let mut instance = sleeping_instance(dir.path());
        let listener = tokio::net::UnixListener::bind(&instance.socket_path).unwrap();
        serve_query_status(
            listener,
            "{\"return\":{\"running\":true,\"status\":\"running\"},\"id\":1}\n",
        );
        instance
            .wait_for_ready(Duration::from_secs(5), Duration::from_millis(1))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn qmp_readiness_accepts_a_started_stopped_guest() {
        let dir = tempfile::tempdir().unwrap();
        let mut instance = sleeping_instance(dir.path());
        let listener = tokio::net::UnixListener::bind(&instance.socket_path).unwrap();
        serve_query_status(
            listener,
            "{\"return\":{\"running\":false,\"status\":\"prelaunch\"},\"id\":1}\n",
        );
        instance
            .wait_for_qmp(Duration::from_secs(5), Duration::from_millis(1))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn ready_fails_fast_on_qmp_errors_and_stopped_guests() {
        for (reply, expected) in [
            ("{\"error\":{\"desc\":\"denied\"},\"id\":1}\n", "denied"),
            (
                "{\"return\":{\"running\":false,\"status\":\"io-error\"},\"id\":1}\n",
                "io-error",
            ),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let mut instance = sleeping_instance(dir.path());
            let listener = tokio::net::UnixListener::bind(&instance.socket_path).unwrap();
            serve_query_status(listener, reply);
            let started = tokio::time::Instant::now();
            let error = instance
                .wait_for_ready(Duration::from_secs(30), Duration::from_millis(1))
                .await
                .unwrap_err();
            assert!(format!("{error:#}").contains(expected), "{error:#}");
            assert!(started.elapsed() < Duration::from_secs(5));
        }
    }

    #[tokio::test]
    async fn ready_timeout_reports_the_last_qmp_failure() {
        let dir = tempfile::tempdir().unwrap();
        let mut instance = sleeping_instance(dir.path());
        let error = instance
            .wait_for_ready(Duration::from_millis(50), Duration::from_millis(5))
            .await
            .unwrap_err();
        assert!(
            format!("{error:#}").contains("not accepting connections"),
            "{error:#}"
        );
    }

    #[tokio::test]
    async fn spawn_rejects_an_overlong_socket_path() {
        let dir = tempfile::tempdir().unwrap();
        let work_dir = dir.path().join("w".repeat(120));
        let mut instance = QemuInstance::new(&work_dir, dir.path(), false);
        let error = instance
            .spawn(Path::new("/bin/true"), &[], Path::new("/nonexistent"))
            .await
            .unwrap_err();
        assert!(error.to_string().contains("qemu.work_dir"), "{error:#}");
    }

    #[test]
    fn console_is_kept_only_when_captured() {
        let dir = tempfile::tempdir().unwrap();
        assert!(QemuInstance::new(dir.path(), dir.path(), false)
            .console_path()
            .is_none());
        assert_eq!(
            QemuInstance::new(dir.path(), dir.path(), true).console_path(),
            Some(dir.path().join(STDOUT_LOG_FILE_NAME))
        );
    }

    #[test]
    fn stderr_tail_reads_only_the_end_of_the_log() {
        let dir = tempfile::tempdir().unwrap();
        let instance = QemuInstance::new(dir.path(), dir.path(), false);
        let mut log = vec![b'x'; 2 * STDERR_TAIL_BYTES as usize];
        log.extend_from_slice(b"final error");
        fs::write(instance.stderr_path(), &log).unwrap();
        let tail = instance.stderr_tail();
        assert_eq!(tail.len(), STDERR_TAIL_BYTES as usize);
        assert!(tail.ends_with("final error"));
    }

    /// Answer QMP sessions on the instance's socket with `reply`, recording
    /// each session's command and arguments.
    fn serve_qmp(
        instance: &QemuInstance,
        reply: impl Fn(&str) -> Value + Send + 'static,
    ) -> std::sync::Arc<std::sync::Mutex<Vec<Value>>> {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
        let listener = tokio::net::UnixListener::bind(&instance.socket_path).unwrap();
        let requests = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let recorded = requests.clone();
        tokio::spawn(async move {
            loop {
                let (socket, _) = listener.accept().await.unwrap();
                let mut io = BufReader::new(socket);
                io.write_all(b"{\"QMP\":{}}\n").await.unwrap();
                for id in 0..2 {
                    let mut line = String::new();
                    io.read_line(&mut line).await.unwrap();
                    let request: Value = serde_json::from_str(&line).unwrap();
                    let command = request["execute"].as_str().unwrap().to_owned();
                    let result = if id == 0 {
                        json!({})
                    } else {
                        recorded.lock().unwrap().push(json!({
                            "execute": command,
                            "arguments": request["arguments"],
                        }));
                        reply(&command)
                    };
                    let response = json!({"return": result, "id": id});
                    io.write_all(format!("{response}\n").as_bytes())
                        .await
                        .unwrap();
                }
            }
        });
        requests
    }

    #[tokio::test]
    async fn liveness_queries_qmp_and_requires_a_running_vm() {
        for (status, expected) in [
            (
                json!({"running": true, "status": "running"}),
                Some(ProbeOutcome::Healthy),
            ),
            (json!({"running": false, "status": "paused"}), None),
            (json!({"running": false, "status": "io-error"}), None),
            (json!({}), None),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let instance = sleeping_instance(dir.path());
            let requests = serve_qmp(&instance, move |_| status.clone());
            let probe = instance.runtime_probe().unwrap();
            assert_eq!(probe.pid, instance.pid().unwrap());
            assert_eq!(probe.check().await.ok(), expected);
            assert_eq!(
                requests.lock().unwrap().as_slice(),
                &[json!({
                    "execute": "query-status", "arguments": null
                })]
            );
        }
    }

    #[tokio::test]
    async fn liveness_skips_a_busy_qmp_gate_and_retries_after_release() {
        use futures::FutureExt;

        let dir = tempfile::tempdir().unwrap();
        let instance = sleeping_instance(dir.path());
        let probe = instance.runtime_probe().unwrap();
        let requests = serve_qmp(&instance, |_| json!({"running": true}));

        let guard = instance.qmp_gate.lock().await;
        assert!(matches!(
            probe.check().now_or_never(),
            Some(Ok(ProbeOutcome::Skipped))
        ));
        assert!(requests.lock().unwrap().is_empty());
        drop(guard);

        assert_eq!(probe.check().await.unwrap(), ProbeOutcome::Healthy);
        assert_eq!(requests.lock().unwrap().len(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn liveness_bounds_a_stalled_qmp_greeting() {
        let dir = tempfile::tempdir().unwrap();
        let instance = sleeping_instance(dir.path());
        let _listener = tokio::net::UnixListener::bind(&instance.socket_path).unwrap();
        let probe = instance.runtime_probe().unwrap();
        let started = tokio::time::Instant::now();
        let error = probe.check().await.unwrap_err();
        assert!(error.to_string().contains("timed out"));
        assert!(started.elapsed() < Duration::from_secs(2));
    }

    #[test]
    fn migration_status_reports_completion_and_failure() {
        assert!(!migration_completed(&json!({})).unwrap());
        assert!(!migration_completed(&json!({"status": "active"})).unwrap());
        assert!(migration_completed(&json!({"status": "completed"})).unwrap());
        let error = migration_completed(&json!({"status": "failed", "error-desc": "disk full"}))
            .unwrap_err()
            .to_string();
        assert!(error.contains("failed: disk full"), "{error}");
        assert!(migration_completed(&json!({"status": "cancelled"})).is_err());
    }

    #[tokio::test]
    async fn state_only_snapshot_waits_for_the_migration() {
        let dir = tempfile::tempdir().unwrap();
        let instance = QemuInstance::new(dir.path(), dir.path(), false);
        let polls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = polls.clone();
        let requests = serve_qmp(&instance, move |command| match command {
            "query-migrate" if counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 => {
                json!({"status": "active"})
            }
            "query-migrate" => json!({"status": "completed"}),
            _ => json!({}),
        });
        let path = dir.path().join("vm_state.mig");
        instance
            .create_state_only_snapshot(&path, MIGRATION_TIMEOUT)
            .await
            .unwrap();
        let requests = requests.lock().unwrap().clone();
        assert_eq!(
            requests[0],
            json!({"execute": "migrate", "arguments": {"uri": format!("file:{}", path.display())}})
        );
        assert_eq!(requests.len(), 3);
        assert!(requests[1..]
            .iter()
            .all(|request| request["execute"] == "query-migrate"));
    }

    #[tokio::test]
    async fn state_only_snapshot_times_out_during_migrate_or_poll() {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
        for stall in ["migrate", "query-migrate"] {
            let dir = tempfile::tempdir().unwrap();
            let instance = QemuInstance::new(dir.path(), dir.path(), false);
            let listener = tokio::net::UnixListener::bind(&instance.socket_path).unwrap();
            let peer = tokio::spawn(async move {
                loop {
                    let (socket, _) = listener.accept().await.unwrap();
                    let mut io = BufReader::new(socket);
                    io.write_all(b"{\"QMP\":{}}\n").await.unwrap();
                    for id in 0..2 {
                        let mut line = String::new();
                        io.read_line(&mut line).await.unwrap();
                        let request: Value = serde_json::from_str(&line).unwrap();
                        if request["execute"] == stall {
                            // Withhold the reply until the client's deadline closes the socket.
                            assert_eq!(io.read_line(&mut line).await.unwrap(), 0);
                            return;
                        }
                        let reply = format!("{{\"return\":{{}},\"id\":{id}}}\n");
                        io.write_all(reply.as_bytes()).await.unwrap();
                    }
                }
            });
            let started = tokio::time::Instant::now();
            let error = instance
                .create_state_only_snapshot(
                    &dir.path().join("vm_state.mig"),
                    Duration::from_millis(50),
                )
                .await
                .unwrap_err();
            assert!(
                error.to_string().contains("not written within"),
                "{stall}: {error:#}"
            );
            assert!(
                started.elapsed() < Duration::from_millis(300),
                "{stall} timed out late: {:?}",
                started.elapsed()
            );
            tokio::time::timeout(Duration::from_secs(1), peer)
                .await
                .unwrap()
                .unwrap();
        }
    }

    #[tokio::test]
    async fn dirty_memory_and_state_restore_use_the_patched_commands() {
        let dir = tempfile::tempdir().unwrap();
        let instance = QemuInstance::new(dir.path(), dir.path(), false);
        let requests = serve_qmp(&instance, |command| match command {
            "dirty-memory-ranges" => json!({
                "memory_size": 1u64 << 30,
                "page_size": 4096,
                "ranges": [{"base_host_virt_addr": 1u64 << 40, "image_offset": 8192, "length": 4096}],
            }),
            _ => json!({}),
        });
        let dirty = instance.get_dirty_memory_ranges().await.unwrap();
        assert_eq!(dirty.memory_size, 1 << 30);
        assert_eq!(dirty.page_size, 4096);
        assert_eq!(dirty.ranges.len(), 1);
        assert_eq!(dirty.ranges[0].base_host_virt_addr, 1 << 40);
        assert_eq!(dirty.ranges[0].image_offset, 8192);
        assert_eq!(dirty.ranges[0].length, 4096);

        let path = dir.path().join("vm_state.mig");
        instance.load_state(&path).await.unwrap();
        instance.pause().await.unwrap();
        instance.resume().await.unwrap();
        let commands: Vec<_> = requests
            .lock()
            .unwrap()
            .iter()
            .map(|request| request["execute"].as_str().unwrap().to_owned())
            .collect();
        assert_eq!(commands, ["dirty-memory-ranges", "restore", "stop", "cont"]);
        assert_eq!(
            requests.lock().unwrap()[1]["arguments"],
            json!({"vm-state": path})
        );
    }

    #[tokio::test]
    async fn pid_requires_a_running_process() {
        let dir = tempfile::tempdir().unwrap();
        let mut instance = QemuInstance::new(dir.path(), dir.path(), false);
        assert!(instance.pid().is_err());
        let child = Command::new("sleep")
            .arg("30")
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let pid = child.id().unwrap();
        instance.process = Some(child);
        assert_eq!(instance.pid().unwrap().as_raw() as u32, pid);
    }
}
