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
use tokio::process::{Child, Command};
use tracing::debug;

use super::args::QMP_SOCKET_FILE_NAME;
use super::qmp::{self, QmpUnavailable};

const STDOUT_LOG_FILE_NAME: &str = "qemu-stdout.log";
const STDERR_LOG_FILE_NAME: &str = "qemu-stderr.log";
/// Error output quoted when QEMU exits before it is ready.
const STDERR_TAIL_BYTES: u64 = 4096;
/// Longest Unix socket path `connect` accepts: `sun_path` less its NUL.
const MAX_SOCKET_PATH_BYTES: usize = 107;
/// `query-status` run states in which the guest can no longer make progress.
const STOPPED_RUN_STATES: [&str; 4] = ["internal-error", "io-error", "guest-panicked", "shutdown"];

pub(super) struct QemuInstance {
    work_dir: PathBuf,
    socket_path: PathBuf,
    log_dir: PathBuf,
    /// Keep the guest console; otherwise it is discarded, as Firecracker's
    /// output is without a log level, so a noisy guest cannot fill the disk.
    capture_console: bool,
    process: Option<Child>,
}

impl QemuInstance {
    pub(super) fn new(work_dir: &Path, log_dir: &Path, capture_console: bool) -> Self {
        Self {
            work_dir: work_dir.to_owned(),
            socket_path: work_dir.join(QMP_SOCKET_FILE_NAME),
            log_dir: log_dir.to_owned(),
            capture_console,
            process: None,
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
            match qmp::execute_with_timeout(&self.socket_path, "query-status", remaining).await {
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

    /// Ask QEMU to quit, killing it after `timeout`. Idempotent.
    pub(super) async fn stop(&mut self, timeout: Duration) -> Result<()> {
        let Some(process) = self.process.as_mut() else {
            return Ok(());
        };
        let deadline = tokio::time::Instant::now() + timeout;
        let _ = tokio::time::timeout_at(deadline, qmp::execute(&self.socket_path, "quit")).await;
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
}
