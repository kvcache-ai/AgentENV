//! The QEMU process and its QMP socket.
//!
//! Mirrors [`FirecrackerInstance`](crate::sandbox::firecracker): the sandbox
//! owns storage, network and guest services; this owns the VMM process.

use std::fs;
use std::os::fd::AsRawFd;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use anyhow::{bail, ensure, Context, Result};
use nix::libc;
use serde_json::Value;
use tokio::process::{Child, Command};
use tracing::debug;

use super::args::QMP_SOCKET_FILE_NAME;
use super::qmp;

const STDOUT_LOG_FILE_NAME: &str = "qemu-stdout.log";
const STDERR_LOG_FILE_NAME: &str = "qemu-stderr.log";
/// Error output quoted when QEMU exits before it is ready.
const STDERR_TAIL_BYTES: usize = 4096;

pub(super) struct QemuInstance {
    work_dir: PathBuf,
    socket_path: PathBuf,
    log_dir: PathBuf,
    process: Option<Child>,
}

impl QemuInstance {
    pub(super) fn new(work_dir: &Path, log_dir: &Path) -> Self {
        Self {
            work_dir: work_dir.to_owned(),
            socket_path: work_dir.join(QMP_SOCKET_FILE_NAME),
            log_dir: log_dir.to_owned(),
            process: None,
        }
    }

    pub(super) fn stdout_path(&self) -> PathBuf {
        self.log_dir.join(STDOUT_LOG_FILE_NAME)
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
            .stdout(fs::File::create(self.stdout_path())?)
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

    /// Wait until QMP answers, failing fast with QEMU's errors if it exits.
    pub(super) async fn wait_for_ready(&mut self, timeout: Duration) -> Result<()> {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let process = self.process.as_mut().context("QEMU process not started")?;
            if let Some(status) = process.try_wait()? {
                self.process = None;
                bail!("QEMU exited ({status}): {}", self.stderr_tail());
            }
            if matches!(
                tokio::time::timeout_at(deadline, self.qmp("query-status")).await,
                Ok(Ok(_))
            ) && tokio::time::Instant::now() < deadline
            {
                return Ok(());
            }
            ensure!(
                tokio::time::Instant::now() < deadline,
                "QEMU QMP socket did not become ready within {timeout:?}"
            );
            tokio::time::sleep_until(
                deadline.min(tokio::time::Instant::now() + Duration::from_millis(10)),
            )
            .await;
        }
    }

    pub(super) async fn qmp(&self, command: &str) -> Result<Value> {
        qmp::execute(&self.socket_path, command).await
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

    fn stderr_tail(&self) -> String {
        let stderr = fs::read(self.stderr_path()).unwrap_or_default();
        let tail = &stderr[stderr.len().saturating_sub(STDERR_TAIL_BYTES)..];
        String::from_utf8_lossy(tail).trim().to_owned()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn stop_enforces_deadline_when_qmp_does_not_respond() {
        let dir = tempfile::tempdir().unwrap();
        let mut instance = QemuInstance::new(dir.path(), dir.path());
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
        let mut instance = QemuInstance::new(dir.path(), &dir.path().join("logs"));
        instance.stop(Duration::from_millis(10)).await.unwrap();
        assert!(instance.take_process().is_none());
        assert!(instance
            .wait_for_ready(Duration::from_millis(10))
            .await
            .unwrap_err()
            .to_string()
            .contains("not started"));
    }
}
