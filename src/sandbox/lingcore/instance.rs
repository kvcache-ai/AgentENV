//! Child `lingcore` process and its control Unix socket client.

use std::fs;
use std::io::{Read, Seek, SeekFrom};
use std::os::fd::AsFd;
use std::path::{Path, PathBuf};
use std::process::Stdio;

use anyhow::{bail, Context, Result};
use nix::sys::signal::{kill, Signal};
use nix::unistd::Pid;
use serde::Deserialize;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixStream;
use tokio::process::{Child, Command};
use tokio::time::{self, Duration, Instant};
use tracing::{debug, warn};

const CONTROL_SOCKET_FILE: &str = "lingcore.control";
const STDERR_TAIL_BYTES: u64 = 4096;

#[derive(Debug, Deserialize)]
struct WireReply {
    ok: bool,
    #[serde(default)]
    mutated: Option<bool>,
    #[serde(default)]
    error: Option<String>,
}

/// Error reported by the control socket, split by whether the guest mutated.
#[derive(Debug, thiserror::Error)]
pub(crate) enum ControlError {
    /// Failed before sending any bytes, so no order reached the VMM.
    #[error("control socket unreachable: {0}")]
    Unreachable(#[source] anyhow::Error),
    #[error("control socket I/O failed: {0}")]
    Transport(#[source] anyhow::Error),
    #[error("lingcore refused order: {message}")]
    Refused { message: String, mutated: bool },
}

impl ControlError {
    /// Whether the guest may have changed; failures after transmission starts
    /// cannot prove otherwise.
    pub(crate) fn is_mutated(&self) -> bool {
        !matches!(
            self,
            Self::Refused { mutated: false, .. } | Self::Unreachable(_)
        )
    }
}

pub(crate) struct LingcoreInstance {
    control_path: PathBuf,
    work_dir: PathBuf,
    stderr_path: Option<PathBuf>,
    process: Option<Child>,
}

impl LingcoreInstance {
    pub(crate) fn new(work_dir: PathBuf) -> Self {
        let control_path = work_dir.join(CONTROL_SOCKET_FILE);
        Self {
            control_path,
            work_dir,
            stderr_path: None,
            process: None,
        }
    }

    pub(crate) fn control_path(&self) -> &Path {
        &self.control_path
    }

    /// Tail of the VMM's stderr log for startup error diagnostics.
    pub(crate) fn stderr_summary(&self) -> String {
        let Some(path) = self.stderr_path.as_deref() else {
            return "not captured".to_string();
        };
        let read = (|| -> std::io::Result<String> {
            let mut file = fs::File::open(path)?;
            let len = file.metadata()?.len().min(STDERR_TAIL_BYTES);
            file.seek(SeekFrom::End(-(len as i64)))?;
            let mut buf = vec![0u8; len as usize];
            file.read_exact(&mut buf)?;
            Ok(String::from_utf8_lossy(&buf).trim().to_owned())
        })();
        match read {
            Ok(text) if text.is_empty() => "empty".to_string(),
            Ok(text) => text,
            Err(err) => format!("unavailable ({err})"),
        }
    }

    /// Spawn `lingcore` inside the sandbox network namespace with all
    /// capabilities dropped after `setns`.
    pub(crate) async fn spawn_with_netns(
        &mut self,
        binary: &Path,
        args: &[String],
        stdout_path: Option<&Path>,
        stderr_path: Option<&Path>,
        netns: Option<&Path>,
    ) -> Result<()> {
        if self.process.is_some() {
            bail!("lingcore process already started");
        }
        if self.control_path.exists() {
            let _ = fs::remove_file(&self.control_path);
        }
        let binary = fs::canonicalize(binary).unwrap_or_else(|_| binary.to_path_buf());
        let netns = netns
            .map(|path| {
                fs::File::open(path)
                    .with_context(|| format!("open network namespace {}", path.display()))
            })
            .transpose()?;

        let mut cmd = Command::new(&binary);
        cmd.args(args)
            .current_dir(&self.work_dir)
            .process_group(0)
            .stdin(Stdio::null());
        if let Some(path) = stdout_path {
            if let Some(parent) = path.parent() {
                fs::create_dir_all(parent)?;
            }
            cmd.stdout(Stdio::from(
                fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(path)?,
            ));
        } else {
            cmd.stdout(Stdio::null());
        }
        if let Some(path) = stderr_path {
            if let Some(parent) = path.parent() {
                fs::create_dir_all(parent)?;
            }
            cmd.stderr(Stdio::from(
                fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(path)?,
            ));
        } else {
            cmd.stderr(Stdio::null());
        }
        self.stderr_path = stderr_path.map(Path::to_path_buf);

        let child = crate::privileges::spawn_tokio_command_scoped(cmd, &[], move || {
            if let Some(netns) = netns {
                nix::sched::setns(netns.as_fd(), nix::sched::CloneFlags::CLONE_NEWNET)?;
            }
            Ok(())
        })
        .await
        .context("spawn lingcore process")?;
        self.process = Some(child);
        Ok(())
    }

    /// Wait until the control socket accepts connections or the process exits.
    pub(crate) async fn wait_for_ready(
        &mut self,
        timeout: Duration,
        poll_interval: Duration,
    ) -> Result<()> {
        let deadline = Instant::now() + timeout;
        loop {
            if let Some(child) = self.process.as_mut() {
                if let Some(status) = child.try_wait().context("poll lingcore process")? {
                    bail!(
                        "lingcore exited ({status}) before its control socket became ready; stderr: {}",
                        self.stderr_summary()
                    );
                }
            }
            if Instant::now() >= deadline {
                bail!(
                    "lingcore control socket {} did not become ready within {} ms; stderr: {}",
                    self.control_path.display(),
                    timeout.as_millis(),
                    self.stderr_summary()
                );
            }
            if self.control_path.exists() && UnixStream::connect(&self.control_path).await.is_ok() {
                return Ok(());
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            time::sleep(poll_interval.min(remaining)).await;
        }
    }

    async fn order(&self, line: &str) -> std::result::Result<WireReply, ControlError> {
        let stream = UnixStream::connect(&self.control_path)
            .await
            .map_err(|error| {
                ControlError::Unreachable(
                    anyhow::Error::new(error)
                        .context(format!("connect {}", self.control_path.display())),
                )
            })?;
        let io = async {
            let (read_half, mut write_half) = stream.into_split();
            write_half.write_all(line.as_bytes()).await?;
            write_half.write_all(b"\n").await?;
            write_half.flush().await?;
            let mut reply = String::new();
            BufReader::new(read_half).read_line(&mut reply).await?;
            if reply.is_empty() {
                bail!("lingcore closed the control connection without a reply");
            }
            Ok::<_, anyhow::Error>(reply)
        }
        .await;
        let reply = io.map_err(ControlError::Transport)?;
        let parsed: WireReply = serde_json::from_str(&reply).map_err(|err| {
            ControlError::Transport(anyhow::anyhow!("invalid control reply '{reply}': {err}"))
        })?;
        if parsed.ok {
            Ok(parsed)
        } else {
            Err(ControlError::Refused {
                message: parsed.error.unwrap_or_else(|| reply.trim().to_string()),
                // A refusal omitting `mutated` cannot prove the guest was unchanged.
                mutated: parsed.mutated.unwrap_or(true),
            })
        }
    }

    pub(crate) async fn resume(&mut self, timeout: Duration) -> Result<()> {
        match time::timeout(timeout, self.order("{\"do\":\"resume\"}")).await {
            Ok(Ok(_)) => Ok(()),
            Ok(Err(error)) => bail!("resume lingcore guest: {error}"),
            Err(_) => bail!(
                "resume lingcore guest timed out after {} ms",
                timeout.as_millis()
            ),
        }
    }

    /// Hold the guest and write its state document and sparse RAM to `at`.
    pub(crate) async fn snapshot(
        &mut self,
        at: &Path,
        timeout: Duration,
    ) -> std::result::Result<(), ControlError> {
        let at = at.to_str().ok_or_else(|| ControlError::Refused {
            message: "snapshot path is not valid UTF-8".into(),
            mutated: false,
        })?;
        let request = serde_json::json!({
            "do": "snapshot",
            "at": at,
            "pages": "dirty",
        })
        .to_string();
        time::timeout(timeout, self.order(&request))
            .await
            .map_err(|error| {
                ControlError::Transport(anyhow::anyhow!("snapshot timed out: {error}"))
            })??;
        Ok(())
    }

    /// Stop the VMM gracefully via the control socket, falling back to SIGKILL.
    pub(crate) async fn stop(&mut self, timeout: Duration) {
        if self.process.is_none() {
            return;
        }
        let deadline = Instant::now() + timeout;
        let _ = time::timeout_at(deadline, self.order("{\"do\":\"stop\"}")).await;
        if let Some(child) = self.process.as_mut() {
            match time::timeout_at(deadline, child.wait()).await {
                Ok(Ok(_)) => {}
                Ok(Err(error)) => warn!(%error, "failed waiting for lingcore exit"),
                Err(_) => {
                    if let Some(pid) = child.id() {
                        let _ = kill(Pid::from_raw(pid as i32), Signal::SIGKILL);
                    }
                    let _ = child.wait().await;
                }
            }
        }
        self.process = None;
        if self.control_path.exists() {
            let _ = fs::remove_file(&self.control_path);
        }
    }
}

impl Drop for LingcoreInstance {
    fn drop(&mut self) {
        if let Some(child) = self.process.as_mut() {
            debug!("killing unclaimed lingcore process on drop");
            if let Err(error) = child.start_kill() {
                warn!(%error, "failed to kill lingcore process on drop");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::sandbox::lingcore::instance::*;

    #[test]
    fn wire_reply_parses_success_and_refusal() {
        let ok: WireReply = serde_json::from_str(r#"{"ok":true,"state":"Paused"}"#).unwrap();
        assert!(ok.ok);

        let refused: WireReply =
            serde_json::from_str(r#"{"ok":false,"mutated":true,"error":"io, guest was changed"}"#)
                .unwrap();
        assert!(!refused.ok);
        assert_eq!(refused.mutated, Some(true));
    }

    #[tokio::test]
    async fn missing_control_socket_is_not_mutated() {
        let dir = tempfile::tempdir().unwrap();
        let instance = LingcoreInstance::new(dir.path().to_path_buf());
        let error = instance.order(r#"{"do":"snapshot"}"#).await.unwrap_err();
        assert!(
            !error.is_mutated(),
            "a failed connect cannot have mutated the guest: {error}"
        );
    }

    #[tokio::test]
    async fn refusal_without_mutated_flag_counts_as_mutated() {
        let dir = tempfile::tempdir().unwrap();
        let instance = LingcoreInstance::new(dir.path().to_path_buf());
        let listener = tokio::net::UnixListener::bind(&instance.control_path).unwrap();
        let server = tokio::spawn(async move {
            for reply in [
                r#"{"ok":false,"error":"unknown"}"#,
                r#"{"ok":false,"mutated":false,"error":"held"}"#,
            ] {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut line = String::new();
                BufReader::new(&mut stream)
                    .read_line(&mut line)
                    .await
                    .unwrap();
                stream.write_all(reply.as_bytes()).await.unwrap();
                stream.write_all(b"\n").await.unwrap();
            }
        });

        let unknown = instance.order("{\"do\":\"snapshot\"}").await.unwrap_err();
        assert!(unknown.is_mutated());
        let held = instance.order("{\"do\":\"snapshot\"}").await.unwrap_err();
        assert!(!held.is_mutated());
        server.await.unwrap();
    }

    #[test]
    fn control_error_mutation_classification() {
        let held = ControlError::Refused {
            message: "held".into(),
            mutated: false,
        };
        assert!(!held.is_mutated());
        let mutated = ControlError::Refused {
            message: "changed".into(),
            mutated: true,
        };
        assert!(mutated.is_mutated());
        let transport = ControlError::Transport(anyhow::anyhow!("closed before reply"));
        assert!(transport.is_mutated());
    }

    #[tokio::test]
    async fn snapshot_and_resume_time_out_on_stalled_reply() {
        let dir = tempfile::tempdir().unwrap();
        let mut instance = LingcoreInstance::new(dir.path().to_path_buf());
        let listener = tokio::net::UnixListener::bind(&instance.control_path).unwrap();
        let server = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                tokio::spawn(async move {
                    time::sleep(Duration::from_secs(30)).await;
                    drop(stream);
                });
            }
        });

        let started = Instant::now();
        let error = instance
            .snapshot(dir.path(), Duration::from_millis(100))
            .await
            .unwrap_err();
        assert!(error.is_mutated());
        assert!(error.to_string().contains("timed out"), "{error}");
        let resume_error = instance
            .resume(Duration::from_millis(100))
            .await
            .unwrap_err();
        assert!(
            resume_error.to_string().contains("timed out"),
            "{resume_error}"
        );
        assert!(started.elapsed() >= Duration::from_millis(200));
        assert!(started.elapsed() < Duration::from_secs(5));
        server.abort();
    }

    #[tokio::test]
    async fn snapshot_rejects_non_utf8_path_without_mutation() {
        use std::os::unix::ffi::OsStringExt;

        let dir = tempfile::tempdir().unwrap();
        let mut instance = LingcoreInstance::new(dir.path().to_path_buf());
        let bad = PathBuf::from(std::ffi::OsString::from_vec(vec![b'/', 0xff]));
        let error = instance
            .snapshot(&bad, Duration::from_millis(50))
            .await
            .unwrap_err();
        assert!(!error.is_mutated());
    }

    #[tokio::test]
    async fn stop_bounds_control_reply_wait_and_kills_child() {
        let dir = tempfile::tempdir().unwrap();
        let mut instance = LingcoreInstance::new(dir.path().to_path_buf());
        let listener = tokio::net::UnixListener::bind(&instance.control_path).unwrap();
        let server = tokio::spawn(async move {
            let (_stream, _) = listener.accept().await.unwrap();
            time::sleep(Duration::from_secs(30)).await;
        });
        let child = Command::new("sleep").arg("30").spawn().unwrap();
        let pid = child.id().unwrap() as i32;
        instance.process = Some(child);

        let started = Instant::now();
        instance.stop(Duration::from_millis(200)).await;
        assert!(started.elapsed() < Duration::from_secs(5));
        assert!(instance.process.is_none());
        assert!(kill(Pid::from_raw(pid), None).is_err());
        server.abort();
    }
}
