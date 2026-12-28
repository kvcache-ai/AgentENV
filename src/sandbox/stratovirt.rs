//! StratoVirt Linux MicroVM driver.
//!
//! The shared engine owns lifecycle, networking, envd, volumes and snapshot
//! publication. This module implements the private machine driver: process
//! and QMP control, layered memory capture, UFFD restore and metadata.

mod backend;
mod driver;
mod memory;
mod metadata;
mod uffd;
mod windows;

pub(crate) use backend::BootFiles;
pub(crate) use driver::{StratoVirtPausedState, StratoVirtSandbox, StratoVirtSandboxConfig};
pub(crate) use windows::{StratoVirtWindowsConfig, StratoVirtWindowsPausedState};
pub use windows::{WindowsSandboxBuildSpec, WindowsVmConfig};

use std::fs::{self, File, OpenOptions};
use std::io::ErrorKind;
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::os::unix::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use anyhow::{bail, ensure, Context, Result};
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixStream;
use tokio::process::{Child, Command};
use tokio::time::{sleep, timeout};

pub(crate) const WINDOWS_BOOTSTRAP_PORT: u16 = 37643;
pub(crate) const QMP_READY_TIMEOUT: Duration = Duration::from_secs(20);
pub(crate) const QMP_COMMAND_TIMEOUT: Duration = Duration::from_secs(2);
pub(crate) const SNAPSHOT_TIMEOUT: Duration = Duration::from_secs(300);

pub(crate) struct StratoVirtVm {
    pub(crate) child: Child,
    pub(crate) qmp_socket: PathBuf,
    _monitor_dir: tempfile::TempDir,
    _disk_lock: File,
    _work_lock: File,
}

impl StratoVirtVm {
    pub(crate) async fn spawn(
        work_dir: &Path,
        netns: &Path,
        socket_root: &Path,
        work_lock: File,
        disk_lock: File,
        build_command: impl FnOnce(&str) -> Result<Command>,
    ) -> Result<Self> {
        let monitor_dir = tempfile::Builder::new()
            .prefix("qmp-")
            .permissions(fs::Permissions::from_mode(0o700))
            .tempdir_in(socket_root)?;
        let qmp_socket = monitor_dir.path().join("monitor.sock");
        SocketAddr::from_pathname(&qmp_socket)
            .with_context(|| format!("invalid QMP socket path {}", qmp_socket.display()))?;
        let qmp_path = path_arg(&qmp_socket)?;
        ensure!(!qmp_path.contains(':'), "QMP paths cannot contain a colon");

        let mut command = build_command(qmp_path)?;
        command
            .current_dir(work_dir)
            .stdin(Stdio::null())
            .process_group(0)
            .kill_on_drop(true);
        let namespace = File::open(netns).context("open StratoVirt network namespace")?;
        let child = crate::privileges::spawn_tokio_command_scoped(command, &[], move || {
            nix::sched::setns(&namespace, nix::sched::CloneFlags::CLONE_NEWNET)
                .map_err(std::io::Error::from)
        })
        .await
        .context("starting StratoVirt")?;
        Ok(StratoVirtVm {
            child,
            qmp_socket,
            _monitor_dir: monitor_dir,
            _disk_lock: disk_lock,
            _work_lock: work_lock,
        })
    }

    pub(crate) async fn spawn_plain(
        work_dir: &Path,
        netns: Option<&Path>,
        socket_root: &Path,
        work_lock: File,
        disk_lock: File,
        build_command: impl FnOnce(&str) -> Result<Command>,
    ) -> Result<Self> {
        let monitor_dir = tempfile::Builder::new()
            .prefix("qmp-")
            .permissions(fs::Permissions::from_mode(0o700))
            .tempdir_in(socket_root)?;
        let qmp_socket = monitor_dir.path().join("monitor.sock");
        SocketAddr::from_pathname(&qmp_socket)
            .with_context(|| format!("invalid QMP socket path {}", qmp_socket.display()))?;
        let qmp_path = path_arg(&qmp_socket)?;
        ensure!(!qmp_path.contains(':'), "QMP paths cannot contain a colon");
        let mut command = build_command(qmp_path)?;
        command
            .current_dir(work_dir)
            .stdin(Stdio::null())
            .process_group(0)
            .kill_on_drop(true);
        let child = if let Some(netns) = netns {
            let namespace = File::open(netns)?;
            crate::privileges::spawn_tokio_command_scoped(command, &[], move || {
                nix::sched::setns(&namespace, nix::sched::CloneFlags::CLONE_NEWNET)
                    .map_err(std::io::Error::from)
            })
            .await
        } else {
            command.spawn()
        }
        .context("starting StratoVirt")?;
        Ok(StratoVirtVm {
            child,
            qmp_socket,
            _monitor_dir: monitor_dir,
            _disk_lock: disk_lock,
            _work_lock: work_lock,
        })
    }

    pub(crate) async fn execute(&self, command: &str) -> Result<Value> {
        self.execute_with_args(command, None).await
    }

    pub(crate) async fn execute_with_args(
        &self,
        command: &str,
        args: Option<Value>,
    ) -> Result<Value> {
        let deadline = if command == "query-mem-page-state" {
            SNAPSHOT_TIMEOUT
        } else {
            QMP_COMMAND_TIMEOUT
        };
        timeout(deadline, async {
            qmp_execute_with_args(UnixStream::connect(&self.qmp_socket).await?, command, args).await
        })
        .await
        .with_context(|| format!("waiting for QMP {command}"))?
    }

    pub(crate) async fn save(&self, directory: &Path, external: bool) -> Result<()> {
        let mut uri = format!("file:{}", path_arg(directory)?);
        if external {
            uri.push_str(",memory=external");
        }
        timeout(SNAPSHOT_TIMEOUT, async {
            qmp_execute_with_args(
                UnixStream::connect(&self.qmp_socket).await?,
                "migrate",
                Some(json!({ "uri": uri })),
            )
            .await?;
            loop {
                let migration = self.execute("query-migrate").await?;
                match migration["status"].as_str() {
                    Some("completed") => return Ok(()),
                    Some("setup" | "active") => sleep(Duration::from_millis(100)).await,
                    _ => bail!("StratoVirt file migration failed: {migration}"),
                }
            }
        })
        .await
        .context("saving StratoVirt memory and device state")?
    }

    pub(crate) async fn terminate_paused(&mut self) -> Result<()> {
        if self.child.try_wait()?.is_none() {
            let _ = self.execute("quit").await;
            match timeout(QMP_COMMAND_TIMEOUT, self.child.wait()).await {
                Ok(status) => {
                    status?;
                }
                Err(_) => {
                    self.child.kill().await?;
                    let _ = self.child.wait().await;
                }
            }
        }
        Ok(())
    }

    pub(crate) async fn kill_now(&mut self) {
        let _ = self.execute("quit").await;
        match timeout(QMP_COMMAND_TIMEOUT, self.child.wait()).await {
            Ok(_) => {}
            Err(_) => {
                let _ = self.child.kill().await;
                let _ = self.child.wait().await;
            }
        }
    }
}

pub(crate) fn lock_vm_file(path: &Path, create: bool) -> Result<File> {
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(create)
        .truncate(false)
        .mode(0o600)
        .open(path)
        .with_context(|| format!("opening {} for write", path.display()))?;
    file.try_lock()
        .with_context(|| format!("locking {}; another VM may be using it", path.display()))?;
    Ok(file)
}

pub(crate) fn canonical_file(path: &Path) -> Result<PathBuf> {
    let absolute = path
        .canonicalize()
        .with_context(|| format!("resolving {}", path.display()))?;
    ensure!(
        absolute.is_file(),
        "{} must be a regular file",
        absolute.display()
    );
    Ok(absolute)
}

pub(crate) fn path_arg(path: &Path) -> Result<&str> {
    path.to_str()
        .filter(|path| !path.contains([',', '=']))
        .with_context(|| {
            format!(
                "StratoVirt requires a UTF-8 path without commas or equals signs: {}",
                path.display()
            )
        })
}

pub(crate) async fn wait_for_qmp_status(path: &Path) -> Result<Value> {
    timeout(QMP_READY_TIMEOUT, async {
        let mut retry = Duration::from_millis(1);
        let stream = loop {
            match UnixStream::connect(path).await {
                Ok(stream) => break stream,
                Err(err)
                    if matches!(
                        err.kind(),
                        ErrorKind::NotFound | ErrorKind::ConnectionRefused
                    ) =>
                {
                    sleep(retry).await;
                    retry = (retry * 2).min(Duration::from_millis(10));
                }
                Err(err) => return Err(err).context("connecting to StratoVirt QMP"),
            }
        };
        qmp_execute(stream, "query-status").await
    })
    .await
    .context("waiting for StratoVirt QMP readiness")?
}

pub(crate) async fn qmp_execute(stream: UnixStream, command: &str) -> Result<Value> {
    qmp_execute_with_args(stream, command, None).await
}

pub(crate) async fn qmp_execute_with_args(
    stream: UnixStream,
    command: &str,
    arguments: Option<Value>,
) -> Result<Value> {
    let mut stream = BufReader::new(stream);
    let mut line = String::new();
    stream.read_line(&mut line).await?;
    ensure!(
        serde_json::from_str::<Value>(&line)?.get("QMP").is_some(),
        "missing QMP greeting"
    );
    qmp_call(&mut stream, "qmp_capabilities", None).await?;
    qmp_call(&mut stream, command, arguments).await
}

async fn qmp_call(
    stream: &mut BufReader<UnixStream>,
    execute: &str,
    arguments: Option<Value>,
) -> Result<Value> {
    let mut request = json!({ "execute": execute });
    if let Some(arguments) = arguments {
        request["arguments"] = arguments;
    }
    stream.write_all(format!("{request}\n").as_bytes()).await?;
    let mut line = String::new();
    loop {
        line.clear();
        ensure!(
            stream.read_line(&mut line).await? != 0,
            "QMP closed during {execute}"
        );
        let mut response: Value = serde_json::from_str(&line)?;
        if response.get("event").is_some() {
            continue;
        }
        if let Some(error) = response.get("error") {
            bail!("QMP {execute} failed: {error}");
        }
        return response
            .as_object_mut()
            .and_then(|response| response.remove("return"))
            .context("QMP response missing return");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn vmm_stratovirt_qmp_event_before_reply_and_no_mmds_commands() -> Result<()> {
        let (client, server) = UnixStream::pair()?;
        let peer = async move {
            let mut server = BufReader::new(server);
            server.write_all(b"{\"QMP\":{}}\n").await?;
            let mut seen = Vec::new();
            for (execute, reply) in [
                ("qmp_capabilities", json!({})),
                ("query-status", json!({ "running": true })),
            ] {
                let mut request = String::new();
                server.read_line(&mut request).await?;
                let request: Value = serde_json::from_str(&request)?;
                assert_eq!(request["execute"], execute);
                seen.push(execute.to_string());
                server.write_all(b"{\"event\":\"STOP\"}\n").await?;
                let response = json!({ "return": reply });
                server.write_all(format!("{response}\n").as_bytes()).await?;
            }
            assert!(!seen.iter().any(|c| c.contains("mmds")));
            Ok::<_, anyhow::Error>(())
        };
        let (status, peer) = tokio::join!(qmp_execute(client, "query-status"), peer);
        peer?;
        assert_eq!(status?["running"], true);
        Ok(())
    }

    #[tokio::test]
    async fn vmm_stratovirt_qmp_stop_migrate_cont_fixture() -> Result<()> {
        let (client, server) = UnixStream::pair()?;
        let peer = async move {
            let mut server = BufReader::new(server);
            server.write_all(b"{\"QMP\":{}}\n").await?;
            for (execute, arguments, reply) in [
                ("qmp_capabilities", None, json!({})),
                ("stop", None, json!({})),
                (
                    "migrate",
                    Some(json!({"uri": "file:/tmp/example,memory=external"})),
                    json!({}),
                ),
                ("query-migrate", None, json!({"status": "active"})),
                ("query-migrate", None, json!({"status": "completed"})),
                ("cont", None, json!({})),
            ] {
                let mut request = String::new();
                server.read_line(&mut request).await?;
                let request: Value = serde_json::from_str(&request)?;
                assert_eq!(request["execute"], execute);
                if let Some(arguments) = &arguments {
                    assert_eq!(&request["arguments"], arguments);
                }
                let response = json!({ "return": reply });
                server.write_all(format!("{response}\n").as_bytes()).await?;
            }
            Ok::<_, anyhow::Error>(())
        };
        let client_task = async {
            let stream = client;
            let mut stream = BufReader::new(stream);
            let mut line = String::new();
            stream.read_line(&mut line).await?;
            qmp_call(&mut stream, "qmp_capabilities", None).await?;
            qmp_call(&mut stream, "stop", None).await?;
            qmp_call(
                &mut stream,
                "migrate",
                Some(json!({"uri": "file:/tmp/example,memory=external"})),
            )
            .await?;
            assert_eq!(
                qmp_call(&mut stream, "query-migrate", None).await?["status"],
                "active"
            );
            assert_eq!(
                qmp_call(&mut stream, "query-migrate", None).await?["status"],
                "completed"
            );
            qmp_call(&mut stream, "cont", None).await?;
            Ok::<_, anyhow::Error>(())
        };
        let (client_result, peer_result) = tokio::join!(client_task, peer);
        client_result?;
        peer_result?;
        Ok(())
    }
}
