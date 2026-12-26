//! Windows ARM64 support for the StratoVirt driver.
use std::fs;
use std::net::{Ipv4Addr, SocketAddrV4};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{bail, ensure, Context, Result};
use clap::{Args, ValueEnum};
use serde::{Deserialize, Serialize};
use tokio::io::AsyncReadExt;
use tokio::net::TcpStream;
use tokio::process::Command;
use tokio::time::{sleep, timeout, Instant};
use tracing::{debug, info};

use super::backend::{file_digest, BootFiles};
use super::{canonical_file, lock_vm_file, path_arg, wait_for_qmp_status, StratoVirtVm};
use crate::cfg::ConfigManager;
use crate::digest::FileDigest;
use crate::sandbox::backend::PausedSandboxState;
use crate::sandbox::envd::{EnvdInstance, WindowsVolumeMount};
use crate::sandbox::SandboxCommonConfig;
use crate::snapshot::{
    WindowsBootKind, WindowsDisk, WindowsDiskFormat, WindowsDiskRuntime, WindowsImageVersions,
    WindowsReadiness, WindowsSnapshot, STRATOVIRT_BACKEND,
};
use crate::types::{RuntimeArtifactSet, SandboxId, SandboxResources};
use crate::virtualization::VirtualizationMode;

const VNC_PORT_OFFSET: u16 = 5900;
const VALIDITY_TIMEOUT: Duration = Duration::from_secs(180);

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct StratoVirtWindowsConfig {
    pub common: SandboxCommonConfig,
    pub cpu_count: u32,
    pub memory_mib: u32,
    pub binary: PathBuf,
    pub firmware: PathBuf,
    pub variables: PathBuf,
    pub disk: PathBuf,
    pub disk_format: WindowsDiskFormat,
    pub rootfs_virtual_size: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub envd_version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub control_plane_port: Option<u16>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub image_versions: Option<WindowsImageVersions>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile: Option<WindowsSnapshot>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub incoming: Option<BootFiles>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pause_root: Option<PathBuf>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct WindowsPausedConfigWire {
    config: StratoVirtWindowsConfig,
}

#[derive(Clone, Debug)]
pub(crate) struct StratoVirtWindowsPausedState {
    config: StratoVirtWindowsConfig,
}

impl StratoVirtWindowsPausedState {
    pub(crate) fn new(config: StratoVirtWindowsConfig) -> Self {
        Self { config }
    }

    pub(crate) fn config(&self) -> &StratoVirtWindowsConfig {
        &self.config
    }

    pub(crate) fn decode(value: serde_json::Value) -> Result<Self> {
        let object = value
            .as_object()
            .context("Windows paused state must be an object")?;
        ensure!(
            object.len() == 4
                && object.get("backend").and_then(|v| v.as_str()) == Some(STRATOVIRT_BACKEND)
                && object.get("guest").and_then(|v| v.as_str()) == Some("windows")
                && object.get("version").and_then(|v| v.as_u64()) == Some(1),
            "unsupported Windows paused state envelope"
        );
        let config_value = object
            .get("config")
            .context("missing Windows paused config")?;
        let wire: WindowsPausedConfigWire =
            serde_json::from_value(serde_json::json!({ "config": config_value.clone() }))
                .context("deserialize Windows paused state")?;
        let config = wire.config;
        let root = config
            .pause_root
            .as_ref()
            .context("Windows paused state is missing its private root")?;
        let profile = config
            .profile
            .as_ref()
            .context("Windows paused state is missing its profile")?;
        ensure!(
            profile.boot_kind == WindowsBootKind::Memory,
            "Windows paused state must be a memory continuation"
        );
        let incoming = config
            .incoming
            .as_ref()
            .context("Windows paused state is missing its migration files")?;
        for path in [
            &incoming.state,
            &incoming.memory,
            &config.firmware,
            &config.variables,
            &config.disk,
        ] {
            let resolved = canonical_file(path).map_err(|error| anyhow::anyhow!("{error:#}"))?;
            ensure!(
                resolved.starts_with(root),
                "Windows paused file is outside its private root: {}",
                path.display()
            );
        }
        Ok(Self { config })
    }
}

impl PausedSandboxState for StratoVirtWindowsPausedState {
    fn encode(&self) -> Result<serde_json::Value> {
        serde_json::to_value(serde_json::json!({
            "backend": STRATOVIRT_BACKEND,
            "guest": "windows",
            "version": 1,
            "config": self.config,
        }))
        .context("serialize Windows paused state")
    }

    fn runtime_artifacts(&self) -> RuntimeArtifactSet {
        RuntimeArtifactSet::from_overlaybd_image_configs(
            crate::sandbox::config::extra_drive_image_config_paths(&self.config.common),
        )
    }

    fn control_plane_port(&self) -> Option<u16> {
        self.config.control_plane_port
    }
}

pub(crate) fn volume_serial(index: usize) -> String {
    format!("aenv-volume-{index}")
}

pub(crate) fn windows_volume_path(path: &Path) -> Result<String> {
    let relative = path
        .strip_prefix("/")?
        .to_str()
        .context("Windows volume path must be UTF-8")?;
    ensure!(
        !relative.is_empty()
            && relative.split('/').all(|part| {
                let upper = part.to_ascii_uppercase();
                !part.is_empty()
                    && !matches!(upper.as_str(), "CON" | "PRN" | "AUX" | "NUL")
                    && !matches!(
                        upper.as_bytes(),
                        [b'C', b'O', b'M', b'1'..=b'9'] | [b'L', b'P', b'T', b'1'..=b'9']
                    )
                    && part
                        .bytes()
                        .all(|byte| byte.is_ascii_alphanumeric() || b"_-".contains(&byte))
            }),
        "Windows volume paths must use non-reserved names with letters, digits, hyphens or underscores"
    );
    Ok(format!(
        r"C:\AgentENV\volumes\{}",
        relative.replace('/', r"\")
    ))
}

pub(crate) fn instance_disk_name(format: WindowsDiskFormat) -> &'static str {
    match format {
        WindowsDiskFormat::Qcow2 => "windows.qcow2",
        WindowsDiskFormat::Raw => "windows.raw",
    }
}

pub(crate) fn command_disk_format(format: WindowsDiskFormat) -> &'static str {
    match format {
        WindowsDiskFormat::Qcow2 => "qcow2",
        WindowsDiskFormat::Raw => "raw",
    }
}

pub(crate) struct WindowsCommandSpec<'a> {
    pub binary: &'a Path,
    pub firmware: &'a Path,
    pub variables: &'a Path,
    pub disk: &'a Path,
    pub disk_format: WindowsDiskFormat,
    pub cpus: u32,
    pub memory_mib: u32,
    pub qmp_socket: &'a str,
    pub vnc_display: u16,
    pub tap: Option<&'a str>,
    pub incoming: Option<&'a Path>,
    pub volumes: &'a [(PathBuf, bool)],
    pub windows_iso: Option<&'a Path>,
    pub virtio_iso: Option<&'a Path>,
}

pub(crate) fn windows_command_args(spec: &WindowsCommandSpec<'_>) -> Result<Vec<String>> {
    let firmware = canonical_file(spec.firmware)?;
    let vars = canonical_file(spec.variables)?;
    let disk = canonical_file(spec.disk)?;
    let mut args = vec![
        "-machine".into(),
        "type=virt".into(),
        "-cpu".into(),
        "host,pmu=on".into(),
        "-smp".into(),
        spec.cpus.to_string(),
        "-m".into(),
        format!("{}M", spec.memory_mib),
        "-drive".into(),
        format!("file={},if=pflash,unit=0,readonly=on", path_arg(&firmware)?),
        "-drive".into(),
        format!("file={},if=pflash,unit=1,readonly=off", path_arg(&vars)?),
        "-drive".into(),
        format!(
            "file={},id=disk,format={},direct=off,aio=off",
            path_arg(&disk)?,
            command_disk_format(spec.disk_format)
        ),
        "-device".into(),
        "virtio-blk-pci,drive=disk,id=blk0,bus=pcie.0,addr=0x2".into(),
        "-device".into(),
        "nec-usb-xhci,bus=pcie.0,addr=0x9,id=usb".into(),
        "-device".into(),
        "usb-kbd,id=kbd".into(),
        "-device".into(),
        "usb-tablet,id=tablet".into(),
        "-device".into(),
        "ramfb,id=ramfb".into(),
        "-qmp".into(),
        format!("unix:{},server,nowait", spec.qmp_socket),
        "-vnc".into(),
        format!("127.0.0.1:{}", spec.vnc_display),
        "-serial".into(),
        "file,path=serial.log".into(),
        "-D".into(),
        "stratovirt.log".into(),
    ];
    for (id, iso) in [("windows", spec.windows_iso), ("virtio", spec.virtio_iso)] {
        if let Some(iso) = iso {
            let iso = canonical_file(iso)?;
            args.push("-drive".into());
            args.push(format!(
                "if=none,id={id},format=raw,media=cdrom,readonly=on,aio=off,direct=off,file={}",
                path_arg(&iso)?
            ));
            args.push("-device".into());
            args.push(format!("usb-storage,drive={id},id={id}"));
        }
    }
    if let Some(tap) = spec.tap {
        ensure!(!tap.contains([',', '=']), "invalid TAP name {tap:?}");
        args.extend([
            "-netdev".into(),
            format!("tap,ifname={tap},id=hostnet0"),
            "-device".into(),
            "virtio-net-pci,netdev=hostnet0,id=net0,bus=pcie.0,addr=0x6".into(),
        ]);
    }
    for (index, (path, read_only)) in spec.volumes.iter().enumerate() {
        let id = format!("volume{index}");
        let read_only = if *read_only { "on" } else { "off" };
        args.extend([
            "-drive".into(),
            format!(
                "file={},id={id},format=raw,direct=off,aio=off,readonly={read_only}",
                path_arg(path)?
            ),
            "-device".into(),
            format!(
                "virtio-blk-pci,drive={id},id={id},serial={},bus=pcie.0,addr={:#x}",
                volume_serial(index),
                0x10 + index
            ),
        ]);
    }
    if let Some(incoming) = spec.incoming {
        let incoming = fs::canonicalize(incoming).with_context(|| {
            format!("resolve Windows incoming directory {}", incoming.display())
        })?;
        args.push("-incoming".into());
        args.push(format!("file:{}", path_arg(&incoming)?));
    }
    Ok(args)
}

pub(crate) fn build_windows_command(spec: &WindowsCommandSpec<'_>) -> Result<Command> {
    let binary = which::which(spec.binary)
        .with_context(|| format!("locating StratoVirt at {}", spec.binary.display()))?;
    let mut command = Command::new(binary);
    command
        .args(windows_command_args(spec)?)
        .stdin(Stdio::null())
        .kill_on_drop(true);
    Ok(command)
}

/// Operator-facing Windows VM launcher (`agentenv server windows`).
#[derive(Args, Debug)]
pub struct WindowsVmConfig {
    /// StratoVirt executable, built with VNC, RAMFB and USB storage.
    #[arg(long, default_value = "stratovirt")]
    pub stratovirt: PathBuf,
    /// Directory for persistent UEFI variables, QMP socket and logs.
    #[arg(long)]
    pub work_dir: PathBuf,
    /// Writable Windows system disk.
    #[arg(long)]
    pub disk: PathBuf,
    #[arg(long, value_enum, default_value = "qcow2")]
    pub disk_format: CliDiskFormat,
    /// Read-only EDK II AArch64 firmware image.
    #[arg(long, default_value = "/usr/share/edk2/aarch64/QEMU_EFI-pflash.raw")]
    pub firmware: PathBuf,
    /// Initial UEFI variables for a new VM.
    #[arg(
        long,
        default_value = "/usr/share/edk2/aarch64/vars-template-pflash.raw"
    )]
    pub firmware_vars_template: PathBuf,
    #[arg(long)]
    pub windows_iso: Option<PathBuf>,
    #[arg(long)]
    pub virtio_iso: Option<PathBuf>,
    #[arg(long, default_value_t = 8, value_parser = clap::value_parser!(u32).range(1..))]
    pub cpus: u32,
    #[arg(long, default_value_t = 8192, value_parser = clap::value_parser!(u32).range(1..))]
    pub memory_mib: u32,
    #[arg(long, default_value_t = 20, value_parser = clap::value_parser!(u16).range(..=i64::from(u16::MAX - VNC_PORT_OFFSET)))]
    pub vnc_display: u16,
    #[arg(long)]
    pub tap: Option<String>,
    #[arg(long)]
    pub disable_seccomp: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub enum CliDiskFormat {
    Qcow2,
    Raw,
}

impl From<CliDiskFormat> for WindowsDiskFormat {
    fn from(value: CliDiskFormat) -> Self {
        match value {
            CliDiskFormat::Qcow2 => Self::Qcow2,
            CliDiskFormat::Raw => Self::Raw,
        }
    }
}

impl WindowsVmConfig {
    pub async fn run(self, shutdown: impl std::future::Future<Output = ()>) -> Result<()> {
        let mut vm = self.spawn().await?;
        tokio::pin!(shutdown);
        let ready = tokio::select! {
            result = wait_for_qmp_status(&vm.qmp_socket) => result,
            status = vm.child.wait() => bail!("StratoVirt exited before QMP was ready ({})", status?),
            _ = &mut shutdown => {
                vm.kill_now().await;
                return Ok(());
            }
        };
        if let Err(error) = ready {
            let _ = vm.kill_now().await;
            return Err(error);
        }
        info!(
            pid = vm.child.id(),
            qmp = %vm.qmp_socket.display(),
            vnc_port = VNC_PORT_OFFSET + self.vnc_display,
            "StratoVirt Windows VM is running"
        );
        tokio::select! {
            status = vm.child.wait() => {
                let status = status?;
                ensure!(status.success(), "StratoVirt exited with {status}");
                Ok(())
            }
            _ = shutdown => {
                vm.kill_now().await;
                Ok(())
            }
        }
    }

    async fn spawn(&self) -> Result<StratoVirtVm> {
        ensure!(
            cfg!(target_arch = "aarch64"),
            "StratoVirt Windows requires an aarch64 KVM host"
        );
        fs::create_dir_all(&self.work_dir)?;
        let work_dir = fs::canonicalize(&self.work_dir)?;
        let disk = canonical_file(&self.disk)?;
        let vars = work_dir.join("uefi-vars.raw");
        if !vars.try_exists()? {
            fs::copy(canonical_file(&self.firmware_vars_template)?, &vars)?;
            fs::File::open(&vars)?.sync_all()?;
        }
        let disk_format: WindowsDiskFormat = self.disk_format.into();
        let mut command = build_windows_command(&WindowsCommandSpec {
            binary: &self.stratovirt,
            firmware: &self.firmware,
            variables: &vars,
            disk: &disk,
            disk_format,
            cpus: self.cpus,
            memory_mib: self.memory_mib,
            qmp_socket: "qmp.sock",
            vnc_display: self.vnc_display,
            tap: self.tap.as_deref(),
            incoming: None,
            volumes: &[],
            windows_iso: self.windows_iso.as_deref(),
            virtio_iso: self.virtio_iso.as_deref(),
        })?;
        if self.disable_seccomp {
            command.arg("-disable-seccomp");
        }
        // Rebuild through StratoVirtVm::spawn so the QMP socket path and locks
        // follow the runtime path used by API guests.
        let _ = command;
        let work_lock = lock_vm_file(&work_dir.join(".lock"), true)?;
        let disk_lock = lock_vm_file(&disk, false)?;
        let tap = self.tap.clone();
        let work_dir_for_command = work_dir.clone();
        let binary = self.stratovirt.clone();
        let firmware = self.firmware.clone();
        let windows_iso = self.windows_iso.clone();
        let virtio_iso = self.virtio_iso.clone();
        let disk_format = self.disk_format.into();
        let cpus = self.cpus;
        let memory_mib = self.memory_mib;
        let vnc_display = self.vnc_display;
        StratoVirtVm::spawn_plain(
            &work_dir,
            None,
            &work_dir,
            work_lock,
            disk_lock,
            move |qmp| {
                let mut command = build_windows_command(&WindowsCommandSpec {
                    binary: &binary,
                    firmware: &firmware,
                    variables: &work_dir_for_command.join("uefi-vars.raw"),
                    disk: &disk,
                    disk_format,
                    cpus,
                    memory_mib,
                    qmp_socket: qmp,
                    vnc_display,
                    tap: tap.as_deref(),
                    incoming: None,
                    volumes: &[],
                    windows_iso: windows_iso.as_deref(),
                    virtio_iso: virtio_iso.as_deref(),
                })?;
                if self.disable_seccomp {
                    command.arg("-disable-seccomp");
                }
                Ok(command)
            },
        )
        .await
    }
}

pub(crate) async fn wait_windows_readiness(
    envd: Option<&EnvdInstance>,
    config: &StratoVirtWindowsConfig,
    sandbox_id: SandboxId,
    interaction_ip: Ipv4Addr,
) -> Result<()> {
    let start = Instant::now();
    let port = crate::sandbox::stratovirt::WINDOWS_BOOTSTRAP_PORT;
    if let Some(envd) = envd {
        let mounts = config
            .common
            .extra_drives
            .iter()
            .enumerate()
            .map(|(index, drive)| {
                Ok(WindowsVolumeMount {
                    serial: volume_serial(index),
                    path: windows_volume_path(drive.mount_path())?,
                    read_only: drive.read_only(),
                })
            })
            .collect::<Result<Vec<_>>>()?;
        envd.init_windows(
            SocketAddrV4::new(interaction_ip, port),
            sandbox_id,
            config.common.env_vars.as_ref(),
            &mounts,
            VALIDITY_TIMEOUT,
        )
        .await?;
        debug!(sandbox_id = %sandbox_id, elapsed_ms = start.elapsed().as_millis() as u64, "Windows envd is ready");
        return Ok(());
    }
    timeout(VALIDITY_TIMEOUT, async {
        loop {
            let ready = timeout(Duration::from_secs(2), async {
                let mut stream = TcpStream::connect((interaction_ip, port)).await?;
                let mut reply = [0u8; b"agentenv-windows-ready\n".len()];
                stream.read_exact(&mut reply).await?;
                Ok::<_, std::io::Error>(reply == *b"agentenv-windows-ready\n")
            })
            .await;
            if matches!(ready, Ok(Ok(true))) {
                break;
            }
            sleep(Duration::from_millis(250)).await;
        }
    })
    .await
    .with_context(|| {
        format!("Windows readiness probe at {interaction_ip}:{port} did not respond")
    })?;
    debug!(sandbox_id = %sandbox_id, elapsed_ms = start.elapsed().as_millis() as u64, "Windows guest is ready");
    Ok(())
}

#[derive(Clone)]
pub struct WindowsSandboxBuildSpec {
    pub(crate) binary: PathBuf,
    pub(crate) template: crate::cfg::WindowsTemplateConfig,
    pub resources: SandboxResources,
    pub(crate) rootfs_virtual_size: u64,
    pub(crate) boot: Option<BootFiles>,
    pub(crate) snapshot:
        Option<crate::snapshot::SnapshotRecord<Arc<crate::snapshot::SnapshotHandle>>>,
}

impl WindowsSandboxBuildSpec {
    pub fn new(binary: PathBuf, mut template: crate::cfg::WindowsTemplateConfig) -> Result<Self> {
        ensure!(
            template.cpus > 0 && template.memory_mib > 0,
            "Windows template needs positive CPU and memory sizes"
        );
        if let Some(version) = template.envd_version.as_deref() {
            semver::Version::parse(version).context("invalid Windows envd version")?;
            ensure!(
                version != "0.0.0",
                "use an installed envd version for Windows templates"
            );
        }
        template.disk = canonical_file(&template.disk)?;
        template.firmware = canonical_file(&template.firmware)?;
        template.uefi_vars = canonical_file(&template.uefi_vars)?;
        let virtual_size = match template.disk_format {
            WindowsDiskFormat::Qcow2 => {
                use std::io::Read;
                let mut header = [0u8; 32];
                std::fs::File::open(&template.disk)?.read_exact(&mut header)?;
                ensure!(
                    &header[..4] == b"QFI\xfb",
                    "Windows template disk must be QCOW2"
                );
                ensure!(
                    header[8..20] == [0; 12],
                    "Windows template disk must be self-contained"
                );
                u64::from_be_bytes(header[24..32].try_into()?)
            }
            WindowsDiskFormat::Raw => std::fs::metadata(&template.disk)?.len(),
        };
        ensure!(virtual_size > 0, "Windows template disk is empty");
        if template.disk_format == WindowsDiskFormat::Raw {
            ensure!(
                virtual_size % 512 == 0,
                "Windows RAW template disk must be sector aligned"
            );
        }
        let resources = SandboxResources {
            cpu_count: template.cpus.into(),
            memory_mib: template.memory_mib,
            disk_size_mib: crate::types::bytes_to_mib_ceil(virtual_size),
        };
        Ok(Self {
            binary,
            template,
            resources,
            rootfs_virtual_size: virtual_size,
            boot: None,
            snapshot: None,
        })
    }

    pub fn envd_version(&self) -> Option<&str> {
        self.template.envd_version.as_deref()
    }

    pub fn snapshot(
        &self,
    ) -> Option<&crate::snapshot::SnapshotRecord<Arc<crate::snapshot::SnapshotHandle>>> {
        self.snapshot.as_ref()
    }

    pub fn restores_memory(&self) -> bool {
        self.boot.is_some()
    }

    pub fn from_snapshot(
        binary: PathBuf,
        snapshot: &crate::snapshot::SnapshotRecord<Arc<crate::snapshot::SnapshotHandle>>,
    ) -> Result<Self> {
        let manifest = snapshot.manifest.runtime_manifest();
        let windows = manifest
            .windows
            .as_ref()
            .context("snapshot has no Windows boot profile")?;
        let profile = windows.profile.clone();
        let resources = snapshot.config.resources;
        ensure!(
            resources.cpu_count > 0 && resources.memory_mib > 0,
            "Windows snapshot has invalid resources"
        );
        let firmware = canonical_file(&windows.firmware)?;
        ensure!(
            FileDigest::describe_blocking(&firmware)?.sha256 == profile.firmware.sha256,
            "Windows snapshot firmware digest differs from its boot profile"
        );
        let variables = canonical_file(&windows.variables)?;
        ensure!(
            FileDigest::describe_blocking(&variables)?.sha256 == profile.variables.sha256,
            "Windows snapshot variables digest differs from its boot profile"
        );
        let disk = canonical_file(&windows.disk.path)?;
        let envd_version = profile.envd_version.clone();
        let template = crate::cfg::WindowsTemplateConfig {
            disk_format: profile.disk.format,
            disk,
            firmware: windows.firmware.clone(),
            uefi_vars: windows.variables.clone(),
            cpus: resources
                .cpu_count
                .try_into()
                .context("Windows snapshot vCPU count exceeds limit")?,
            memory_mib: resources.memory_mib,
            envd_version: envd_version.clone(),
            image_versions: profile.image_versions.clone().unwrap_or_default(),
        };
        let boot = match profile.boot_kind {
            WindowsBootKind::Memory => Some(BootFiles {
                state: windows
                    .state
                    .clone()
                    .context("Windows snapshot is missing state path")?,
                memory: windows
                    .memory
                    .clone()
                    .context("Windows snapshot is missing memory path")?,
            }),
            WindowsBootKind::Cold => None,
        };
        Ok(Self {
            binary,
            template,
            resources,
            rootfs_virtual_size: manifest.rootfs.virtual_size,
            boot,
            snapshot: Some(snapshot.clone()),
        })
    }

    /// Build the committed template record inputs for `POST /templates/windows/import`.
    pub async fn import_runtime_manifest(
        &self,
    ) -> Result<(
        crate::snapshot::SnapshotConfig,
        crate::snapshot::SnapshotRuntimeManifest,
    )> {
        let global = ConfigManager::global_config();
        let firmware_digest = file_digest(&self.template.firmware).await?;
        let variables_digest = file_digest(&self.template.uefi_vars).await?;
        let disk_digest = file_digest(&self.template.disk).await?;
        let rootfs_layers = crate::layer::LayerChain::default();
        let disk_runtime = WindowsDiskRuntime {
            path: self.template.disk.clone(),
            format: self.template.disk_format,
        };
        let disk_profile = WindowsDisk {
            format: self.template.disk_format,
            file: Some(disk_digest),
        };
        let readiness = if self.template.envd_version.is_some() {
            WindowsReadiness::Envd
        } else {
            WindowsReadiness::Probe
        };
        let profile = WindowsSnapshot {
            format_version: 1,
            guest: "windows".into(),
            machine: "virt".into(),
            arch: "aarch64".into(),
            virtualization_mode: "kvm".into(),
            boot_kind: WindowsBootKind::Cold,
            readiness,
            envd_version: self.template.envd_version.clone(),
            control_plane_port: if readiness == WindowsReadiness::Envd {
                Some(global.tools.control_plane_port)
            } else {
                None
            },
            firmware: firmware_digest,
            variables: variables_digest,
            disk: disk_profile,
            volumes: Vec::new(),
            migration: None,
            image_versions: (!self.template.image_versions.windows_build.is_none()
                || !self.template.image_versions.virtio_drivers.is_none()
                || !self.template.image_versions.stratovirt.is_none())
            .then(|| self.template.image_versions.clone()),
        };
        let runtime_versions = crate::snapshot::SnapshotRuntimeVersions::new(
            String::new(),
            String::new(),
            self.template
                .envd_version
                .clone()
                .unwrap_or_else(|| "0.0.0".to_string()),
            String::new(),
        );
        let config = crate::snapshot::SnapshotConfig {
            source: crate::snapshot::SnapshotSource::Template,
            resources: self.resources,
            context: crate::snapshot::CommandContext::default().with_workdir(r"C:\workspace"),
            startup: None,
            runtime_versions,
            virtualization_mode: VirtualizationMode::Kvm,
            image_configs: Default::default(),
            volume_snapshots: Vec::new(),
            custom_extension_params: None,
        };
        let manifest = crate::snapshot::SnapshotRuntimeManifest {
            backend: STRATOVIRT_BACKEND.to_string(),
            stratovirt: None,
            windows: Some(crate::snapshot::WindowsRuntimeArtifacts {
                profile: profile.clone(),
                firmware: self.template.firmware.clone(),
                variables: self.template.uefi_vars.clone(),
                disk: disk_runtime,
                state: None,
                memory: None,
            }),
            vm_state_path: PathBuf::new(),
            memory: crate::snapshot::SnapshotImageArtifacts {
                image_config_path: PathBuf::new(),
                layers: crate::layer::LayerChain::default(),
                virtual_size: 0,
            },
            rootfs: crate::snapshot::SnapshotImageArtifacts {
                image_config_path: self.template.disk.clone(),
                layers: rootfs_layers,
                virtual_size: self.rootfs_virtual_size,
            },
            attached_drives: Vec::new(),
            volume_drive_slots: 0,
            physical_extra_drive_count: 0,
            memory_startup_pack: None,
        };
        crate::snapshot::stratovirt::validate_committed(
            &crate::snapshot::SnapshotManifest {
                backend: manifest.backend.clone(),
                stratovirt: None,
                windows: Some(profile),
                memory_virtual_size: 0,
                rootfs_virtual_size: manifest.rootfs.virtual_size,
                volume_drive_slots: 0,
                physical_extra_drive_count: 0,
                rootfs_layers: Vec::new(),
                attached_drives: Vec::new(),
                memory_layers: Vec::new(),
                disk_publications: Vec::new(),
                memory_startup: None,
            },
            &config,
        )?;
        Ok((config, manifest))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn vmm_stratovirt_windows_command_contract() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let files = [
            "kernel",
            "firmware.raw",
            "vars.raw",
            "disk.raw",
            "volume.raw",
        ]
        .into_iter()
        .map(|name| {
            let path = temp.path().join(name);
            fs::write(&path, b"x").unwrap();
            path
        })
        .collect::<Vec<_>>();
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&files[0], fs::Permissions::from_mode(0o755))?;
        }
        let volumes = vec![(files[4].clone(), false)];
        let args = windows_command_args(&WindowsCommandSpec {
            binary: &files[0],
            firmware: &files[1],
            variables: &files[2],
            disk: &files[3],
            disk_format: WindowsDiskFormat::Raw,
            cpus: 8,
            memory_mib: 8192,
            qmp_socket: "/tmp/qmp.sock",
            vnc_display: 20,
            tap: Some("tap0"),
            incoming: Some(temp.path()),
            volumes: &volumes,
            windows_iso: None,
            virtio_iso: None,
        })?;
        let joined = args.join(" ");
        assert!(joined.contains("-machine type=virt"));
        assert!(joined.contains("-cpu host,pmu=on"));
        assert!(joined.contains("if=pflash,unit=0,readonly=on"));
        assert!(joined.contains("if=pflash,unit=1,readonly=off"));
        assert!(joined.contains("id=disk,format=raw"));
        assert!(joined.contains("virtio-blk-pci,drive=disk,id=blk0,bus=pcie.0,addr=0x2"));
        assert!(joined.contains("-vnc 127.0.0.1:20"));
        assert!(joined.contains("virtio-net-pci,netdev=hostnet0,id=net0,bus=pcie.0,addr=0x6"));
        assert!(joined.contains("serial=aenv-volume-0"));
        assert!(joined.contains(
            "virtio-blk-pci,drive=volume0,id=volume0,serial=aenv-volume-0,bus=pcie.0,addr=0x10"
        ));
        assert!(joined.contains("-incoming file:"));
        assert!(!joined.contains("uffd_sock"));
        assert!(!joined.contains("memory=external"));
        assert_eq!(
            windows_volume_path(Path::new("/data/logs"))?,
            r"C:\AgentENV\volumes\data\logs"
        );
        assert!(windows_volume_path(Path::new("/data/nul")).is_err());
        assert!(windows_volume_path(Path::new("/COM1")).is_err());
        Ok(())
    }
}
