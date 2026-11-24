//! Durable pause/resume (issue #520). Requires the AgentENV QEMU patch:
//! `migrate` writes CPU/device state only, `dirty-memory-ranges` reports guest
//! RAM written since boot or `restore`, and `restore` loads the state into a
//! VM whose RAM privately maps the memory image.
//!
//! Pause writes the dirty pages into the sandbox's sparse memory upper, as
//! Firecracker does, and flushes the rootfs upper so both reopen in place.
//! Resume maps the memory image through a shared read-only ublk device, so
//! guest RAM is faulted in on demand.
use super::*;
use crate::layer::LayerChain;

pub(crate) const QEMU_BACKEND: &str = "qemu";
const VM_STATE_FILE_NAME: &str = "vm-state.mig";
pub(super) const UEFI_VARS_FILE_NAME: &str = "uefi-vars.fd";
/// QEMU object id of the file-backed guest RAM on resume.
const MEMORY_BACKEND_ID: &str = "mem";

#[derive(Clone, Debug)]
pub(crate) struct QemuPausedState {
    snapshot_config: QemuSnapshotConfig,
}

impl QemuPausedState {
    pub(crate) fn new(snapshot_config: QemuSnapshotConfig) -> Self {
        Self { snapshot_config }
    }

    /// The encoded state carries a `backend` tag so the factory can tell it
    /// apart from a Firecracker paused state.
    pub(crate) fn is_qemu_state(state: &serde_json::Value) -> bool {
        state.get("backend").and_then(serde_json::Value::as_str) == Some(QEMU_BACKEND)
    }

    pub(crate) fn decode(state: serde_json::Value) -> Result<Self> {
        ensure!(Self::is_qemu_state(&state), "not a QEMU paused state");
        let snapshot_config: QemuSnapshotConfig =
            serde_json::from_value(state).context("deserialize QEMU paused state")?;
        snapshot_config
            .validate_persisted()
            .context("validate QEMU paused state artifacts")?;
        Ok(Self::new(snapshot_config))
    }

    pub(crate) fn snapshot_config(&self) -> &QemuSnapshotConfig {
        &self.snapshot_config
    }
}

impl PausedSandboxState for QemuPausedState {
    fn control_plane_port(&self) -> Option<u16> {
        let port = self.snapshot_config.common.control_plane_port;
        (port != 0).then_some(port)
    }

    fn encode(&self) -> Result<serde_json::Value> {
        let mut state =
            serde_json::to_value(&self.snapshot_config).context("serialize QEMU paused state")?;
        state
            .as_object_mut()
            .context("QEMU paused state is not an object")?
            .insert("backend".into(), QEMU_BACKEND.into());
        Ok(state)
    }

    fn runtime_artifacts(&self) -> RuntimeArtifactSet {
        RuntimeArtifactSet::from_overlaybd_image_configs(
            self.snapshot_config
                .common
                .rootfs_image_config
                .iter()
                .map(|rootfs| rootfs.image_config_path.clone())
                .collect(),
        )
    }
}

impl QemuSandbox {
    pub(crate) fn from_paused_state(
        state: &QemuPausedState,
        id: SandboxId,
        envd_access_token: Option<EnvdAccessToken>,
        storage_root: &Path,
    ) -> Result<Self> {
        let mut snapshot = state.snapshot_config().clone();
        snapshot.common.envd_access_token = envd_access_token;
        let metadata = snapshot
            .common
            .mmds_metadata
            .get_or_insert_with(|| crate::sandbox::firecracker::MmdsMetadata::new(id, "unknown"));
        metadata.sandbox_id = id.to_string();
        metadata.set_access_token(snapshot.common.envd_access_token.as_ref());
        let guest_os = snapshot.guest_os;
        let mut sandbox = Self::build(id, LaunchMode::Paused(snapshot), storage_root)?;
        sandbox.guest_os = guest_os;
        Ok(sandbox)
    }

    /// Stop the guest, write the state-only `vm-state.mig`, save dirty RAM, then
    /// flush the rootfs upper so it can be reopened in place. The VM is left
    /// stopped; the orchestrator calls `stop` afterwards.
    pub(super) async fn pause_to_storage(&mut self) -> Result<QemuSnapshotConfig> {
        ensure!(
            self.launch.common().extra_drives.is_empty(),
            "QEMU pause does not support attached drives yet"
        );
        ensure!(self.process.is_some(), "QEMU is not running");
        let root = &self.storage_root;
        let vm_state = root.join(VM_STATE_FILE_NAME);
        // Its pause record was consumed before this VM could run again.
        match tokio::fs::remove_file(&vm_state).await {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        // `stop` drains and flushes block I/O before returning.
        qmp::execute(&self.socket(), "stop").await?;
        qmp::execute_with_args(
            &self.socket(),
            "migrate",
            Some(serde_json::json!({"uri": format!("file:{}", vm_state.display())})),
        )
        .await?;
        self.wait_migration("migration").await?;
        let (mem_overlaybd_config, mem_virtual_size) = self.save_memory().await?;

        // QEMU wrote UEFI variables straight to this file; `stop` flushed it.
        let uefi_vars_path =
            (self.guest_os == GuestOs::Windows).then(|| root.join(UEFI_VARS_FILE_NAME));

        let runtime = self
            .resources
            .rootfs_runtime
            .as_ref()
            .context("QEMU pause requires an OverlayBD rootfs runtime")?;
        UblkDeviceManager::global()
            .flush_for_checkpoint(&runtime.device)
            .await
            .context("flush QEMU rootfs")?;
        let mut common = self.launch.common().clone();
        let source = common
            .rootfs_image_config
            .as_mut()
            .context("QEMU rootfs image config missing")?;
        source.image_config_path = runtime.image_config_path.clone();
        source.layers = Some(runtime.layers.clone());
        common.rootfs_virtual_size = Some(runtime.actual_virtual_size);

        Ok(QemuSnapshotConfig {
            common,
            vm_state_path: vm_state,
            mem_overlaybd_config,
            mem_virtual_size,
            kernel_image: self.launch.kernel_image().to_owned(),
            boot_args: self.launch.boot_args().map(str::to_owned),
            vcpu_count: self.launch.vcpu_count(),
            uefi_vars_path,
            guest_os: self.guest_os,
        })
    }

    /// Write the RAM dirtied since boot (or since the restore this VM came
    /// from) into the sandbox's sparse memory upper.
    async fn save_memory(&self) -> Result<(OverlaybdConfig, u64)> {
        let pid = self
            .process
            .as_ref()
            .and_then(Child::id)
            .context("QEMU pid unavailable")?;
        let dirty: firecracker_client::models::DirtyMemoryRanges = serde_json::from_value(
            qmp::execute(&self.socket(), "dirty-memory-ranges")
                .await
                .context("query dirty memory ranges; QEMU needs the AgentENV patch")?,
        )
        .context("decode dirty memory ranges")?;
        let memory_size = u64::try_from(dirty.memory_size).context("QEMU memory size")?;
        ensure!(
            memory_size == u64::from(self.launch.mem_size_mib()) << 20,
            "QEMU reported {memory_size} bytes of guest RAM, expected {} MiB",
            self.launch.mem_size_mib()
        );
        // QEMU sandboxes never boot from a snapshot, so there are no lowers.
        let memory = crate::sandbox::firecracker::save_paused_memory(
            nix::unistd::Pid::from_raw(pid as i32),
            &dirty,
            None,
            &self.storage_root,
            &ConfigManager::global_config()
                .memory_snapshot
                .overlaybd_global_config_path,
            &[],
            &mut LayerChain::default(),
        )
        .await?;
        Ok((memory, memory_size))
    }

    /// On resume, open the memory image as a shared read-only ublk device.
    /// Returns the device path and guest RAM size for [`add_memory_backend`].
    pub(super) async fn attach_memory(&mut self) -> Result<Option<(PathBuf, u64)>> {
        let Some(snapshot) = self.launch.snapshot() else {
            return Ok(None);
        };
        let device = UblkDeviceManager::global()
            .get_or_create_shared_mem(
                &UblkCreateSpec {
                    image_config: snapshot.mem_overlaybd_config.image_config_path.clone(),
                    global_config: ConfigManager::global_config()
                        .memory_snapshot
                        .overlaybd_global_config_path
                        .clone(),
                    read_only_upper: true,
                },
                snapshot.mem_virtual_size,
                None,
            )
            .await
            .context("create shared memory ublk device for QEMU resume")?;
        let attached = (device.device_path().to_owned(), snapshot.mem_virtual_size);
        self.resources.mem_ublk_device = Some(device);
        Ok(Some(attached))
    }

    /// Load the state-only `vm-state.mig` into a QEMU started with `-S` and
    /// [`add_memory_backend`]. The guest stays stopped; callers issue `cont`.
    pub(super) async fn load_vm_state(&self) -> Result<()> {
        let Some(snapshot) = self.launch.snapshot() else {
            return Ok(());
        };
        qmp::execute_with_args(
            &self.socket(),
            "restore",
            Some(serde_json::json!({"vm-state": snapshot.vm_state_path})),
        )
        .await
        .context("restore QEMU state; QEMU needs the AgentENV patch")?;
        Ok(())
    }

    async fn wait_migration(&self, operation: &str) -> Result<()> {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(300);
        loop {
            let status = qmp::execute(&self.socket(), "query-migrate").await?;
            match status.get("status").and_then(serde_json::Value::as_str) {
                Some("completed") => return Ok(()),
                Some("failed" | "cancelled") => bail!(
                    "QEMU {operation} failed: {}",
                    status
                        .get("error-desc")
                        .and_then(serde_json::Value::as_str)
                        .unwrap_or("unknown error")
                ),
                _ => {}
            }
            ensure!(
                tokio::time::Instant::now() < deadline,
                "QEMU {operation} timed out"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
}

/// Map the memory image as private guest RAM: `share=off` keeps guest
/// writes copy-on-write and `readonly=on` opens the device read-only.
pub(super) fn add_memory_backend(args: &mut Vec<String>, device: &Path, size: u64) -> Result<()> {
    let machine = args
        .iter()
        .position(|arg| arg == "-machine")
        .context("QEMU arguments have no -machine")?
        + 1;
    args[machine] = format!("{},memory-backend={MEMORY_BACKEND_ID}", args[machine]);
    args.extend([
        "-object".into(),
        format!(
            "memory-backend-file,id={MEMORY_BACKEND_ID},size={size},mem-path={},share=off,readonly=on,rom=off",
            device.display()
        ),
    ]);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resume_maps_memory_image_as_private_ram() -> Result<()> {
        let mut args = vec!["-machine".into(), "q35".into(), "-m".into(), "1024".into()];
        add_memory_backend(&mut args, Path::new("/dev/ublkb7"), 1 << 30)?;
        assert_eq!(args[1], "q35,memory-backend=mem");
        assert_eq!(args[4], "-object");
        assert_eq!(
            args[5],
            "memory-backend-file,id=mem,size=1073741824,mem-path=/dev/ublkb7,share=off,readonly=on,rom=off"
        );
        assert!(add_memory_backend(&mut vec![], Path::new("/dev/x"), 1).is_err());
        Ok(())
    }

    #[test]
    fn paused_state_round_trips_and_requires_artifacts() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let rootfs = dir.path().join("image.json");
        let vm_state = dir.path().join(VM_STATE_FILE_NAME);
        let memory = dir.path().join("mem_image.json");
        fs::write(&rootfs, b"{}")?;
        fs::write(&memory, b"{}")?;
        let mut common = FirecrackerSandboxConfig::new(
            "unused".into(),
            "/kernel".into(),
            "test".into(),
            rootfs.clone(),
        )
        .common;
        common.rootfs_virtual_size = Some(1 << 30);
        let state = QemuPausedState::new(QemuSnapshotConfig {
            common,
            vm_state_path: vm_state.clone(),
            mem_overlaybd_config: OverlaybdConfig {
                image_config_path: memory,
                read_only: true,
                runtime_upper_mode: overlaybd::config::UpperMode::Sparse,
                layers: None,
            },
            mem_virtual_size: 1 << 30,
            kernel_image: "/kernel".into(),
            boot_args: None,
            vcpu_count: 2,
            uefi_vars_path: None,
            guest_os: GuestOs::Linux,
        });
        let encoded = state.encode()?;
        assert!(QemuPausedState::is_qemu_state(&encoded));
        assert!(!QemuPausedState::is_qemu_state(
            &serde_json::json!({"common": {}})
        ));
        assert!(QemuPausedState::decode(encoded.clone()).is_err());
        fs::write(&vm_state, b"")?;
        let decoded = QemuPausedState::decode(encoded)?;
        assert_eq!(
            decoded.runtime_artifacts(),
            RuntimeArtifactSet::from_overlaybd_image_configs(vec![rootfs])
        );
        Ok(())
    }
}
