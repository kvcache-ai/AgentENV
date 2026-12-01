//! Committed snapshots of a running QEMU sandbox and launches from them.
//! The capture mirrors Firecracker's: a state-only `vm-state.mig`, the dirty
//! RAM as a memory layer, and the sealed rootfs upper, with the guest resumed
//! afterwards.
use overlaybd::config::OverlaybdCompactOutput;

use super::pause::VM_STATE_FILE_NAME;
use super::*;
use crate::sandbox::firecracker::{capture_memory_snapshot, MemoryCaptureMode};
use crate::sandbox::overlaybd_snapshot::capture_disk_snapshot;
use crate::snapshot::SnapshotRecord;
use crate::snapshot::{create_snapshot_dir, finish_snapshot};

impl QemuSandbox {
    /// Create a sandbox handle that boots from a resolved runnable committed
    /// snapshot. Call `start` to boot it.
    pub(crate) fn from_snapshot(
        snapshot: &SnapshotRecord<Arc<SnapshotHandle>>,
        launch_config: &SandboxLaunchConfig,
        storage_root: &Path,
    ) -> Result<Self> {
        let config = QemuSnapshotConfig::for_launch(snapshot, launch_config)?;
        let guest_os = config.guest_os;
        let mut sandbox = Self::build(
            launch_config.sandbox_id,
            LaunchMode::Snapshot(config),
            storage_root,
        )?;
        sandbox.guest_os = guest_os;
        sandbox.resources.source_snapshot = Some(snapshot.manifest.clone());
        Ok(sandbox)
    }

    /// Capture a committed snapshot. The guest is left stopped; the caller
    /// resumes it.
    pub(super) async fn capture_snapshot(
        &mut self,
        snapshot_id: SnapshotId,
        placement: SnapshotPlacement,
    ) -> SandboxCaptureResult<Arc<SnapshotHandle>> {
        if !self.launch.common().extra_drives.is_empty() {
            return Err(SandboxCaptureError::recoverable(anyhow::anyhow!(
                "QEMU snapshots do not support attached drives yet"
            )));
        }
        let directory = Arc::new(create_snapshot_dir(&snapshot_id).await?);
        // `stop` drains and flushes block I/O before returning.
        qmp::execute(&self.socket(), "stop").await?;
        let capture = async {
            let mut manifest = self.write_snapshot(directory.path(), placement).await?;
            let source = self.resources.source_snapshot.clone();
            let work_dir = Arc::clone(&self.work_dir);
            let capture_directory = Arc::clone(&directory);
            tokio::task::spawn_blocking(move || {
                let _source = (source, work_dir);
                finish_snapshot(&mut manifest, capture_directory.path())?;
                Ok::<_, anyhow::Error>(Arc::new(SnapshotHandle::new(
                    snapshot_id,
                    manifest,
                    capture_directory,
                )))
            })
            .await
            .context("finish snapshot task failed")?
        }
        .await;
        match capture {
            Ok(snapshot) => Ok(snapshot),
            Err(error) => Err(self.recover_capture_error(error).await),
        }
    }

    async fn write_snapshot(
        &mut self,
        snapshot_dir: &Path,
        placement: SnapshotPlacement,
    ) -> Result<SnapshotRuntimeManifest> {
        let vm_state_path = snapshot_dir.join(VM_STATE_FILE_NAME);
        let (pid, dirty, _) = self.capture_state_and_dirty_memory(&vm_state_path).await?;
        let source = self
            .resources
            .mem_ublk_device
            .as_ref()
            .map(crate::sandbox::ublk::SharedReadOnlyDevice::opened_image_config_path);
        let config = ConfigManager::global_config();
        let publish_compression = config.effective_snapshot_publish_compression();
        let mode = MemoryCaptureMode::for_snapshot(placement, &publish_compression);
        let memory_encoding = OverlaybdCompactOutput::from(&publish_compression);
        let compute_disk_digest = mode == MemoryCaptureMode::Distributed
            && matches!(memory_encoding, OverlaybdCompactOutput::Raw);
        let memory = capture_memory_snapshot(
            pid,
            &dirty,
            source,
            snapshot_dir,
            &config.memory_snapshot.overlaybd_global_config_path,
            memory_encoding,
            &mut self.memory_upper_needs_sealing,
            mode,
            canonicalized_runtime_owned_roots(),
            &mut self.memory_layers,
        )
        .await?;
        // Sealing the rootfs upper is the step a pause skips.
        let rootfs = capture_disk_snapshot(
            self.resources
                .rootfs_runtime
                .as_mut()
                .context("snapshot rootfs device")?,
            &snapshot_dir.join("rootfs"),
            "rootfs",
            canonicalized_runtime_owned_roots(),
            compute_disk_digest,
        )
        .await
        .context("snapshot overlaybd runtime state to persistent dir")?;
        Ok(SnapshotRuntimeManifest {
            backend: QEMU_BACKEND.to_string(),
            vm_state_path,
            memory,
            rootfs,
            attached_drives: Vec::new(),
            volume_drive_slots: 0,
            physical_extra_drive_count: 0,
            memory_startup_pack: None,
            // TODO: Extract boot_args and guest_os out of qemu.
            qemu: Some(crate::snapshot::SnapshotQemuMachine {
                boot_args: self.launch.boot_args().map(str::to_owned),
                guest_os: self.guest_os,
            }),
        })
    }

    pub(super) async fn recover_capture_error(&self, error: anyhow::Error) -> SandboxCaptureError {
        let capture_error = SandboxCaptureError::from(error);
        if capture_error.is_terminal() {
            return capture_error;
        }
        match qmp::execute(&self.socket(), "cont").await {
            Ok(_) => capture_error,
            Err(resume_error) => SandboxCaptureError::terminal(anyhow::anyhow!(
                "capture failed: {capture_error}; resume failed: {resume_error:#}"
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::snapshot::{SnapshotManifest, SnapshotQemuMachine, SnapshotRecord};

    fn qemu_snapshot(machine: Option<SnapshotQemuMachine>) -> SnapshotRecord<Arc<SnapshotHandle>> {
        let mut record = SnapshotRecord::mock_ready(SnapshotManifest::mock());
        record.config.resources.cpu_count = 3;
        let mut runnable = SnapshotHandle::record_from_test_manifest(record, &[]);
        let mut manifest = runnable.manifest.runtime_manifest().clone();
        manifest.backend = QEMU_BACKEND.into();
        manifest.qemu = machine;
        runnable.manifest = Arc::new(SnapshotHandle::new(runnable.id.clone(), manifest, ()));
        runnable
    }

    #[test]
    fn launch_restores_captured_machine_on_local_kernel() -> Result<()> {
        let snapshot = qemu_snapshot(Some(SnapshotQemuMachine {
            boot_args: Some("console=ttyS0".into()),
            guest_os: GuestOs::Windows,
        }));
        let mut launch = SandboxLaunchConfig::new(SandboxId::new(), snapshot.id.to_string());
        launch.network = Some(Default::default());

        let config = QemuSnapshotConfig::for_launch(&snapshot, &launch)?;

        assert_eq!(config.boot_args.as_deref(), Some("console=ttyS0"));
        assert_eq!(config.guest_os, GuestOs::Windows);
        assert_eq!(config.vcpu_count, 3);
        assert_eq!(
            config.kernel_image,
            ConfigManager::global_config().resolved_qemu_kernel_image_path()
        );
        assert_eq!(config.uefi_vars_path, None);
        assert_eq!(config.common.network_policy, launch.network);
        assert_eq!(
            config.common.mmds_metadata.as_ref().unwrap().sandbox_id,
            launch.sandbox_id.to_string()
        );
        Ok(())
    }

    #[test]
    fn launch_requires_matching_backend_and_machine() {
        let snapshot = qemu_snapshot(None);
        let launch = SandboxLaunchConfig::new(SandboxId::new(), snapshot.id.to_string());
        assert!(QemuSnapshotConfig::for_launch(&snapshot, &launch)
            .unwrap_err()
            .to_string()
            .contains("does not record its machine"));

        let snapshot = qemu_snapshot(Some(SnapshotQemuMachine {
            boot_args: None,
            guest_os: GuestOs::Linux,
        }));
        assert!(
            crate::sandbox::FirecrackerSnapshotConfig::from_runnable_snapshot(&snapshot)
                .unwrap_err()
                .to_string()
                .contains("captured by the qemu backend")
        );
        assert_eq!(
            crate::sandbox::SandboxBackendKind::of_snapshot(&snapshot),
            crate::sandbox::SandboxBackendKind::Qemu
        );
    }
}
