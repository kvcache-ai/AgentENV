//! Host resources a running sandbox owns.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use tracing::{debug, warn};

use crate::cfg::ConfigManager;
use crate::sandbox::custom_extension::CustomExtensionHookGuard;
use crate::sandbox::network::SlotLease;
use crate::sandbox::ublk::{
    LocalStartupPrefetch, OverlaybdRuntimeHandle, SharedReadOnlyDevice, UblkCreateSpec, UblkDevice,
    UblkDeviceManager,
};
use crate::sandbox::SandboxCommonConfig;
use crate::types::SandboxId;

/// Every host resource acquired while starting a sandbox.
///
/// Store each handle here as soon as it is acquired: a later startup failure
/// is cleaned up by [`release`](Self::release) on `stop()`, or by `Drop`.
#[derive(Default)]
pub(crate) struct SandboxResources {
    pub(crate) network_slot: Option<SlotLease>,
    pub(crate) rootfs_runtime: Option<OverlaybdRuntimeHandle>,
    pub(crate) tools_ublk_device: Option<SharedReadOnlyDevice>,
    pub(crate) mem_ublk_device: Option<SharedReadOnlyDevice>,
    /// Dedicated, non-shared memory device used only by startup-pack
    /// recording VMs (`pack_recording = true`). Released with
    /// `UblkDeviceManager::delete_device`, never returned to the warm pool.
    pub(crate) mem_dedicated_device: Option<UblkDevice>,
    pub(crate) startup_prefetch_task: Option<LocalStartupPrefetch>,
    pub(crate) extra_drive_runtimes: Vec<OverlaybdRuntimeHandle>,
    /// Delivers the custom extension stop hook exactly once: `release()` calls
    /// [`CustomExtensionHookGuard::stop`], otherwise its own drop fires the
    /// best-effort notification. `None` when no start hook was delivered (or
    /// no extension is configured).
    pub(crate) custom_extension_hook_guard: Option<CustomExtensionHookGuard>,
    /// Declared last so resource handles drop before source files are unpinned.
    pub(crate) source_snapshot: Option<Arc<crate::snapshot::SnapshotHandle>>,
}

impl SandboxResources {
    /// Resolve the tools drive from its recorded or configured source, open the
    /// shared read-only device when it is published as an image, and retain the
    /// resolved source on `common` for pause and snapshot records.
    pub(crate) async fn prepare_tools_drive(
        &mut self,
        common: &mut SandboxCommonConfig,
        mode: crate::deps::ToolsDriveMode,
    ) -> Result<()> {
        if self.tools_ublk_device.is_some() {
            return Ok(());
        }
        let config = ConfigManager::global_config();
        let prepared = crate::sandbox::resolve_tools_image(
            config,
            &common.tools_drive_version,
            common.tools_drive_source.as_ref(),
            mode,
        )
        .await?;
        if let Some(source) = prepared.tools_drive_source {
            common.tools_drive_source = Some(source);
        }
        if let Some(image_config) = prepared.image_config_path {
            self.tools_ublk_device = Some(
                UblkDeviceManager::global()
                    .get_or_create_shared_tools(&UblkCreateSpec {
                        image_config,
                        global_config: config.ublk.overlaybd.global_config_path.clone(),
                        read_only_upper: false,
                    })
                    .await?,
            );
        }
        Ok(())
    }

    /// Symlink `link` to the tools drive: the shared device, or the legacy
    /// ext4 file of `common.tools_drive_version`.
    pub(crate) fn link_tools_drive(
        &self,
        common: &SandboxCommonConfig,
        link: &Path,
        sandbox_id: SandboxId,
    ) -> Result<()> {
        let tools_drive_path = match &self.tools_ublk_device {
            Some(device) => Ok(device.device_path().to_path_buf()),
            None => common.resolved_tools_drive_path(ConfigManager::global_config()),
        }
        .with_context(|| {
            format!(
                "resolve tools drive version '{}' for sandbox {sandbox_id}",
                common.tools_drive_version
            )
        })?;
        let tools_drive_path = std::fs::canonicalize(&tools_drive_path).with_context(|| {
            format!(
                "open tools drive version '{}' at {} for sandbox {sandbox_id}",
                common.tools_drive_version,
                tools_drive_path.display()
            )
        })?;
        std::os::unix::fs::symlink(&tools_drive_path, link).with_context(|| {
            format!(
                "link tools drive version '{}' from {} to {} for sandbox {sandbox_id}",
                common.tools_drive_version,
                tools_drive_path.display(),
                link.display()
            )
        })?;
        debug!(
            sandbox_id = %sandbox_id,
            tools_drive_version = %common.tools_drive_version,
            source = %tools_drive_path.display(),
            destination = %link.display(),
            "linked tools drive into sandbox work directory"
        );
        Ok(())
    }

    /// Ask the startup prefetch reader to stop before the VM is stopped.
    pub(crate) fn cancel_startup_prefetch(&self) {
        if let Some(task) = self.startup_prefetch_task.as_ref() {
            task.cancel();
        }
    }

    /// Wait for the startup prefetch reader to stop. A timed-out reader keeps
    /// its own device lease until background cleanup completes.
    pub(crate) async fn stop_startup_prefetch(&mut self, timeout: Duration) {
        if let Some(task) = self.startup_prefetch_task.take() {
            task.stop(timeout).await;
        }
    }

    /// Detach block devices and extension hooks that do not hold `mmap` VMAs or
    /// open file descriptors in the dying VMM process, while keeping
    /// `mem_ublk_device`, `mem_dedicated_device`, `network_slot`, and
    /// `source_snapshot` retained until `child.wait()` completes.
    pub(crate) async fn release_before_process_reap(
        &mut self,
        prefetch_timeout: Duration,
    ) -> Result<()> {
        // ublk devices go after VMM stop and before network cleanup.
        if let Some(runtime) = self.rootfs_runtime.as_ref() {
            UblkDeviceManager::global()
                .release_device(&runtime.device)
                .await?;
            self.rootfs_runtime.take();
        }

        // Release shared devices explicitly so a following resume for the same
        // image cannot race the detached Drop cleanup.
        if let Some(tools_device) = self.tools_ublk_device.take() {
            if let Err(error) = tools_device.release().await {
                warn!(error = %error, "failed to release shared tools device during stop");
            }
        }

        while let Some(runtime) = self.extra_drive_runtimes.last() {
            UblkDeviceManager::global()
                .release_device(&runtime.device)
                .await?;
            self.extra_drive_runtimes.pop();
        }

        // Invoke the stop hook before releasing network resources. Delivery
        // failures are logged inside the client and never fail stop().
        if let Some(guard) = self.custom_extension_hook_guard.take() {
            guard.stop().await;
        }

        // Stop the startup prefetch reader before inspecting `mem_ublk_device`
        // ownership so its cloned lease does not mask sole ownership.
        self.stop_startup_prefetch(prefetch_timeout).await;
        if let Some(mem_device) = self.mem_ublk_device.as_ref() {
            mem_device.fence_if_sole_owner();
        }
        Ok(())
    }

    /// Release everything after the VMM process has stopped.
    ///
    /// Keep each owned device and source snapshot until its release succeeds.
    /// A failure leaves the remaining handles available to the teardown owner.
    pub(crate) async fn release(&mut self, prefetch_timeout: Duration) -> Result<()> {
        // Dedicated pack-recording memory device: delete, never pool-release.
        // Do it before the shared memory device is fenced, so a failure here
        // does not leave that device key fenced.
        if let Some(device) = self.mem_dedicated_device.as_ref() {
            UblkDeviceManager::global().delete_device(device).await?;
            self.mem_dedicated_device.take();
        }
        self.release_before_process_reap(prefetch_timeout).await?;

        let mut network_error = None;
        if let Some(lease) = self.network_slot.take() {
            let idx = lease.idx;
            match lease.release().context("Failed to release network slot") {
                Ok(()) => debug!(slot = idx, "network slot released"),
                Err(error) => network_error = Some(error),
            }
        }

        if let Some(mem_device) = self.mem_ublk_device.take() {
            if let Err(error) = mem_device.release().await {
                warn!(%error, "failed to release shared memory ublk device during stop");
            }
        }
        self.source_snapshot.take();
        if let Some(error) = network_error {
            warn!(%error, "failed to release network slot after stopping sandbox");
        }
        Ok(())
    }
}

/// Handles cases where `release()` wasn't reached (panic, early return, etc.).
///
/// For ublk, devices are managed by the daemon process, so we don't need to
/// kill any server process. The device ID is NOT recycled on abnormal drop
/// since proper delete (via the daemon) was not performed.
impl Drop for SandboxResources {
    fn drop(&mut self) {
        // Fire the best-effort stop notification (fire-and-forget, never
        // blocking drop) before releasing resources.
        self.custom_extension_hook_guard.take();
        // In daemon mode, ublk devices survive sandbox drop. The daemon will
        // clean them up on its own shutdown, or they can be explicitly deleted
        // via the orchestrator's stop() path.
        self.rootfs_runtime.take();
        self.mem_ublk_device.take();
        self.tools_ublk_device.take();
        // In daemon mode, extra-drive devices survive sandbox drop. They are
        // explicitly deleted on the stop() path and otherwise cleaned up when
        // the daemon shuts down.
        self.extra_drive_runtimes.clear();
        // Dropping the lease returns the slot to the network manager.
        self.network_slot.take();
    }
}
