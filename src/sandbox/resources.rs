//! Host resources a running sandbox owns.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use tracing::{debug, warn};

use crate::cfg::ConfigManager;
use crate::sandbox::custom_extension::CustomExtensionHookGuard;
use crate::sandbox::network::SlotLease;
use crate::sandbox::ublk::{
    LocalStartupPrefetch, OverlaybdRuntimeHandle, PackRecordingWindow, SharedReadOnlyDevice,
    UblkCreateSpec, UblkDevice, UblkDeviceManager,
};

/// Every host resource acquired while starting a sandbox.
///
/// Store each handle here as soon as it is acquired: a later startup failure
/// is cleaned up by [`release`](Self::release) on `stop()`, or by `Drop`.
#[derive(Default)]
pub(crate) struct SandboxResources {
    pub(crate) network_slot: Option<SlotLease>,
    pub(crate) dhcp_child: Option<tokio::process::Child>,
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
    /// Pack-recording VMs get a dedicated, non-shared memory device: sharing
    /// one (or the block-device page cache behind it) would hide first-touch
    /// reads from the recorder.
    pub(crate) async fn create_pack_recording_mem_device(
        &mut self,
        image_config_path: &Path,
        vm_state_path: &Path,
    ) -> Result<PathBuf> {
        let global_config = ConfigManager::global_config();
        let device = UblkDeviceManager::global()
            .create_dedicated_mem_device(&UblkCreateSpec {
                image_config: image_config_path.to_path_buf(),
                global_config: global_config
                    .memory_snapshot
                    .overlaybd_global_config_path
                    .clone(),
                read_only_upper: false,
            })
            .await
            .context("create dedicated memory ublk device for pack recording")?;
        let device_path = device.device_path().to_path_buf();
        let device_id = device.dev_id();
        // Store the device BEFORE any fallible step below: `stop()` owns
        // its deletion, so an arming failure cannot leak the device.
        self.mem_dedicated_device = Some(device);

        // Arm the first-touch recorder BEFORE the snapshot loads so FC's
        // load-time reads and the guest's first faults are all recorded.
        let pack_config = &global_config.snapshot.memory_startup_pack;
        let output = vm_state_path
            .parent()
            .map(|dir| dir.join(crate::snapshot::MEMORY_STARTUP_TRACE_ARTIFACT))
            .context("pack recording requires a snapshot artifact dir")?;
        UblkDeviceManager::global()
            .start_pack_recording(
                device_id,
                &output,
                PackRecordingWindow {
                    max_pages: u32::try_from(
                        (pack_config.max_pack_bytes / overlaybd::startup_pack::PACK_PAGE_BYTES)
                            .min(u64::from(overlaybd::startup_pack::MAX_PACK_PAGES)),
                    )
                    .unwrap_or(overlaybd::startup_pack::MAX_PACK_PAGES),
                    min_window_ms: pack_config.record_min_window_ms,
                    quiet_ms: pack_config.record_quiet_ms,
                    max_window_ms: pack_config.record_max_window_ms,
                },
            )
            .await
            .context("arm startup pack recorder")?;
        Ok(device_path)
    }

    /// Create or reuse the shared memory device for this snapshot and start
    /// any configured startup-pack prefetch.
    pub(crate) async fn acquire_shared_mem_device(
        &mut self,
        image_config_path: &Path,
        virtual_size: u64,
        startup_pack: Option<&crate::snapshot::ResolvedStartupPack>,
        read_only_upper: bool,
        prefetch_timeout: Duration,
    ) -> Result<PathBuf> {
        let mem_global_config = ConfigManager::global_config()
            .memory_snapshot
            .overlaybd_global_config_path
            .clone();
        if let Some(pack) = startup_pack {
            match &pack.source {
                crate::snapshot::ResolvedStartupPackSource::OssUrl(_) => {
                    UblkDeviceManager::global()
                        .prefetch_startup_pack(image_config_path, &mem_global_config, pack)
                        .await;
                }
                crate::snapshot::ResolvedStartupPackSource::LocalPath(_) => {
                    // Local prefetch needs the actual shared memory device,
                    // acquired below. Warming lower files is insufficient.
                }
            }
        }
        let mem_device = UblkDeviceManager::global()
            .get_or_create_shared_mem(
                &UblkCreateSpec {
                    image_config: image_config_path.to_path_buf(),
                    global_config: mem_global_config.clone(),
                    read_only_upper,
                },
                virtual_size,
                self.source_snapshot.clone(),
            )
            .await
            .context("create or reuse shared memory ublk device for resume")?;
        let device_path = mem_device.device_path().to_path_buf();

        if let Some(pack) = startup_pack {
            if matches!(
                &pack.source,
                crate::snapshot::ResolvedStartupPackSource::LocalPath(_)
            ) {
                self.stop_startup_prefetch(prefetch_timeout).await;
                self.startup_prefetch_task =
                    Some(crate::sandbox::ublk::submit_local_startup_prefetch(
                        mem_device.clone(),
                        mem_global_config.clone(),
                        pack.clone(),
                    ));
            }
        }

        self.mem_ublk_device = Some(mem_device);
        Ok(device_path)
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
        if let Some(mut child) = self.dhcp_child.take() {
            if child.try_wait().ok().flatten().is_none() {
                let _ = child.kill().await;
                let _ = child.wait().await;
            }
        }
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
