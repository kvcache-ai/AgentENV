//! Kernel block-device frontends for daemon-managed OverlayBD targets.

use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result};
use overlaybd::image_file::ImageFile;
use serde::Deserialize;
use storage_util::{fatal_exit, io_ring::IoRingHandle};
use uvm_nbd::kernel::NbdDevice;
use uvm_ublk::{
    delete_dev, wait_for_block_dev, wait_for_ublk_dev, OverlaybdTarget, UVMUblkCtrlBuilder,
    UVMUblkDev, UVMUblkDevBuilder, UVMUblkTarget,
};

/// How new ublk devices are created. NBD creation ignores these ublk-only
/// options.
#[derive(Clone, Copy, Debug)]
pub(crate) struct NewDeviceOptions {
    /// Create devices with ublk user recovery so they survive daemon restarts.
    pub(crate) user_recovery: bool,
    /// Owner tag recorded on the device, used to recognize this instance's
    /// devices during recovery and orphan sweeps.
    pub(crate) owner_tag: u64,
    /// Queue depth per ublk queue.
    pub(crate) queue_depth: u16,
}

impl Default for NewDeviceOptions {
    fn default() -> Self {
        Self {
            user_recovery: false,
            owner_tag: 0,
            queue_depth: 16,
        }
    }
}

impl NewDeviceOptions {
    fn ctrl_builder(self) -> UVMUblkCtrlBuilder<'static> {
        UVMUblkCtrlBuilder::new()
            .name("overlaybd-blk")
            .depth(self.queue_depth)
            .user_recovery(self.user_recovery)
            .owner_tag(self.owner_tag)
    }
}

/// Kernel interface selected for exposing OverlayBD images.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, clap::ValueEnum)]
#[serde(rename_all = "lowercase")]
pub enum DeviceBackendKind {
    /// `/dev/ublkbN` devices (Linux 6.0+ with `ublk_drv`).
    Ublk,
    /// `/dev/nbdN` devices for hosts without ublk.
    Nbd,
}

impl DeviceBackendKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Ublk => "ublk",
            Self::Nbd => "nbd",
        }
    }
}

/// Runtime handle of the selected kernel interface.
#[derive(Clone)]
pub enum DeviceBackend {
    /// ublk devices driven through the shared ublk control io_uring.
    Ublk {
        ctrl_ring: IoRingHandle<io_uring::squeue::Entry128>,
    },
    /// NBD devices configured through generic netlink.
    Nbd,
}

impl DeviceBackend {
    /// Feature flags reported through `GetFeatures` (ublk `UBLK_F_*`).
    /// NBD reports none, so the warm pool reuses only same-size devices.
    pub(crate) async fn detect_features(&self) -> Result<u64> {
        match self {
            Self::Ublk { ctrl_ring } => detect_ublk_features(ctrl_ring).await,
            Self::Nbd => Ok(0),
        }
    }

    /// Create a started, accessible device serving `image`.
    pub(crate) async fn create(
        &self,
        image_config: &Path,
        image: &Arc<ImageFile>,
        new_device: NewDeviceOptions,
    ) -> Result<BlockDevice> {
        let discard_supported = !image.is_read_only().await;
        let target = OverlaybdTarget::from_opened_image(
            image_config.to_path_buf(),
            Arc::clone(image),
            discard_supported,
        )
        .context("create overlaybd target")?;

        match self {
            Self::Ublk { ctrl_ring } => {
                let dev = create_ublk_device(ctrl_ring, target, new_device).await?;
                Ok(BlockDevice::Ublk {
                    dev: Box::new(dev),
                    ctrl_ring: ctrl_ring.clone(),
                })
            }
            Self::Nbd => create_nbd_device(target).await.map(BlockDevice::Nbd),
        }
    }
}

impl DeviceBackend {
    /// The ublk control ring, when this backend is ublk. Device recovery,
    /// ownership checks, and orphan sweeps are ublk-only: NBD devices have no
    /// user-recovery handoff across daemon restarts.
    pub(crate) fn ublk_ctrl_ring(&self) -> Option<IoRingHandle<io_uring::squeue::Entry128>> {
        match self {
            Self::Ublk { ctrl_ring } => Some(ctrl_ring.clone()),
            Self::Nbd => None,
        }
    }
}

/// A started kernel block device serving an [`OverlaybdTarget`].
pub(crate) enum BlockDevice {
    Ublk {
        dev: Box<UVMUblkDev<OverlaybdTarget>>,
        ctrl_ring: IoRingHandle<io_uring::squeue::Entry128>,
    },
    Nbd(NbdDevice<OverlaybdTarget>),
}

impl BlockDevice {
    pub(crate) fn dev_id(&self) -> u32 {
        match self {
            Self::Ublk { dev, .. } => dev.dev_id(),
            Self::Nbd(dev) => dev.index(),
        }
    }

    pub(crate) fn device_path(&self) -> PathBuf {
        match self {
            Self::Ublk { dev, .. } => dev.device_path(),
            Self::Nbd(dev) => dev.device_path(),
        }
    }

    pub(crate) fn target(&self) -> &Arc<OverlaybdTarget> {
        match self {
            Self::Ublk { dev, .. } => dev.target(),
            Self::Nbd(dev) => dev.export(),
        }
    }

    /// Stop the device and remove it from the kernel.
    pub(crate) async fn delete(self) -> Result<()> {
        match self {
            Self::Ublk { mut dev, ctrl_ring } => {
                let dev_id = dev.dev_id();
                quiesce_ublk_device(&mut *dev).await;
                // The device holds an open fd to the ublk char dev. Drop it
                // before DEL_DEV, or the command blocks.
                drop(dev);
                delete_dev(ctrl_ring, dev_id).await
            }
            Self::Nbd(dev) => {
                let index = dev.index();
                dev.disconnect()
                    .await
                    .with_context(|| format!("disconnect nbd device {index}"))
            }
        }
    }

    /// Resize the kernel device. Only valid when [`DeviceBackend::detect_features`]
    /// reported `UBLK_F_UPDATE_SIZE`; the returned future does not borrow `self`.
    pub(crate) fn update_size(
        &self,
        new_sectors: u64,
    ) -> Result<impl Future<Output = Result<()>> + Send + 'static> {
        match self {
            Self::Ublk { dev, .. } => Ok(dev.ctrl.update_size(new_sectors)),
            Self::Nbd(_) => anyhow::bail!("nbd devices cannot be resized"),
        }
    }
}

async fn create_ublk_device(
    ctrl_ring: &IoRingHandle<io_uring::squeue::Entry128>,
    target: OverlaybdTarget,
    new_device: NewDeviceOptions,
) -> Result<UVMUblkDev<OverlaybdTarget>> {
    let ctrl = new_device
        .ctrl_builder()
        .build(ctrl_ring.clone())
        .context("build ublk ctrl")?;

    let mut dev = UVMUblkDevBuilder::new(ctrl)
        .set_target(target)
        .build()
        .await
        .context("build ublk dev")?;

    let dev_id = dev.dev_id();
    if let Err(err) = dev.start().await.context("start ublk dev") {
        cleanup_failed_ublk_start(ctrl_ring.clone(), dev).await;
        return Err(err);
    }
    let ready = tokio::task::spawn_blocking(move || wait_for_ublk_dev(dev_id))
        .await
        .context("join wait for ublk device")
        .and_then(|ready| ready.context("wait for ublk device"));
    if let Err(err) = ready {
        cleanup_failed_ublk_start(ctrl_ring.clone(), dev).await;
        return Err(err);
    }

    tracing::debug!(dev_id, path = %dev.device_path().display(), "created new ublk device");
    Ok(dev)
}

async fn create_nbd_device(target: OverlaybdTarget) -> Result<NbdDevice<OverlaybdTarget>> {
    let dev = NbdDevice::connect(Arc::new(target))
        .await
        .context("connect nbd device")?;
    let device_path = dev.device_path();
    let ready = tokio::task::spawn_blocking(move || wait_for_block_dev(&device_path))
        .await
        .context("join nbd device wait")
        .and_then(|ready| ready.context("wait for nbd device"));
    if let Err(err) = ready {
        let index = dev.index();
        if let Err(cleanup_err) = dev.disconnect().await {
            tracing::warn!(index, error = %cleanup_err, "failed to disconnect nbd device after startup failure");
        }
        return Err(err);
    }
    tracing::debug!(index = dev.index(), path = %dev.device_path().display(), "created new nbd device");
    Ok(dev)
}

async fn quiesce_ublk_device<T: UVMUblkTarget>(dev: &mut UVMUblkDev<T>) {
    let dev_id = dev.dev_id();

    if let Err(err) = dev.ctrl.stop_dev().await {
        fatal_exit(&format!("stop ublk device {dev_id}: {err:#}"));
    }

    dev.wait_for_bg_tasks().await;
}

pub(crate) async fn cleanup_failed_ublk_start<T: UVMUblkTarget>(
    ctrl_ring: IoRingHandle<io_uring::squeue::Entry128>,
    mut dev: UVMUblkDev<T>,
) {
    let dev_id = dev.dev_id();

    match dev.ctrl.stop_dev().await {
        Ok(()) => {}
        Err(err)
            if matches!(
                err.root_cause()
                    .downcast_ref::<std::io::Error>()
                    .and_then(|err| err.raw_os_error()),
                Some(libc::ENODEV)
            ) =>
        {
            tracing::info!(dev_id, "ublk device disappeared before startup cleanup");
            drop(dev);
            return;
        }
        Err(err) => {
            fatal_exit(&format!(
                "stop ublk {dev_id} after startup failure: {err:#}"
            ));
        }
    }

    dev.wait_for_bg_tasks().await;

    drop(dev);

    let mut ctrl = match UVMUblkCtrlBuilder::new().dev_id(dev_id).build(ctrl_ring) {
        Ok(ctrl) => ctrl,
        Err(err) => {
            fatal_exit(&format!(
                "open ublk {dev_id} control for startup rollback: {err:#}"
            ));
        }
    };

    match ctrl.del_dev().await {
        Ok(()) => {
            tracing::info!(dev_id, "deleted ublk device after startup failure");
        }
        Err(err)
            if matches!(
                err.root_cause()
                    .downcast_ref::<std::io::Error>()
                    .and_then(|err| err.raw_os_error()),
                Some(libc::ENODEV)
            ) =>
        {
            tracing::info!(dev_id, "ublk device already deleted after startup failure");
        }
        Err(err) => {
            fatal_exit(&format!(
                "delete ublk {dev_id} after startup failure: {err:#}"
            ));
        }
    }
}

/// Detect ublk features by sending GET_FEATURES through the ublk control ring.
async fn detect_ublk_features(ctrl_ring: &IoRingHandle<io_uring::squeue::Entry128>) -> Result<u64> {
    // GET_FEATURES does not create a device, so this fixed dev_id is only a
    // control-command field. Create paths omit dev_id to request kernel assignment.
    let ctrl = UVMUblkCtrlBuilder::new()
        .dev_id(0)
        .build(ctrl_ring.clone())
        .context("build ctrl for feature detection")?;

    match ctrl.get_features().await {
        Ok(features) => Ok(features),
        Err(err)
            if matches!(
                err.root_cause()
                    .downcast_ref::<std::io::Error>()
                    .and_then(|err| err.raw_os_error()),
                Some(libc::ENOTTY | libc::EINVAL | libc::EOPNOTSUPP)
            ) =>
        {
            tracing::warn!(
                error = %err,
                "ublk feature query unsupported; continuing without dynamic resize support"
            );
            Ok(0)
        }
        Err(err) => Err(err).context("get ublk features"),
    }
}
