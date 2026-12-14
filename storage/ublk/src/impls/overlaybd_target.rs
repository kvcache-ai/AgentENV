use anyhow::{bail, Context, Result};
use arc_swap::{ArcSwap, ArcSwapOption};
use async_trait::async_trait;
use overlaybd::image_file::ImageFile;
use overlaybd::image_service::ImageService;
use overlaybd::virtual_file::{IoCtx, VirtualFile};
use std::fmt;
use std::io::ErrorKind;
use std::mem::size_of;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Instant;
use storage_util::io_ring::AsyncIoRing;

use super::startup_pack_recorder::StartupPackRecorder;
use crate::metrics::{IoOp, SlowIoTracker, UblkIoMetrics};
use crate::{IOBuffer, UVMUblkTarget, UblkDescOperation};

const DEFAULT_PHYSICAL_BS_SHIFT: u8 = 12;
const DEFAULT_IO_OPT_SHIFT: u8 = DEFAULT_PHYSICAL_BS_SHIFT;

/// Internal state of an OverlaybdTarget that can be hot-swapped.
#[derive(Clone)]
struct TargetState {
    image_config_path: PathBuf,
    image: Arc<ImageFile>,
    dev_sectors: u64,
    logical_bs_shift: u8,
    physical_bs_shift: u8,
    discard_supported: bool,
}

impl TargetState {
    fn dev_bytes(&self) -> u64 {
        self.dev_sectors << self.logical_bs_shift
    }
}

/// Per-device cap on how much a guest may write into the writable upper.
///
/// Bytes are reserved when a write is issued, before the target writes to the
/// upper, and are never released on success: the upper is an append-mostly
/// log, so every written byte is a byte reserved in it (for the in-place
/// layouts the count is a conservative upper bound on the upper's growth).
/// Counting at write time instead of at flush time keeps the bound independent
/// of host page-cache writeback, which is what bounds the upper file's size.
struct UpperWriteBound {
    /// Maximum reservable bytes; `None` leaves writes unbounded while still
    /// accounting them for observability.
    limit: Option<u64>,
    reserved: AtomicU64,
}

impl UpperWriteBound {
    fn new(limit: Option<u64>, initial_reserved: u64) -> Self {
        Self {
            limit,
            reserved: AtomicU64::new(initial_reserved),
        }
    }

    /// Reserve `len` bytes for an about-to-be-issued write.
    ///
    /// Returns `Err(reserved)` when the write would push the accounted size
    /// past `limit`; nothing is reserved in that case.
    fn try_reserve(&self, len: u64) -> std::result::Result<(), u64> {
        let mut current = self.reserved.load(Ordering::Acquire);
        loop {
            let next = match current.checked_add(len) {
                Some(next) => next,
                None => return Err(current),
            };
            if let Some(limit) = self.limit {
                if next > limit {
                    return Err(current);
                }
            }
            match self.reserved.compare_exchange_weak(
                current,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return Ok(()),
                Err(actual) => current = actual,
            }
        }
    }

    /// Release a reservation for bytes known not to have reached the upper:
    /// the unwritten tail of a short write.
    fn release(&self, len: u64) {
        self.reserved.fetch_sub(len, Ordering::AcqRel);
    }

    fn reserved(&self) -> u64 {
        self.reserved.load(Ordering::Acquire)
    }
}

pub struct OverlaybdTarget {
    state: ArcSwap<TargetState>,
    recorder: ArcSwapOption<StartupPackRecorder>,
    metrics: UblkIoMetrics,
    slow_io_tracker: Arc<SlowIoTracker>,
    /// Per-image upper write bound. Like `recorder`, an attachment must not
    /// survive `swap_state`: a pooled device reused for another image must not
    /// inherit the previous image's accounting or cap.
    upper_bound: ArcSwapOption<UpperWriteBound>,
    /// Serializes the reservation-to-append window of writes against
    /// accounts that pair the bound with the upper's on-disk size. A write
    /// holds it for reading from before it reserves until its append has
    /// landed; such an account holds it for writing, so it never observes a
    /// reservation whose append is still to come.
    upper_write_progress: tokio::sync::RwLock<()>,
}

impl fmt::Debug for OverlaybdTarget {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = self.state.load();
        f.debug_struct("OverlaybdTarget")
            .field("image_config_path", &state.image_config_path)
            .field("dev_sectors", &state.dev_sectors)
            .field("logical_bs_shift", &state.logical_bs_shift)
            .field("physical_bs_shift", &state.physical_bs_shift)
            .field("discard_supported", &state.discard_supported)
            .finish_non_exhaustive()
    }
}

impl OverlaybdTarget {
    pub async fn open(
        global_config_path: impl AsRef<Path>,
        image_config_path: impl AsRef<Path>,
    ) -> Result<Self> {
        let global_config_path = global_config_path.as_ref().to_path_buf();
        let image_config_path = image_config_path.as_ref().to_path_buf();
        let image_service = ImageService::from_config_path(&global_config_path)
            .await
            .with_context(|| {
                format!(
                    "open overlaybd image service failed: {}",
                    global_config_path.display()
                )
            })?;
        let image = Arc::new(
            image_service
                .create_image_file(&image_config_path)
                .await
                .with_context(|| {
                    format!(
                        "open overlaybd image file failed: {}",
                        image_config_path.display()
                    )
                })?,
        );
        let discard_supported = !image.is_read_only().await;
        Self::from_opened_image(image_config_path, image, discard_supported)
    }

    pub fn from_opened_image(
        image_config_path: PathBuf,
        image: Arc<ImageFile>,
        discard_supported: bool,
    ) -> Result<Self> {
        let logical_bs_shift = validate_block_size_shift(image.block_size)?;
        let dev_sectors = image.num_lbas();
        if dev_sectors == 0 {
            bail!(
                "overlaybd image has zero capacity: {}",
                image_config_path.display()
            );
        }

        let state = TargetState {
            image_config_path,
            image,
            dev_sectors,
            logical_bs_shift,
            physical_bs_shift: DEFAULT_PHYSICAL_BS_SHIFT.max(logical_bs_shift),
            discard_supported,
        };

        let target = Self {
            state: ArcSwap::new(Arc::new(state)),
            recorder: ArcSwapOption::new(None),
            metrics: UblkIoMetrics::new(Self::DEV_NAME),
            slow_io_tracker: Arc::new(SlowIoTracker::new(Self::DEV_NAME)),
            upper_bound: ArcSwapOption::new(None),
            upper_write_progress: tokio::sync::RwLock::new(()),
        };
        // Self-register with the process-wide slow-I/O scanner (spawned
        // once at daemon startup); dead trackers are pruned automatically.
        crate::metrics::register_slow_io_tracker(&target.slow_io_tracker);
        Ok(target)
    }

    /// Run `op` once no write is between its reservation and its append.
    ///
    /// Accounts that pair the upper write bound with the upper's on-disk size
    /// use this to read both while the write path is quiescent for that
    /// window: a write blocked here has not reserved its bytes yet, so the
    /// account can neither see a reservation without its append nor miss a
    /// reservation that the upper's size already covers.
    pub async fn with_upper_write_progress<T>(
        &self,
        op: impl std::future::Future<Output = T>,
    ) -> T {
        let _gate = self.upper_write_progress.write().await;
        op.await
    }

    /// Attach (or detach with `None`) a startup-pack first-touch recorder.
    /// Only the dedicated memory device of a pack-recording VM arms this;
    /// rootfs and normal memory devices never do.
    pub fn set_recorder(&self, recorder: Option<Arc<StartupPackRecorder>>) {
        self.recorder.store(recorder);
    }

    /// Arm the upper write bound for the currently attached image.
    ///
    /// `reserved` is the budget the upper has already consumed. It is zero
    /// for a freshly created upper and restored from the upper's on-disk
    /// footprint when a device is attached to an upper that already holds
    /// data (daemon restart, snapshot resume); starting over at zero there
    /// would hand out a fresh allowance on every re-attach.
    ///
    /// With `Some(limit)`, writes that would push the bytes reserved in the
    /// upper past `limit` fail with `-ENOSPC` on this device only; with `None`
    /// writes stay unbounded but are still accounted for observability. Only
    /// devices with a writable upper should be armed; the bound is cleared by
    /// [`Self::swap_state`] and must be re-armed for the new image.
    pub fn arm_upper_write_bound(&self, limit: Option<u64>, reserved: u64) {
        self.upper_bound
            .store(Some(Arc::new(UpperWriteBound::new(limit, reserved))));
    }

    /// Bytes reserved in the upper since the bound was armed, with the
    /// configured limit. `None` when the device has no bound armed.
    pub fn upper_write_bound(&self) -> Option<(u64, Option<u64>)> {
        self.upper_bound
            .load()
            .as_ref()
            .map(|bound| (bound.reserved(), bound.limit))
    }

    /// Swap the target's backing image and capacity atomically.
    ///
    /// This is used by the daemon warm pool to reuse a ublk device across
    /// different overlaybd images without tearing down the device.
    ///
    /// Precondition: the ublk device must be idle with no in-flight I/O.
    /// Requests that already loaded the previous state will continue to use it.
    pub fn swap_state(
        &self,
        image_config_path: PathBuf,
        image: Arc<ImageFile>,
        discard_supported: bool,
    ) -> Result<()> {
        let logical_bs_shift = validate_block_size_shift(image.block_size)?;
        let dev_sectors = image.num_lbas();
        if dev_sectors == 0 {
            bail!(
                "overlaybd image has zero capacity: {}",
                image_config_path.display()
            );
        }

        let new_state = TargetState {
            image_config_path,
            image,
            dev_sectors,
            logical_bs_shift,
            physical_bs_shift: DEFAULT_PHYSICAL_BS_SHIFT.max(logical_bs_shift),
            discard_supported,
        };

        // Per-image attachments must not survive a swap: a pooled device
        // reused for another image would otherwise keep recording for the
        // previous image, or enforce the previous image's upper bound.
        self.recorder.store(None);
        self.upper_bound.store(None);
        self.state.store(Arc::new(new_state));
        Ok(())
    }

    fn request_meta(
        &self,
        state: &TargetState,
        io_desc: ublk_sys::ublksrv_io_desc,
    ) -> std::result::Result<(UblkDescOperation, u64, usize), i32> {
        let op = UblkDescOperation::try_from(io_desc.op_flags & 0xff).map_err(|_| -libc::EINVAL)?;
        let offset = io_desc.start_sector << state.logical_bs_shift;
        let len_u64 = (io_desc.nr_sectors as u64) << state.logical_bs_shift;
        let end = offset.checked_add(len_u64).ok_or(-libc::EINVAL)?;
        if end > state.dev_bytes() {
            return Err(-libc::EINVAL);
        }
        let len = usize::try_from(len_u64).map_err(|_| -libc::EINVAL)?;
        Ok((op, offset, len))
    }

    async fn handle_read(
        &self,
        state: &TargetState,
        ctx: IoCtx<'_>,
        offset: u64,
        len: usize,
        buf: &mut IOBuffer,
    ) -> Result<usize> {
        if len == 0 {
            return Ok(0);
        }
        // Startup-pack recorder: observe at submission (≈ guest fault order);
        // the guard settles in-flight and latency accounting on completion.
        // The remote estimate only counts reads that touched new pages, so
        // re-reads of already-recorded pages cannot trip the abort guard.
        let _read_guard = self.recorder.load().as_ref().map(|recorder| {
            let touched_new = recorder.observe_submit(offset, len);
            recorder.read_guard(len as u64, touched_new)
        });
        match buf {
            IOBuffer::User(user_buf) => {
                let dst = user_buf.subslice_mut(0, len);
                let n = state.image.read_at_into_with_ctx(ctx, offset, dst).await?;
                if n != len {
                    bail!("overlaybd target short read at offset {offset}: expect {len}, got {n}");
                }
                Ok(n)
            }
            IOBuffer::AutoReg(_) => bail!("overlaybd target does not support zero-copy IO buffer"),
        }
    }

    async fn handle_write(
        &self,
        state: &TargetState,
        ctx: IoCtx<'_>,
        offset: u64,
        len: usize,
        buf: &mut IOBuffer,
    ) -> Result<usize> {
        if len == 0 {
            return Ok(0);
        }
        // Hold the reservation-to-append window closed against upper write
        // progress accounts until this write's bytes have landed: a write
        // blocked here has not reserved anything yet, so a snapshot taken by
        // [`OverlaybdTarget::with_upper_write_progress`] pairs a reservation
        // it observes with an upper size that already covers it.
        let _progress = self.upper_write_progress.read().await;
        let data = match buf {
            IOBuffer::User(user_buf) => user_buf.subslice(0, len),
            IOBuffer::AutoReg(_) => {
                bail!("overlaybd target does not support zero-copy IO buffer");
            }
        };
        let bound = self.upper_bound.load_full();
        if let Some(bound) = bound.as_ref() {
            if let Err(reserved) = bound.try_reserve(len as u64) {
                // ENOSPC surfaces to the guest as a full-disk error on this
                // device; writes of other devices are unaffected.
                return Err(
                    anyhow::Error::new(std::io::Error::from_raw_os_error(libc::ENOSPC)).context(
                        format!(
                            "overlaybd upper write bound exceeded: {reserved} bytes reserved, \
                     {len} bytes requested, limit {:?}",
                            bound.limit
                        ),
                    ),
                );
            }
        }
        let written = match state.image.write_at_with_ctx(ctx, offset, data).await {
            Ok(written) => written,
            Err(err) => {
                // Keep the reservation. A failed write does not guarantee that
                // nothing reached the upper: the LSMT write appends data
                // chunks (advancing the append cursor) before their index
                // entries, and can complete earlier chunks before a later one
                // fails. Refunding here would hand back budget for bytes that
                // may live in the upper; an over-count keeps the bound safe.
                return Err(err);
            }
        };
        if written != len {
            if let Some(bound) = bound.as_ref() {
                // A short write appended at most `written` bytes.
                bound.release((len - written) as u64);
            }
            bail!("overlaybd target short write at offset {offset}: expect {len}, wrote {written}");
        }
        Ok(written)
    }

    async fn handle_discard(&self, state: &TargetState, offset: u64, len: usize) -> Result<i32> {
        if len == 0 {
            return Ok(0);
        }
        if !state.discard_supported {
            return Err(std::io::Error::new(
                ErrorKind::PermissionDenied,
                "overlaybd discard on read-only image",
            )
            .into());
        }
        state.image.discard(offset, len as u64).await?;
        Ok(0)
    }
}

fn validate_block_size_shift(block_size: u32) -> Result<u8> {
    if block_size == 0 || !block_size.is_power_of_two() {
        bail!("overlaybd block size must be power-of-two, got {block_size}");
    }
    Ok(block_size.trailing_zeros() as u8)
}

fn build_ublk_params(
    dev_sectors: u64,
    logical_bs_shift: u8,
    physical_bs_shift: u8,
    max_io_buf_bytes: u32,
    discard_supported: bool,
) -> ublk_sys::ublk_params {
    let logical_block_size = 1u32 << logical_bs_shift;
    ublk_sys::ublk_params {
        types: ublk_sys::UBLK_PARAM_TYPE_BASIC
            | if discard_supported {
                ublk_sys::UBLK_PARAM_TYPE_DISCARD
            } else {
                0
            },
        len: size_of::<ublk_sys::ublk_params>() as u32,
        basic: ublk_sys::ublk_param_basic {
            attrs: 0,
            logical_bs_shift,
            physical_bs_shift,
            io_min_shift: logical_bs_shift,
            io_opt_shift: DEFAULT_IO_OPT_SHIFT.max(physical_bs_shift),
            max_sectors: max_io_buf_bytes >> logical_bs_shift,
            dev_sectors,
            ..Default::default()
        },
        discard: if discard_supported {
            ublk_sys::ublk_param_discard {
                discard_alignment: logical_block_size,
                discard_granularity: logical_block_size,
                max_discard_sectors: max_io_buf_bytes >> logical_bs_shift,
                max_write_zeroes_sectors: 0,
                max_discard_segments: 1,
                ..Default::default()
            }
        } else {
            Default::default()
        },
        ..Default::default()
    }
}

fn anyhow_to_ublk_errno(err: &anyhow::Error) -> i32 {
    if let Some(io_err) = err.downcast_ref::<std::io::Error>() {
        if let Some(errno) = io_err.raw_os_error() {
            return -errno;
        }
        let errno = match io_err.kind() {
            ErrorKind::PermissionDenied => libc::EROFS,
            ErrorKind::Unsupported => libc::EOPNOTSUPP,
            ErrorKind::InvalidInput | ErrorKind::InvalidData => libc::EINVAL,
            ErrorKind::WouldBlock => libc::EAGAIN,
            ErrorKind::TimedOut => libc::ETIMEDOUT,
            ErrorKind::Interrupted => libc::EINTR,
            ErrorKind::UnexpectedEof | ErrorKind::WriteZero => libc::EIO,
            _ => libc::EIO,
        };
        return -errno;
    }
    -libc::EIO
}

#[async_trait(?Send)]
impl UVMUblkTarget for OverlaybdTarget {
    const DEV_NAME: &str = "overlaybd";
    const REGISTER_USER_BUFFERS: bool = false;

    async fn init(&self, _qid: u16, _io_ring: &AsyncIoRing) -> Result<()> {
        Ok(())
    }

    fn per_slot_extra_buf_len(&self) -> Option<usize> {
        None
    }

    fn ublk_dev_params(&self, dev_info: &ublk_sys::ublksrv_ctrl_dev_info) -> ublk_sys::ublk_params {
        let state = self.state.load();
        build_ublk_params(
            state.dev_sectors,
            state.logical_bs_shift,
            state.physical_bs_shift,
            dev_info.max_io_buf_bytes,
            state.discard_supported,
        )
    }

    async fn handle_io_request(
        self: &Arc<Self>,
        qid: u16,
        tag: u16,
        io_desc: ublk_sys::ublksrv_io_desc,
        buf: &mut IOBuffer,
        _extra: Option<&mut IOBuffer>,
        io_ring: &AsyncIoRing,
    ) -> i32 {
        let start = Instant::now();
        let state = self.state.load_full();
        let (op, offset, len) = match self.request_meta(&state, io_desc) {
            Ok(meta) => meta,
            Err(err) => {
                self.metrics
                    .record_completion(IoOp::Other, Some(err), 0, start.elapsed());
                tracing::error!(qid, tag, ?io_desc, "invalid overlaybd ublk request");
                return err;
            }
        };
        let io_op = IoOp::from(op);
        // Read/write requests are tracked from start (not completion) so
        // stuck I/Os stay visible in the in-flight gauge even if they never
        // complete; the guard also removes the entry if this future is
        // dropped during device teardown.
        let _slow_guard = if io_op.is_data_op() {
            Some(self.slow_io_tracker.track(qid, tag, io_op, start))
        } else {
            None
        };

        tracing::debug!(qid, tag, ?op, offset, len, "handle overlaybd ublk request");

        let ctx = IoCtx::new(io_ring);
        let result: Result<i32> = match op {
            UblkDescOperation::Read => self
                .handle_read(&state, ctx, offset, len, buf)
                .await
                .map(|n| n as i32),
            UblkDescOperation::Write => self
                .handle_write(&state, ctx, offset, len, buf)
                .await
                .map(|n| n as i32),
            UblkDescOperation::Flush => state.image.sync().await.map(|_| 0),
            UblkDescOperation::Discard => self.handle_discard(&state, offset, len).await,
            UblkDescOperation::WriteZeroes => {
                Err(anyhow::anyhow!("overlaybd target does not support {op:?}"))
            }
            _ => Err(anyhow::anyhow!("overlaybd target does not support {op:?}")),
        };

        match result {
            Ok(ret) => {
                self.metrics
                    .record_completion(io_op, None, ret as u64, start.elapsed());
                ret
            }
            Err(err) => {
                let errno = anyhow_to_ublk_errno(&err);
                self.metrics
                    .record_completion(io_op, Some(errno), 0, start.elapsed());
                tracing::error!(
                    qid,
                    tag,
                    ?op,
                    offset,
                    len,
                    ?err,
                    errno,
                    "overlaybd request failed"
                );
                errno
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{
        anyhow_to_ublk_errno, build_ublk_params, validate_block_size_shift, OverlaybdTarget,
        UpperWriteBound,
    };
    use crate::{IOBuffer, UVMUblkTarget, UserBuffer};
    use overlaybd::config::UpperMode;
    use overlaybd::helper::prepare_runtime_upper;
    use overlaybd::virtual_file::VirtualFile;
    use overlaybd::ImageService;
    use std::io::{Error, ErrorKind};
    use std::sync::Arc;
    use storage_util::io_ring::AsyncIoRingBuilder;
    use tempfile::TempDir;
    use ublk_sys::ublksrv_io_desc;

    #[test]
    fn test_overlaybd_block_size_shift_validation() {
        assert_eq!(validate_block_size_shift(512).unwrap(), 9);
        assert_eq!(validate_block_size_shift(4096).unwrap(), 12);
        assert!(validate_block_size_shift(0).is_err());
        assert!(validate_block_size_shift(768).is_err());
    }

    #[test]
    fn test_upper_write_bound_reserves_and_releases() {
        let bound = UpperWriteBound::new(Some(10), 0);
        assert_eq!(bound.try_reserve(6), Ok(()));
        assert_eq!(bound.reserved(), 6);
        // 6 + 5 would exceed the limit: refuse without reserving.
        assert_eq!(bound.try_reserve(5), Err(6));
        assert_eq!(bound.reserved(), 6);
        bound.release(6);
        assert_eq!(bound.try_reserve(10), Ok(()));
        assert_eq!(bound.reserved(), 10);
        assert_eq!(bound.try_reserve(1), Err(10));
    }

    #[test]
    fn test_upper_write_bound_restores_consumed_bytes() {
        // Re-attaching an upper that already holds data resumes from the
        // consumed budget instead of a fresh allowance.
        let bound = UpperWriteBound::new(Some(10), 6);
        assert_eq!(bound.reserved(), 6);
        assert_eq!(bound.try_reserve(5), Err(6));
        assert_eq!(bound.try_reserve(4), Ok(()));
        assert_eq!(bound.try_reserve(1), Err(10));
    }

    #[test]
    fn test_upper_write_bound_overflow_refuses() {
        let bound = UpperWriteBound::new(None, 0);
        assert_eq!(bound.try_reserve(u64::MAX), Ok(()));
        // No limit, but the accounting must still not wrap.
        assert_eq!(bound.try_reserve(1), Err(u64::MAX));
    }

    #[test]
    fn test_overlaybd_build_params_geometry() {
        let params = build_ublk_params(1024, 9, 12, 512 * 1024, false);
        assert_eq!(params.types, ublk_sys::UBLK_PARAM_TYPE_BASIC);
        assert_eq!(params.basic.logical_bs_shift, 9);
        assert_eq!(params.basic.physical_bs_shift, 12);
        assert_eq!(params.basic.io_min_shift, 9);
        assert_eq!(params.basic.io_opt_shift, 12);
        assert_eq!(params.basic.max_sectors, 1024);
        assert_eq!(params.basic.dev_sectors, 1024);
        assert_eq!(params.basic.attrs, 0);
    }

    #[test]
    fn test_overlaybd_build_params_advertise_discard_when_supported() {
        let params = build_ublk_params(1024, 9, 12, 512 * 1024, true);
        assert_eq!(
            params.types,
            ublk_sys::UBLK_PARAM_TYPE_BASIC | ublk_sys::UBLK_PARAM_TYPE_DISCARD
        );
        assert_eq!(params.discard.discard_alignment, 512);
        assert_eq!(params.discard.discard_granularity, 512);
        assert_eq!(params.discard.max_discard_sectors, 1024);
        assert_eq!(params.discard.max_write_zeroes_sectors, 0);
        assert_eq!(params.discard.max_discard_segments, 1);
    }

    #[test]
    fn test_overlaybd_io_error_mapping() {
        let to_errno = |err: Error| anyhow_to_ublk_errno(&anyhow::Error::from(err));
        assert_eq!(
            to_errno(Error::new(ErrorKind::PermissionDenied, "ro")),
            -libc::EROFS
        );
        assert_eq!(
            to_errno(Error::new(ErrorKind::Unsupported, "unsupported")),
            -libc::EOPNOTSUPP
        );
        assert_eq!(
            to_errno(Error::new(ErrorKind::InvalidInput, "bad input")),
            -libc::EINVAL
        );
        assert_eq!(
            to_errno(Error::from_raw_os_error(libc::ENOENT)),
            -libc::ENOENT
        );
        assert_eq!(
            anyhow_to_ublk_errno(&anyhow::anyhow!("unknown error")),
            -libc::EIO
        );
    }

    fn write_global_config(tmp: &TempDir) -> anyhow::Result<std::path::PathBuf> {
        let path = tmp.path().join("overlaybd-global.json");
        std::fs::write(
            &path,
            serde_json::to_vec_pretty(&serde_json::json!({
                "registryFsVersion": "v2",
                "nrIoRings": 1,
                "cacheConfig": {
                    "cacheType": "file",
                    "cacheDir": tmp.path().join("cache"),
                    "cacheSizeGB": 1,
                    "refillSize": 262144,
                    "blockSize": 65536
                },
                "download": {
                    "enable": false
                }
            }))?,
        )?;
        Ok(path)
    }

    fn write_sparse_image_config(
        tmp: &TempDir,
        upper_data: &std::path::Path,
    ) -> anyhow::Result<std::path::PathBuf> {
        let path = tmp.path().join("overlaybd-image.json");
        std::fs::write(
            &path,
            serde_json::to_vec_pretty(&serde_json::json!({
                "lowers": [],
                "upper": {
                    "mode": "sparse",
                    "data": upper_data
                },
                "resultFile": tmp.path().join("result.txt")
            }))?,
        )?;
        Ok(path)
    }

    fn write_log_structured_image_config(
        tmp: &TempDir,
        upper_data: &std::path::Path,
        upper_index: &std::path::Path,
    ) -> anyhow::Result<std::path::PathBuf> {
        let path = tmp.path().join("overlaybd-image.json");
        std::fs::write(
            &path,
            serde_json::to_vec_pretty(&serde_json::json!({
                "lowers": [],
                "upper": {
                    "mode": "logStructured",
                    "data": upper_data,
                    "index": upper_index
                },
                "resultFile": tmp.path().join("result.txt")
            }))?,
        )?;
        Ok(path)
    }

    #[tokio::test(flavor = "current_thread")]
    async fn test_overlaybd_target_discard_passthrough_sparse_image() {
        let tmp = TempDir::new().expect("tempdir");
        let global_config = write_global_config(&tmp).expect("write global config");
        let upper_data = tmp.path().join("upper.data");
        prepare_runtime_upper(&upper_data, None, 8192, UpperMode::Sparse)
            .expect("prepare sparse upper");
        let image_config =
            write_sparse_image_config(&tmp, &upper_data).expect("write image config");

        let service = ImageService::from_config_path(&global_config)
            .await
            .expect("open image service");
        let image = Arc::new(
            service
                .create_image_file(&image_config)
                .await
                .expect("open image"),
        );
        image
            .write_at(0, &[0x7Au8; 4096])
            .await
            .expect("prime sparse image");

        let target = Arc::new(
            OverlaybdTarget::from_opened_image(image_config.clone(), image, true).unwrap(),
        );
        let ring = AsyncIoRingBuilder::new()
            .nr_sparse_buffer(2)
            .nr_sparse_file(2)
            .sqe_entries(8)
            .cqe_entries(16)
            .build()
            .expect("build async io ring");
        let mut buf = IOBuffer::User(
            UserBuffer::new(ring.clone(), 4096, 512)
                .await
                .expect("allocate io buffer"),
        );
        let io_desc = ublksrv_io_desc {
            op_flags: ublk_sys::UBLK_IO_OP_DISCARD,
            nr_sectors: 8,
            start_sector: 0,
            addr: buf.uring_buf_idx() as u64,
        };

        let ret = target
            .handle_io_request(0, 0, io_desc, &mut buf, None, &ring)
            .await;
        assert_eq!(ret, 0);

        drop(target);
        let reopened = OverlaybdTarget::open(&global_config, &image_config)
            .await
            .expect("reopen target");
        let state = reopened.state.load_full();
        let got = state
            .image
            .read_at(0, 4096)
            .await
            .expect("read after discard");
        assert!(got.iter().all(|&b| b == 0));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn test_overlaybd_target_write_bound_rejects_writes_past_limit() {
        let tmp = TempDir::new().expect("tempdir");
        let global_config = write_global_config(&tmp).expect("write global config");
        let upper_data = tmp.path().join("upper.data");
        prepare_runtime_upper(&upper_data, None, 8192, UpperMode::Sparse)
            .expect("prepare sparse upper");
        let image_config =
            write_sparse_image_config(&tmp, &upper_data).expect("write image config");

        let service = ImageService::from_config_path(&global_config)
            .await
            .expect("open image service");
        let image = Arc::new(
            service
                .create_image_file(&image_config)
                .await
                .expect("open image"),
        );
        let target = Arc::new(
            OverlaybdTarget::from_opened_image(image_config.clone(), image, true).unwrap(),
        );
        // Unarmed devices have no bound to report.
        assert!(target.upper_write_bound().is_none());

        target.arm_upper_write_bound(Some(4096), 0);
        assert_eq!(target.upper_write_bound(), Some((0, Some(4096))));

        let ring = AsyncIoRingBuilder::new()
            .nr_sparse_buffer(2)
            .nr_sparse_file(2)
            .sqe_entries(8)
            .cqe_entries(16)
            .build()
            .expect("build async io ring");
        let mut buf = IOBuffer::User(
            UserBuffer::new(ring.clone(), 4096, 512)
                .await
                .expect("allocate io buffer"),
        );
        let write_io_desc = |addr: u64| ublksrv_io_desc {
            op_flags: ublk_sys::UBLK_IO_OP_WRITE,
            nr_sectors: 8,
            start_sector: 0,
            addr,
        };

        // A write within the limit succeeds and is accounted.
        let ret = target
            .handle_io_request(
                0,
                0,
                write_io_desc(buf.uring_buf_idx() as u64),
                &mut buf,
                None,
                &ring,
            )
            .await;
        assert_eq!(ret, 4096);
        assert_eq!(target.upper_write_bound(), Some((4096, Some(4096))));

        // One more byte must fail with -ENOSPC and change nothing.
        let ret = target
            .handle_io_request(
                0,
                0,
                write_io_desc(buf.uring_buf_idx() as u64),
                &mut buf,
                None,
                &ring,
            )
            .await;
        assert_eq!(ret, -libc::ENOSPC);
        assert_eq!(target.upper_write_bound(), Some((4096, Some(4096))));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn test_overlaybd_target_write_bound_clears_on_image_swap() {
        let tmp = TempDir::new().expect("tempdir");
        let global_config = write_global_config(&tmp).expect("write global config");
        let upper_data = tmp.path().join("upper.data");
        prepare_runtime_upper(&upper_data, None, 8192, UpperMode::Sparse)
            .expect("prepare sparse upper");
        let image_config =
            write_sparse_image_config(&tmp, &upper_data).expect("write image config");

        let service = ImageService::from_config_path(&global_config)
            .await
            .expect("open image service");
        let image = Arc::new(
            service
                .create_image_file(&image_config)
                .await
                .expect("open image"),
        );
        let target =
            OverlaybdTarget::from_opened_image(image_config.clone(), image.clone(), true).unwrap();
        target.arm_upper_write_bound(Some(1), 0);
        assert_eq!(target.upper_write_bound(), Some((0, Some(1))));

        // A pooled device swap drops the per-image bound; the daemon re-arms
        // it for the new image afterwards.
        target
            .swap_state(image_config, image, true)
            .expect("swap target state");
        assert!(target.upper_write_bound().is_none());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn test_overlaybd_target_write_error_keeps_reservation() {
        let tmp = TempDir::new().expect("tempdir");
        let global_config = write_global_config(&tmp).expect("write global config");
        let upper_data = tmp.path().join("upper.data");
        let upper_index = tmp.path().join("upper.index");
        prepare_runtime_upper(
            &upper_data,
            Some(&upper_index),
            8192,
            UpperMode::LogStructured,
        )
        .expect("prepare log-structured upper");
        let image_config = write_log_structured_image_config(&tmp, &upper_data, &upper_index)
            .expect("write image config");

        let service = ImageService::from_config_path(&global_config)
            .await
            .expect("open image service");
        let image = Arc::new(
            service
                .create_image_file(&image_config)
                .await
                .expect("open image"),
        );
        let target = Arc::new(
            OverlaybdTarget::from_opened_image(image_config, image.clone(), true).unwrap(),
        );
        target.arm_upper_write_bound(Some(8192), 0);

        let ring = AsyncIoRingBuilder::new()
            .nr_sparse_buffer(2)
            .nr_sparse_file(2)
            .sqe_entries(8)
            .cqe_entries(16)
            .build()
            .expect("build async io ring");
        let mut buf = IOBuffer::User(
            UserBuffer::new(ring.clone(), 4096, 512)
                .await
                .expect("allocate io buffer"),
        );
        let io_desc = ublksrv_io_desc {
            op_flags: ublk_sys::UBLK_IO_OP_WRITE,
            nr_sectors: 8,
            start_sector: 0,
            addr: buf.uring_buf_idx() as u64,
        };

        // Sealing the upper makes the next write fail after the reservation
        // was taken, like any write whose lower path errors midway.
        image
            .close_seal(&tmp.path().join("sealed.data"))
            .await
            .expect("seal upper");
        let ret = target
            .handle_io_request(0, 0, io_desc, &mut buf, None, &ring)
            .await;
        assert!(ret < 0, "sealed upper write must fail, got {ret}");
        // An ambiguous failure keeps its reservation: the lower write may
        // have appended data before failing, so the budget must not come
        // back.
        assert_eq!(target.upper_write_bound(), Some((4096, Some(8192))));
    }

    /// The upper write progress gate keeps an accounting snapshot from
    /// observing a write between its reservation and its append: a blocked
    /// write has not reserved anything yet, and the snapshot waits the write
    /// out instead of pairing a grown reservation with the old upper size.
    #[tokio::test(flavor = "current_thread")]
    async fn test_upper_write_progress_gate_pairs_bound_with_upper_bytes() {
        use std::time::Duration;

        let tmp = TempDir::new().expect("tempdir");
        let global_config = write_global_config(&tmp).expect("write global config");
        let upper_data = tmp.path().join("upper.data");
        let upper_index = tmp.path().join("upper.index");
        prepare_runtime_upper(
            &upper_data,
            Some(&upper_index),
            16384,
            UpperMode::LogStructured,
        )
        .expect("prepare log-structured upper");
        let image_config = write_log_structured_image_config(&tmp, &upper_data, &upper_index)
            .expect("write image config");

        let service = ImageService::from_config_path(&global_config)
            .await
            .expect("open image service");
        let image = Arc::new(
            service
                .create_image_file(&image_config)
                .await
                .expect("open image"),
        );
        let target = Arc::new(
            OverlaybdTarget::from_opened_image(image_config, image.clone(), true).unwrap(),
        );
        target.arm_upper_write_bound(Some(16384), 0);

        let ring = AsyncIoRingBuilder::new()
            .nr_sparse_buffer(2)
            .nr_sparse_file(2)
            .sqe_entries(8)
            .cqe_entries(16)
            .build()
            .expect("build async io ring");
        let mut buf = IOBuffer::User(
            UserBuffer::new(ring.clone(), 4096, 512)
                .await
                .expect("allocate io buffer"),
        );
        let io_desc = ublksrv_io_desc {
            op_flags: ublk_sys::UBLK_IO_OP_WRITE,
            nr_sectors: 8,
            start_sector: 0,
            addr: buf.uring_buf_idx() as u64,
        };

        // Hold the reservation-to-append window closed, as an accounting
        // snapshot does while it samples.
        let gate = target.upper_write_progress.write().await;
        let mut write = Box::pin(target.handle_io_request(0, 0, io_desc, &mut buf, None, &ring));
        let mut snapshot = Box::pin(target.with_upper_write_progress(async {
            image.upper_restorable_write_bytes().await.unwrap()
        }));

        // The write waits at the gate before reserving anything, and the
        // snapshot waits for the write.
        assert!(
            tokio::time::timeout(Duration::from_millis(50), &mut write)
                .await
                .is_err(),
            "write must wait for the gate"
        );
        assert!(
            tokio::time::timeout(Duration::from_millis(50), &mut snapshot)
                .await
                .is_err(),
            "snapshot must wait for the gate"
        );
        assert_eq!(target.upper_write_bound(), Some((0, Some(16384))));

        drop(gate);
        let ret = write.await;
        assert!(ret >= 4096, "write must succeed once the gate opens: {ret}");

        // With the write finished, the snapshot pairs the reservation with an
        // upper size that already covers it: nothing is charged twice.
        assert_eq!(snapshot.await, Some(4096));
        assert_eq!(target.upper_write_bound(), Some((4096, Some(16384))));
    }
}
