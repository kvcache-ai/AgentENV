use anyhow::{anyhow, ensure, Context, Result};
use async_trait::async_trait;
use bytes::Bytes;
use nix::errno::Errno;
use parking_lot::{RwLock, RwLockUpgradableReadGuard};
use std::cmp::min;
use std::ffi::CString;
use std::fmt;
use std::fs::{File, OpenOptions};
use std::os::fd::{AsFd, AsRawFd};
use std::os::unix::fs::{FileExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

#[cfg(feature = "io-uring")]
use crate::io::vfile_io::CtxRead;
use crate::io::vfile_io::{DirectRead, FileReader};
use crate::io::virtual_file::{BlockingRead, VirtualFile};
#[cfg(feature = "io-uring")]
use crate::io::virtual_file::{IoCtx, LocalBoxFuture};
use crate::sys;
#[cfg(feature = "io-uring")]
use storage_util::io_ring::{self, IoUringSubmitter};
use storage_util::AlignedBuffer;

#[cfg(any(test, feature = "io-uring"))]
const BUFFERED_PWRITE_FAST_PATH_MAX: usize = 4096;
const REOPEN_TIMEOUT: Duration = Duration::from_secs(60);
const REOPEN_RETRY_DELAY: Duration = Duration::from_millis(250);

/// Builder for constructing a [`LocalFile`] with a fluent API.
///
/// # Example
/// ```ignore
/// let file = LocalFile::builder()
///     .read(true)
///     .write(true)
///     .create(true)
///     .open(path)
///     .await?;
/// ```
pub struct LocalFileBuilder {
    read: bool,
    write: bool,
    create: bool,
    truncate: bool,
    mode: u32,
    direct_io: bool,
}

impl Default for LocalFileBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl LocalFileBuilder {
    pub fn new() -> Self {
        Self {
            read: true,
            write: true,
            create: true,
            truncate: false,
            mode: 0o644,
            direct_io: false,
        }
    }

    /// Set whether reading is enabled (default: `true`).
    pub fn read(mut self, read: bool) -> Self {
        self.read = read;
        self
    }

    /// Set whether writing is enabled (default: `true`).
    pub fn write(mut self, write: bool) -> Self {
        self.write = write;
        self
    }

    /// Set whether the file should be created if it doesn't exist (default: `true`).
    pub fn create(mut self, create: bool) -> Self {
        self.create = create;
        self
    }

    /// Set whether the file should be truncated on open (default: `false`).
    pub fn truncate(mut self, truncate: bool) -> Self {
        self.truncate = truncate;
        self
    }

    /// Set the file permission mode (default: `0o644`).
    pub fn mode(mut self, mode: u32) -> Self {
        self.mode = mode;
        self
    }

    /// Enable O_DIRECT for aligned I/O (default: `false`).
    pub fn direct_io(mut self, direct_io: bool) -> Self {
        self.direct_io = direct_io;
        self
    }

    /// Open the file at the given path with the configured options.
    pub fn open(self, path: impl AsRef<Path>) -> Result<LocalFile> {
        let path = path.as_ref().to_path_buf();
        let mut options = OpenOptions::new();
        options
            .read(self.read)
            .write(self.write)
            .create(self.create)
            .truncate(self.truncate)
            .mode(self.mode);

        if self.direct_io {
            if let Some(flag) = sys::direct_io_open_flag() {
                options.custom_flags(flag);
            }
        }

        let file = options.open(&path)?;
        if self.direct_io {
            // Platforms with no open-time flag finish the job here (macOS
            // `fcntl(F_NOCACHE)`). Propagating the failure rather than quietly
            // handing back a cached file keeps `direct_io(true)` meaning one
            // thing everywhere, including the alignment rules enforced in
            // `write_at_sync`.
            sys::enable_direct_io(&file)
                .with_context(|| format!("enable direct io on {}", path.display()))?;
        }

        let alignment = if self.direct_io {
            sys::direct_io_alignment(&file)
                .with_context(|| format!("query direct io alignment on {}", path.display()))?
        } else {
            sys::DirectIoAlignment::default()
        };

        Ok(LocalFile {
            inner: Arc::new(LocalFileInner {
                path,
                file,
                direct_io: self.direct_io,
                alignment,
                #[cfg(test)]
                write_calls: std::sync::atomic::AtomicU64::new(0),
                #[cfg(test)]
                read_errno: std::sync::atomic::AtomicI32::new(0),
            }),
        })
    }
}

/// Shared state of a [`LocalFile`], held behind an `Arc`.
///
/// Split out from `LocalFile` so that the `'static` closures handed to
/// [`tokio::task::spawn_blocking`] can own a cheap `Arc` clone. A closure that
/// borrowed `&self` instead would not outlive the async method's frame, which
/// `spawn_blocking`'s `'static` bound rejects.
struct LocalFileInner {
    path: PathBuf,
    file: File,
    direct_io: bool,
    alignment: sys::DirectIoAlignment,
    /// Test-only probe counting synchronous positional-write submissions (the
    /// buffered small-write fast path plus explicit sync-pwrite calls).
    #[cfg(test)]
    write_calls: std::sync::atomic::AtomicU64,
    #[cfg(test)]
    read_errno: std::sync::atomic::AtomicI32,
}

pub struct LocalFile {
    inner: Arc<LocalFileInner>,
}

impl fmt::Debug for LocalFile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LocalFile")
            .field("path", &self.inner.path)
            .finish_non_exhaustive()
    }
}

impl LocalFile {
    /// Create a [`LocalFileBuilder`].
    ///
    /// The builder defaults to read+write+create, mode 0o644, no truncate, no
    /// direct I/O – the same defaults the old `LocalFileOpenOptions::default()`
    /// had.
    pub fn builder() -> LocalFileBuilder {
        LocalFileBuilder::new()
    }

    /// Convenience: create-and-truncate (equivalent to the old `LocalFile::new`).
    pub fn new(path: impl AsRef<Path>) -> Result<Self> {
        Self::builder().truncate(true).open(path)
    }

    /// Convenience: open read-only (equivalent to the old `LocalFile::open_ro`).
    pub fn open_ro(path: impl AsRef<Path>) -> Result<Self> {
        Self::builder().write(false).create(false).open(path)
    }

    /// Convenience: open read-write with optional create (equivalent to the old
    /// `LocalFile::open_rw`).
    pub fn open_rw(path: impl AsRef<Path>, create: bool) -> Result<Self> {
        Self::builder().create(create).open(path)
    }

    pub fn path(&self) -> &Path {
        &self.inner.path
    }

    pub(crate) fn is_buffered(&self) -> bool {
        !self.inner.direct_io
    }

    /// Test-only probe: number of synchronous positional-write submissions issued
    /// through the buffered small-write fast path and
    /// [`Self::write_at_sync_pwrite`].
    #[cfg(test)]
    pub fn write_calls(&self) -> u64 {
        self.inner.write_calls()
    }

    /// Write the whole buffer with one synchronous positional write, bypassing
    /// io_uring.
    ///
    /// This intentionally blocks the current thread for the duration of the
    /// syscall. The caller guarantees all of the following:
    /// - the caller owns the destination exclusively and no other write may
    ///   overlap with this one;
    /// - the file lives on local storage backed by page cache (buffered, not
    ///   O_DIRECT, not a network filesystem), so the syscall returns quickly;
    /// - blocking the calling thread (typically a Tokio `LocalSet` thread)
    ///   for one syscall is acceptable.
    ///
    /// For large buffered local writes this is cheaper than the io_uring
    /// submit/completion round trip; slow storage can still stall the
    /// thread, which is why the entry point is explicit rather than part of
    /// the async `write_at` path.
    pub fn write_at_sync_pwrite(&self, offset: u64, buf: &[u8]) -> Result<usize> {
        self.inner.write_at_sync_pwrite(offset, buf)
    }

    /// Cheap handle clone sharing the underlying file descriptor and state.
    pub(crate) fn clone_handle(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }

    /// Run one blocking file operation on the Tokio blocking pool.
    ///
    /// The closure receives an owned `Arc<LocalFileInner>` clone rather than a
    /// borrow of `self`, which is what lets it satisfy `spawn_blocking`'s
    /// `'static` bound.
    ///
    /// On the ublk queue threads (`current_thread` runtime driving a
    /// `LocalSet`) awaiting the join handle parks the runtime, which runs the
    /// `on_thread_park` io_uring submit and lets the other queue tasks make
    /// progress — the whole point of not running these syscalls inline.
    async fn offload<F, T>(&self, op: &'static str, f: F) -> Result<T>
    where
        F: FnOnce(&LocalFileInner) -> Result<T> + Send + 'static,
        T: Send + 'static,
    {
        let inner = self.inner.clone();
        tokio::task::spawn_blocking(move || f(&inner))
            .await
            .map_err(|e| anyhow!("LocalFile {op} join blocking task failed: {e:?}"))
            .flatten()
    }
}

impl LocalFileInner {
    /// Test-only probe, see [`LocalFile::write_calls`].
    #[cfg(test)]
    fn write_calls(&self) -> u64 {
        self.write_calls.load(std::sync::atomic::Ordering::SeqCst)
    }

    fn to_off_t(offset: u64) -> Result<libc::off_t> {
        libc::off_t::try_from(offset).context(format!("offset {offset} does not fit in off_t"))
    }

    /// Read as most `buf.len()` bytes into `buf`.
    ///
    /// Return the number of read bytes.
    fn read_into_at(file: &File, offset: u64, buf: &mut [u8]) -> Result<usize> {
        let mut read = 0;
        while read < buf.len() {
            let read_offset = offset
                .checked_add(read as u64)
                .context("read_up_to_at offset overflow")?;
            match file.read_at(&mut buf[read..], read_offset) {
                Ok(0) => break,
                Ok(n) => read += n,
                Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {
                    continue;
                }
                Err(error) => return Err(error.into()),
            }
        }
        Ok(read)
    }

    /// Synchronous positional write of the whole buffer, see
    /// [`LocalFile::write_at_sync_pwrite`].
    fn write_at_sync_pwrite(&self, offset: u64, buf: &[u8]) -> Result<usize> {
        #[cfg(test)]
        self.write_calls
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.file.write_all_at(buf, offset)?;
        Ok(buf.len())
    }

    fn align_down(value: u64, alignment: u64) -> u64 {
        debug_assert!(alignment.is_power_of_two());
        value & !(alignment - 1)
    }

    fn align_up(value: u64, alignment: u64) -> u64 {
        debug_assert!(alignment.is_power_of_two());
        value.saturating_add(alignment - 1) & !(alignment - 1)
    }

    /// Read at most `len` bytes (as much as possible) started at `offset`.
    ///
    /// Note the returned Bytes might be shorter than `len`.
    fn read_buffered_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        let mut buf = vec![0u8; len];
        let n = Self::read_into_at(&self.file, offset, &mut buf)?;
        buf.truncate(n);
        Ok(Bytes::from(buf))
    }

    fn read_direct_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        let size = self.file.metadata()?.len();
        if offset >= size {
            return Ok(Bytes::new());
        }

        let expected = min((size - offset) as usize, len);
        let alignment = self.alignment.offset as u64;
        let aligned_offset = Self::align_down(offset, alignment);
        let head =
            usize::try_from(offset - aligned_offset).context("read offset delta overflow")?;
        let aligned_end = Self::align_up(offset + expected as u64, alignment);
        let aligned_len = usize::try_from(aligned_end.saturating_sub(aligned_offset))
            .context("aligned read length overflow")?;
        let mut buffer = AlignedBuffer::new(aligned_len, self.alignment.memory)?;
        let got = Self::read_into_at(&self.file, aligned_offset, buffer.as_mut())?;
        if got <= head {
            return Ok(Bytes::new());
        }
        let tail = (head + expected).min(got);
        let buffer = buffer.into_sub_range(head..tail)?;
        Ok(Bytes::from_owner(buffer))
    }

    fn read_at_sync(&self, offset: u64, len: usize) -> Result<Bytes> {
        #[cfg(test)]
        self.check_read_errno()?;
        if len == 0 {
            return Ok(Bytes::new());
        }
        if self.direct_io {
            return self.read_direct_at(offset, len);
        }
        self.read_buffered_at(offset, len)
    }

    fn read_at_into_sync(&self, offset: u64, dst: &mut [u8]) -> Result<usize> {
        #[cfg(test)]
        self.check_read_errno()?;
        if dst.is_empty() {
            return Ok(0);
        }
        if self.direct_io {
            let data = self.read_direct_at(offset, dst.len())?;
            let n = data.len();
            dst[..n].copy_from_slice(&data);
            return Ok(n);
        }
        Self::read_into_at(&self.file, offset, dst)
    }

    #[cfg(test)]
    fn check_read_errno(&self) -> Result<()> {
        let errno = self.read_errno.load(std::sync::atomic::Ordering::SeqCst);
        if errno != 0 {
            return Err(std::io::Error::from_raw_os_error(errno).into());
        }
        Ok(())
    }

    fn write_at_sync(&self, offset: u64, buf: &[u8]) -> Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        if self.direct_io {
            ensure!(
                offset.is_multiple_of(self.alignment.offset as u64),
                "write_at_sync: offset {offset} is not aligned to {}",
                self.alignment.offset
            );
            ensure!(
                buf.len().is_multiple_of(self.alignment.offset),
                "write_at_sync: buf len {} is not aligned to {}",
                buf.len(),
                self.alignment.offset
            );
        }
        #[cfg(test)]
        self.write_calls
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if self.direct_io && !(buf.as_ptr() as usize).is_multiple_of(self.alignment.memory) {
            let mut aligned = AlignedBuffer::new(buf.len(), self.alignment.memory)?;
            aligned.as_mut().copy_from_slice(buf);
            self.file.write_all_at(aligned.as_ref(), offset)?;
            return Ok(buf.len());
        }
        self.file.write_all_at(buf, offset)?;
        Ok(buf.len())
    }
}

/*
 * Async read via IO URing
 */
#[cfg(feature = "io-uring")]
impl LocalFileInner {
    async fn read_buffered_at_via<S>(&self, submitter: &S, offset: u64, len: usize) -> Result<Bytes>
    where
        S: IoUringSubmitter + ?Sized,
    {
        let fd = self.file.as_raw_fd();
        let mut buf = vec![0u8; len];
        let n = io_ring::read_exact_at(submitter, fd, &mut buf, offset).await?;
        buf.truncate(n);
        Ok(Bytes::from(buf))
    }

    async fn read_direct_at_via<S>(&self, submitter: &S, offset: u64, len: usize) -> Result<Bytes>
    where
        S: IoUringSubmitter + ?Sized,
    {
        let size = self.file.metadata()?.len();
        if offset >= size {
            return Ok(Bytes::new());
        }

        let expected = min((size - offset) as usize, len);
        let alignment = self.alignment.offset as u64;
        let aligned_offset = Self::align_down(offset, alignment);
        let head =
            usize::try_from(offset - aligned_offset).context("read offset delta overflow")?;
        let aligned_end = Self::align_up(offset + expected as u64, alignment);
        let aligned_len = usize::try_from(aligned_end.saturating_sub(aligned_offset))
            .context("aligned read length overflow")?;
        let fd = self.file.as_raw_fd();

        let mut buffer = AlignedBuffer::new(aligned_len, self.alignment.memory)?;
        // For O_DIRECT, we must use aligned memory.  io_uring still requires
        // aligned buffers for O_DIRECT files, so we submit the aligned read
        // and then slice out the requested region.
        let got = io_ring::read_exact_at_aligned(
            submitter,
            fd,
            buffer.as_mut(),
            aligned_offset,
            self.alignment.memory,
        )
        .await?;

        if got <= head {
            return Ok(Bytes::new());
        }
        let tail = (head + expected).min(got);
        let buffer = buffer.into_sub_range(head..tail)?;
        Ok(Bytes::from_owner(buffer))
    }

    /// Write `buf` to an O_DIRECT file at `offset`.
    ///
    /// Both `offset` and `buf.len()` must be multiples of the file's offset alignment; an
    /// error is returned otherwise.
    ///
    /// If the caller's buffer pointer meets the file's memory alignment the write is submitted
    /// directly with no extra allocation or copy.  If the pointer is unaligned, the data is
    /// first copied into a temporary [`AlignedBuffer`] before the io_uring submission.
    async fn write_direct_at_via<S>(&self, submitter: &S, offset: u64, buf: &[u8]) -> Result<usize>
    where
        S: IoUringSubmitter + ?Sized,
    {
        ensure!(
            offset.is_multiple_of(self.alignment.offset as u64),
            "write_direct_at: offset {offset} is not aligned to {}",
            self.alignment.offset
        );
        ensure!(
            buf.len().is_multiple_of(self.alignment.offset),
            "write_direct_at: buf len {} is not aligned to {}",
            buf.len(),
            self.alignment.offset
        );

        let fd = self.file.as_raw_fd();

        if (buf.as_ptr() as usize).is_multiple_of(self.alignment.memory) {
            // Buffer pointer is already aligned — submit directly, no copy.
            Ok(
                io_ring::write_exact_at_aligned(submitter, fd, buf, offset, self.alignment.memory)
                    .await?,
            )
        } else {
            // Buffer pointer is unaligned — copy into an aligned bounce buffer first.
            let mut aligned = AlignedBuffer::new(buf.len(), self.alignment.memory)?;
            aligned.as_mut().copy_from_slice(buf);
            Ok(io_ring::write_exact_at_aligned(
                submitter,
                fd,
                aligned.as_ref(),
                offset,
                self.alignment.memory,
            )
            .await?)
        }
    }

    /// Shared implementation of `read_at` parameterised on the submitter.
    async fn read_at_via<S>(&self, submitter: &S, offset: u64, len: usize) -> Result<Bytes>
    where
        S: IoUringSubmitter + ?Sized,
    {
        #[cfg(test)]
        self.check_read_errno()?;
        if len == 0 {
            return Ok(Bytes::new());
        }
        if self.direct_io {
            return self.read_direct_at_via(submitter, offset, len).await;
        }
        self.read_buffered_at_via(submitter, offset, len).await
    }

    /// Shared implementation of `read_at_into` parameterised on the submitter.
    async fn read_at_into_via<S>(&self, submitter: &S, offset: u64, dst: &mut [u8]) -> Result<usize>
    where
        S: IoUringSubmitter + ?Sized,
    {
        #[cfg(test)]
        self.check_read_errno()?;
        if dst.is_empty() {
            return Ok(0);
        }
        let fd = self.file.as_raw_fd();

        if self.direct_io {
            let dst_ptr = dst.as_mut_ptr() as usize;
            let dst_len = dst.len();

            if dst_ptr.is_multiple_of(self.alignment.memory)
                && dst_len.is_multiple_of(self.alignment.offset)
                && offset.is_multiple_of(self.alignment.offset as u64)
            {
                // if dst is already aligned, just read into dst
                Ok(io_ring::read_exact_at(submitter, fd, dst, offset).await?)
            } else {
                // if dst not aligned, we need allocate an aligned buffer
                // and copy into dst instead.
                let data = self
                    .read_direct_at_via(submitter, offset, dst.len())
                    .await?;
                let n = data.len();
                dst[..n].copy_from_slice(&data);
                Ok(n)
            }
        } else {
            Ok(io_ring::read_exact_at(submitter, fd, dst, offset).await?)
        }
    }

    /// Shared implementation of `write_at` parameterised on the submitter.
    async fn write_at_via<S>(&self, submitter: &S, offset: u64, buf: &[u8]) -> Result<usize>
    where
        S: IoUringSubmitter + ?Sized,
    {
        if buf.is_empty() {
            return Ok(0);
        }
        if self.direct_io {
            return self.write_direct_at_via(submitter, offset, buf).await;
        }

        self.write_buffered_at_via(submitter, offset, buf).await
    }

    /// Shared implementation of `write_bytes_at` parameterised on the submitter.
    async fn write_bytes_at_via<S>(&self, submitter: &S, offset: u64, data: &Bytes) -> Result<usize>
    where
        S: IoUringSubmitter + ?Sized,
    {
        if data.is_empty() {
            return Ok(0);
        }
        if self.direct_io {
            return self.write_direct_at_via(submitter, offset, data).await;
        }

        self.write_buffered_at_via(submitter, offset, data).await
    }

    async fn write_buffered_at_via<S>(
        &self,
        submitter: &S,
        offset: u64,
        buf: &[u8],
    ) -> Result<usize>
    where
        S: IoUringSubmitter + ?Sized,
    {
        if buf.len() <= BUFFERED_PWRITE_FAST_PATH_MAX {
            // Tradeoff: this is a synchronous syscall inside async code. It avoids
            // io_uring submit/completion overhead for 4 KiB data writes and tiny
            // index appends, while direct I/O and larger writes stay on io_uring.
            #[cfg(test)]
            self.write_calls
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.file.write_all_at(buf, offset)?;
            return Ok(buf.len());
        }

        let fd = self.file.as_raw_fd();
        Ok(
            io_ring::write_exact_at_aligned(submitter, fd, buf, offset, self.alignment.memory)
                .await?,
        )
    }
}

impl BlockingRead for LocalFile {
    /// Synchronous positional read into `dst` for callers already executing on
    /// a dedicated blocking pool thread.
    fn read_at_into_sync(&self, offset: u64, dst: &mut [u8]) -> Result<usize> {
        self.inner.read_at_into_sync(offset, dst)
    }
}

#[async_trait]
impl VirtualFile for LocalFile {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        if len == 0 {
            return Ok(Bytes::new());
        }
        self.offload("read_at", move |inner| inner.read_at_sync(offset, len))
            .await
    }

    fn as_any(&self) -> Option<&dyn std::any::Any> {
        Some(self)
    }

    fn into_blocking_read(self: Arc<Self>) -> Option<Arc<dyn BlockingRead>> {
        Some(self)
    }

    /// TODO: this blocks the calling thread for the duration of the `pread`.
    /// It cannot be offloaded with [`tokio::task::spawn_blocking`] because the
    /// closure would have to capture `dst: &mut [u8]`, which does not satisfy
    /// `spawn_blocking`'s `'static` bound; and because a `spawn_blocking` task
    /// cannot be cancelled,
    /// a raw-pointer workaround would let the blocking write outlive a dropped
    /// future and scribble over freed memory. Making this properly async needs
    /// either an ownership-passing variant of the trait method (hand the buffer
    /// in and get it back, like `tokio-uring` does) or `block_in_place` gated
    /// on the runtime flavor.
    async fn read_at_into(&self, offset: u64, dst: &mut [u8]) -> Result<usize> {
        self.inner.read_at_into_sync(offset, dst)
    }

    /// TODO: blocks the calling thread — see [`Self::read_at_into`] for why the
    /// borrowed `buf` keeps this off `spawn_blocking`. Callers that already own
    /// their payload should prefer [`Self::write_bytes_at`], which does offload.
    async fn write_at(&self, offset: u64, buf: &[u8]) -> Result<usize> {
        self.inner.write_at_sync(offset, buf)
    }

    async fn write_bytes_at(&self, offset: u64, data: Bytes) -> Result<usize> {
        if data.is_empty() {
            return Ok(0);
        }
        self.offload("write_bytes_at", move |inner| {
            inner.write_at_sync(offset, &data)
        })
        .await
    }

    #[cfg(feature = "io-uring")]
    fn read_at_with_ctx<'a>(
        &'a self,
        ctx: IoCtx<'a>,
        offset: u64,
        len: usize,
    ) -> LocalBoxFuture<'a, Result<Bytes>> {
        Box::pin(self.inner.read_at_via(ctx.ring(), offset, len))
    }

    #[cfg(feature = "io-uring")]
    fn read_at_into_with_ctx<'a>(
        &'a self,
        ctx: IoCtx<'a>,
        offset: u64,
        dst: &'a mut [u8],
    ) -> LocalBoxFuture<'a, Result<usize>> {
        Box::pin(self.inner.read_at_into_via(ctx.ring(), offset, dst))
    }

    #[cfg(feature = "io-uring")]
    fn write_at_with_ctx<'a>(
        &'a self,
        ctx: IoCtx<'a>,
        offset: u64,
        data: &'a [u8],
    ) -> LocalBoxFuture<'a, Result<usize>> {
        Box::pin(self.inner.write_at_via(ctx.ring(), offset, data))
    }

    #[cfg(feature = "io-uring")]
    fn write_bytes_at_with_ctx<'a>(
        &'a self,
        ctx: IoCtx<'a>,
        offset: u64,
        data: Bytes,
    ) -> LocalBoxFuture<'a, Result<usize>> {
        Box::pin(async move {
            self.inner
                .write_bytes_at_via(ctx.ring(), offset, &data)
                .await
        })
    }

    /// Deliberately inline: this is a bare `fstat`, served from the cached
    /// inode with no I/O, and callers hit it often enough (LSMT stack open,
    /// cache-store size refresh) that a `spawn_blocking` round trip would cost
    /// more than the syscall it offloads.
    async fn size(&self) -> Result<u64> {
        Ok(self.inner.file.metadata()?.len())
    }

    /// Offloaded: `ftruncate` is cheap when growing a sparse file, but a shrink
    /// has to invalidate page cache and free extents while holding the inode
    /// lock exclusively, so it can queue behind in-flight writeback or a
    /// journal commit. It is never on the per-I/O path here (only LSMT
    /// create/resize), so the offload is free.
    async fn truncate(&self, size: u64) -> Result<()> {
        self.offload("truncate", move |inner| {
            inner.file.set_len(size)?;
            Ok(())
        })
        .await
    }

    /// Offloaded: `fsync` has unbounded latency — it waits for writeback of
    /// every dirty page plus a device flush.
    async fn sync(&self) -> Result<()> {
        self.offload("sync", |inner| {
            inner.file.sync_all()?;
            Ok(())
        })
        .await
    }

    async fn seek_data(&self, offset: u64) -> Result<Option<u64>> {
        let fd = self.inner.file.as_raw_fd();
        let off = LocalFileInner::to_off_t(offset)?;
        let result = unsafe { libc::lseek(fd, off, libc::SEEK_DATA) };
        if result < 0 {
            let err = Errno::last();
            if err == Errno::ENXIO {
                return Ok(None);
            }
            return Err(err.into());
        }
        let val = u64::try_from(result)
            .context(format!("seek_data returned negative offset {result}"))?;
        Ok(Some(val))
    }

    async fn seek_hole(&self, offset: u64) -> Result<Option<u64>> {
        let fd = self.inner.file.as_raw_fd();
        let off = LocalFileInner::to_off_t(offset)?;
        let result = unsafe { libc::lseek(fd, off, libc::SEEK_HOLE) };
        if result < 0 {
            let err = Errno::last();
            if err == Errno::ENXIO {
                return Ok(None);
            }
            return Err(err.into());
        }
        let val = u64::try_from(result)
            .context(format!("seek_hole returned negative offset {result}"))?;
        Ok(Some(val))
    }

    /// Offloaded: releasing space is real filesystem work — on Linux, freeing
    /// extents plus a journal commit — not a hint, and it sits on a
    /// guest-triggerable path: a guest `fstrim` reaches here in a loop from
    /// `LSMTFile::discard_range`. Inline it would stall every in-flight I/O on
    /// the ublk queue thread.
    ///
    /// The yield point this adds only widens an existing window:
    /// `discard_range` takes the index write lock *after* this call returns, so
    /// a concurrent read can already resolve through the pre-discard mapping.
    /// What it finds there is unspecified — Linux's punch zeroes the range,
    /// macOS's `F_PUNCHHOLE` does not — but a read racing an in-flight discard
    /// has no defined result either way.
    async fn discard(&self, offset: u64, len: u64) -> Result<()> {
        if len == 0 {
            return Ok(());
        }
        // A hint about space only: it makes no promise that the range reads back
        // as zeros, and a range too small to cover a block releases nothing and
        // still succeeds. Real syscall failures are still propagated, unlike the
        // eviction hints below.
        self.offload("discard", move |inner| {
            sys::release_space_hint(inner.file.as_fd(), offset, len)
                .with_context(|| format!("discard {len} bytes at offset {offset}"))
        })
        .await
    }

    async fn preallocate(&self, offset: u64, len: u64) -> Result<bool> {
        if len == 0 {
            return Ok(true);
        }
        self.offload(
            "preallocate",
            move |inner| match sys::preallocate_extending(inner.file.as_fd(), offset, len) {
                Ok(()) => Ok(true),
                Err(err) if err.is_unsupported() => Ok(false),
                Err(err) => {
                    Err(err).with_context(|| format!("preallocate {len} bytes at offset {offset}"))
                }
            },
        )
        .await
    }

    async fn start_writeback(&self, offset: u64, len: u64) -> Result<bool> {
        if len == 0 {
            return Ok(true);
        }
        if self.inner.direct_io {
            return Ok(false);
        }
        self.offload("start_writeback", move |inner| {
            match sys::start_writeback(inner.file.as_fd(), offset, len) {
                Ok(()) => Ok(true),
                Err(err) if err.is_unsupported() => Ok(false),
                Err(err) => Err(err)
                    .with_context(|| format!("start_writeback {len} bytes at offset {offset}")),
            }
        })
        .await
    }

    /// Offloaded: dropping page-cache residency is advisory, but servicing it
    /// still walks the cache over the range and can queue behind writeback of
    /// any dirty page it finds. No caller is on a hot path — the only in-tree
    /// ones are the ZFile checksum/decompress retry branches — so the offload
    /// costs nothing. Awaiting it keeps the ordering those retries rely on: the
    /// eviction completes before the range is re-read.
    async fn evict_range(&self, offset: u64, len: u64) -> Result<()> {
        self.offload("evict_range", move |inner| {
            match sys::evict_page_cache(inner.file.as_fd(), offset, len) {
                // Advisory, so an unsupported platform is not a failure: dropping
                // cache residency never changes what a read returns. It has to be
                // swallowed rather than propagated because `zfile` calls
                // `evict_range`/`evict_all` with `?` while writing, so turning "this
                // platform has no posix_fadvise" into an error would break ZFile
                // writes on macOS outright. Real errno failures still propagate.
                Err(err) if err.is_unsupported() => Ok(()),
                other => other.map_err(Into::into),
            }
        })
        .await
    }

    /// Offloaded for the same reason as [`Self::evict_range`], and more so:
    /// `len == 0` means "to end of file", so this walks the page cache of an
    /// entire layer file.
    async fn evict_all(&self) -> Result<()> {
        // A zero length means "through end of file". Unsupported is swallowed for
        // the same reason as in `evict_range`.
        self.offload("evict_all", |inner| {
            match sys::evict_page_cache(inner.file.as_fd(), 0, 0) {
                Err(err) if err.is_unsupported() => Ok(()),
                other => other.map_err(Into::into),
            }
        })
        .await
    }

    async fn fgetxattr(&self, name: &str) -> Result<Vec<u8>> {
        let cname = CString::new(name).context("xattr name contains interior NUL byte")?;
        sys::fgetxattr(self.inner.file.as_fd(), &cname).with_context(|| format!("fgetxattr {name}"))
    }

    async fn flistxattr(&self) -> Result<Vec<String>> {
        sys::flistxattr(self.inner.file.as_fd()).context("flistxattr")
    }

    async fn fsetxattr(&self, name: &str, value: &[u8], flags: i32) -> Result<()> {
        let cname = CString::new(name).context("xattr name contains interior NUL byte")?;
        sys::fsetxattr(self.inner.file.as_fd(), &cname, value, flags)
            .with_context(|| format!("fsetxattr {name}"))
    }

    async fn fremovexattr(&self, name: &str) -> Result<()> {
        let cname = CString::new(name).context("xattr name contains interior NUL byte")?;
        sys::fremovexattr(self.inner.file.as_fd(), &cname)
            .with_context(|| format!("fremovexattr {name}"))
    }
}

#[derive(Clone)]
pub(crate) struct LocalLower {
    current: Arc<RwLock<LocalLowerState>>,
    size: u64,
}

struct LocalLowerState {
    file: LocalFile,
    next_attempt: Instant,
}

fn errno(error: &anyhow::Error) -> Option<i32> {
    error.downcast_ref::<std::io::Error>()?.raw_os_error()
}

fn disconnected(error: &anyhow::Error) -> bool {
    matches!(errno(error), Some(libc::ENOTCONN | libc::ESTALE))
}

impl LocalLower {
    fn open_file(path: &Path, direct_io: bool) -> Result<(LocalFile, u64)> {
        let file = LocalFile::builder()
            .write(false)
            .create(false)
            .direct_io(direct_io)
            .open(path)?;
        let size = file.inner.file.metadata()?.len();
        Ok((file, size))
    }

    pub(crate) fn open(path: &Path, direct_io: bool) -> Result<Self> {
        let (file, size) = Self::open_file(path, direct_io)?;
        Ok(Self {
            current: Arc::new(RwLock::new(LocalLowerState {
                file,
                next_attempt: Instant::now(),
            })),
            size,
        })
    }

    fn file(&self) -> LocalFile {
        self.current.read().file.clone_handle()
    }

    #[cfg(test)]
    pub(crate) fn set_read_errno(&self, errno: i32) {
        self.file()
            .inner
            .read_errno
            .store(errno, std::sync::atomic::Ordering::SeqCst);
    }

    fn try_reopen(&self, failed: &LocalFile, deadline: Instant) -> Result<Option<Instant>> {
        // Serialize reopens while ordinary readers can still clone the current handle.
        let current = self
            .current
            .try_upgradable_read_until(deadline)
            .context("timed out waiting to reopen disconnected lower")?;
        let now = Instant::now();
        ensure!(now < deadline, "timed out reopening disconnected lower");
        if !Arc::ptr_eq(&current.file.inner, &failed.inner) {
            return Ok(None);
        }
        if now < current.next_attempt {
            return Ok(Some(current.next_attempt.min(deadline)));
        }

        let path = failed.path();
        let opened = Self::open_file(path, failed.inner.direct_io).and_then(|(file, size)| {
            ensure!(
                size == self.size,
                "lower file size changed for {}: expected {}, got {size}",
                path.display(),
                self.size
            );
            Ok(file)
        });

        // The guard keeps the failed handle current, so even a late open can
        // serve other readers after the initiating read has timed out.
        let mut current = RwLockUpgradableReadGuard::upgrade(current);
        current.next_attempt = Instant::now() + REOPEN_RETRY_DELAY;
        match opened {
            Ok(file) => {
                current.file = file;
                drop(current);
                tracing::info!(path = %path.display(), "reopened disconnected lower");
                Ok(None)
            }
            Err(error) if disconnected(&error) || errno(&error) == Some(libc::ENOENT) => {
                Ok(Some(current.next_attempt.min(deadline)))
            }
            Err(error) => Err(error),
        }
    }

    async fn reopen(&self, failed: LocalFile, deadline: &mut Option<Instant>) -> Result<()> {
        let deadline = *deadline.get_or_insert_with(|| Instant::now() + REOPEN_TIMEOUT);
        let retry = async {
            loop {
                let lower = self.clone();
                let file = failed.clone_handle();
                let retry_at =
                    tokio::task::spawn_blocking(move || lower.try_reopen(&file, deadline))
                        .await??;
                let Some(retry_at) = retry_at else {
                    return Ok(());
                };
                tokio::time::sleep_until(retry_at.into()).await;
            }
        };
        tokio::time::timeout_at(deadline.into(), retry)
            .await
            .context("timed out reopening disconnected lower")?
    }

    async fn read_bytes(&self, reader: impl FileReader, offset: u64, len: usize) -> Result<Bytes> {
        let mut deadline = None;
        loop {
            let file = self.file();
            match reader.read_bytes(&file, offset, len).await {
                Err(error) if disconnected(&error) => self.reopen(file, &mut deadline).await?,
                result => return result,
            }
        }
    }

    async fn read_into(
        &self,
        reader: impl FileReader,
        offset: u64,
        dst: &mut [u8],
    ) -> Result<usize> {
        let mut deadline = None;
        loop {
            let file = self.file();
            match reader.read(&file, offset, dst).await {
                Err(error) if disconnected(&error) => self.reopen(file, &mut deadline).await?,
                result => return result,
            }
        }
    }
}

impl BlockingRead for LocalLower {
    fn read_at_into_sync(&self, offset: u64, dst: &mut [u8]) -> Result<usize> {
        let mut deadline = None;
        loop {
            let file = self.file();
            match file.read_at_into_sync(offset, dst) {
                Err(error) if disconnected(&error) => {
                    let deadline = *deadline.get_or_insert_with(|| Instant::now() + REOPEN_TIMEOUT);
                    while let Some(retry_at) = self.try_reopen(&file, deadline)? {
                        std::thread::sleep(retry_at.saturating_duration_since(Instant::now()));
                    }
                }
                result => return result,
            }
        }
    }
}

#[async_trait]
impl VirtualFile for LocalLower {
    fn into_blocking_read(self: Arc<Self>) -> Option<Arc<dyn BlockingRead>> {
        Some(self)
    }

    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        self.read_bytes(DirectRead, offset, len).await
    }

    async fn read_at_into(&self, offset: u64, dst: &mut [u8]) -> Result<usize> {
        self.read_into(DirectRead, offset, dst).await
    }

    #[cfg(feature = "io-uring")]
    fn read_at_with_ctx<'a>(
        &'a self,
        ctx: IoCtx<'a>,
        offset: u64,
        len: usize,
    ) -> LocalBoxFuture<'a, Result<Bytes>> {
        Box::pin(self.read_bytes(CtxRead { ctx }, offset, len))
    }

    #[cfg(feature = "io-uring")]
    fn read_at_into_with_ctx<'a>(
        &'a self,
        ctx: IoCtx<'a>,
        offset: u64,
        dst: &'a mut [u8],
    ) -> LocalBoxFuture<'a, Result<usize>> {
        Box::pin(self.read_into(CtxRead { ctx }, offset, dst))
    }

    async fn size(&self) -> Result<u64> {
        Ok(self.size)
    }

    async fn write_at(&self, _offset: u64, _data: &[u8]) -> Result<usize> {
        anyhow::bail!("local lower is read-only")
    }

    async fn sync(&self) -> Result<()> {
        self.file().sync().await
    }

    async fn seek_data(&self, offset: u64) -> Result<Option<u64>> {
        self.file().seek_data(offset).await
    }

    async fn seek_hole(&self, offset: u64) -> Result<Option<u64>> {
        self.file().seek_hole(offset).await
    }

    async fn evict_range(&self, offset: u64, len: u64) -> Result<()> {
        self.file().evict_range(offset, len).await
    }

    async fn evict_all(&self) -> Result<()> {
        self.file().evict_all().await
    }

    async fn fgetxattr(&self, name: &str) -> Result<Vec<u8>> {
        self.file().fgetxattr(name).await
    }

    async fn flistxattr(&self) -> Result<Vec<String>> {
        self.file().flistxattr().await
    }

    async fn fsetxattr(&self, name: &str, value: &[u8], flags: i32) -> Result<()> {
        self.file().fsetxattr(name, value, flags).await
    }

    async fn fremovexattr(&self, name: &str) -> Result<()> {
        self.file().fremovexattr(name).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use storage_util::AlignedBuffer;
    use tempfile::{NamedTempFile, TempDir};

    #[tokio::test]
    async fn disconnected_lower_waits_for_remount_and_preserves_direct_io() -> Result<()> {
        let temp = TempDir::new()?;
        let path = temp.path().join("lower");
        let hidden = temp.path().join("hidden");
        std::fs::write(&path, [0x37; 4096])?;
        let lower = LocalLower::open(&path, true)?;
        std::fs::rename(&path, &hidden)?;
        lower.set_read_errno(libc::ENOTCONN);
        let mut dst = [0; 4];
        let (bytes, count, ()) = tokio::try_join!(
            lower.read_at(1, 4),
            lower.read_at_into(5, &mut dst),
            async {
                tokio::time::sleep(Duration::from_millis(20)).await;
                Ok(std::fs::rename(hidden, path)?)
            }
        )?;
        assert_eq!(bytes.as_ref(), &[0x37; 4]);
        assert_eq!(count, dst.len());
        assert_eq!(dst, [0x37; 4]);
        assert!(!lower.file().is_buffered());
        Ok(())
    }

    #[tokio::test]
    async fn lower_only_reopens_on_disconnect() -> Result<()> {
        let temp = TempDir::new()?;
        let path = temp.path().join("lower");
        std::fs::write(&path, b"original")?;
        let lower = LocalLower::open(&path, false)?;
        let original = lower.file();
        for code in [libc::EIO, libc::ENOENT, libc::EACCES] {
            lower.set_read_errno(code);
            assert_eq!(errno(&lower.read_at(0, 4).await.unwrap_err()), Some(code));
            assert!(Arc::ptr_eq(&original.inner, &lower.file().inner));
        }
        lower.set_read_errno(libc::ENOTCONN);
        assert_eq!(lower.read_at(0, 8).await?, &b"original"[..]);
        assert!(!Arc::ptr_eq(&original.inner, &lower.file().inner));
        Ok(())
    }

    #[tokio::test]
    async fn disconnected_lower_rejects_size_change() -> Result<()> {
        let temp = TempDir::new()?;
        let path = temp.path().join("lower");
        std::fs::write(&path, b"original")?;
        let lower = LocalLower::open(&path, false)?;
        let original = lower.file();
        std::fs::rename(&path, temp.path().join("old"))?;
        std::fs::write(&path, b"new")?;
        lower.set_read_errno(libc::ENOTCONN);

        let error = lower.read_at(0, 3).await.unwrap_err();
        assert!(error.to_string().contains("size changed"), "{error:#}");
        assert!(Arc::ptr_eq(&original.inner, &lower.file().inner));
        assert_eq!(lower.size().await?, 8);
        Ok(())
    }

    #[test]
    fn concurrent_lower_readers_share_failed_reopen() -> Result<()> {
        let temp = NamedTempFile::new()?;
        let lower = LocalLower::open(temp.path(), false)?;
        let failed = lower.file();
        temp.close()?;
        let deadline = Instant::now() + REOPEN_TIMEOUT;
        std::thread::scope(|scope| {
            let other = scope.spawn(|| lower.try_reopen(&failed, deadline));
            let retry_at = lower.try_reopen(&failed, deadline)?;
            assert!(retry_at.is_some());
            assert_eq!(other.join().unwrap()?, retry_at);
            Ok(())
        })
    }

    #[tokio::test]
    async fn lower_throttles_repeated_disconnects_across_handles() -> Result<()> {
        let temp = NamedTempFile::new()?;
        let lower = LocalLower::open(temp.path(), false)?;
        let failed = lower.file();
        lower.set_read_errno(libc::ESTALE);
        let start = Instant::now();
        lower.read_at_into_sync(0, &mut [0])?;
        let reopened = lower.file();
        assert!(!Arc::ptr_eq(&failed.inner, &reopened.inner));
        assert_eq!(lower.try_reopen(&failed, start + REOPEN_TIMEOUT)?, None);

        lower.set_read_errno(libc::ESTALE);
        lower.read_at(0, 1).await?;
        assert!(start.elapsed() >= REOPEN_RETRY_DELAY);
        assert!(!Arc::ptr_eq(&reopened.inner, &lower.file().inner));
        Ok(())
    }

    #[test]
    fn lower_skips_reopen_after_deadline() -> Result<()> {
        let temp = NamedTempFile::new()?;
        let lower = LocalLower::open(temp.path(), false)?;
        let failed = lower.file();
        let result = lower.try_reopen(&failed, Instant::now());
        assert!(result.unwrap_err().to_string().contains("timed out"));
        assert!(Arc::ptr_eq(&failed.inner, &lower.file().inner));
        Ok(())
    }

    #[cfg(feature = "io-uring")]
    #[tokio::test]
    #[ignore = "requires a host with io-uring enabled; run explicitly with --ignored"]
    async fn disconnected_lower_reopens_for_io_uring_reads() -> Result<()> {
        use storage_util::io_ring::{AsyncIoRing, AsyncIoRingBuilder};

        let ring: AsyncIoRing = AsyncIoRingBuilder::new().sqe_entries(16).build()?;
        let ctx = IoCtx::new(&ring);
        let temp = TempDir::new()?;
        let path = temp.path().join("lower");
        std::fs::write(&path, b"abcdefgh")?;
        let lower = LocalLower::open(&path, false)?;
        let read = async {
            lower.set_read_errno(libc::ENOTCONN);
            assert_eq!(lower.read_at_with_ctx(ctx, 1, 4).await?, &b"bcde"[..]);
            lower.set_read_errno(libc::ESTALE);
            let mut dst = [0; 4];
            assert_eq!(lower.read_at_into_with_ctx(ctx, 2, &mut dst).await?, 4);
            assert_eq!(&dst, b"cdef");
            Ok(())
        };
        let completion = ring.handle_completion();
        tokio::pin!(read, completion);
        let mut submit = tokio::time::interval(Duration::from_millis(1));
        loop {
            tokio::select! {
                result = &mut read => return result,
                result = &mut completion => panic!("io-uring completion loop exited: {result:?}"),
                _ = submit.tick() => { ring.borrow().submit()?; }
            }
        }
    }

    /// Open a fresh O_DIRECT file at `path` (truncated).
    fn open_direct_io_file(path: impl AsRef<std::path::Path>) -> LocalFile {
        LocalFile::builder()
            .direct_io(true)
            .truncate(true)
            .open(path)
            .expect("open direct-io file")
    }

    #[tokio::test]
    async fn test_local_file_write_at_preserves_offset_semantics() {
        let temp = TempDir::new().expect("tempdir");
        let path = temp.path().join("offset.bin");
        let file = LocalFile::new(&path).expect("create local file");

        file.write_at(4096, &[0x22; 512])
            .await
            .expect("write high offset");
        file.write_at(0, &[0x11; 512])
            .await
            .expect("write low offset");
        file.sync().await.expect("sync local file");

        let head = file.read_at(0, 512).await.expect("read head");
        assert_eq!(head.as_ref(), &[0x11; 512]);

        let tail = file.read_at(4096, 512).await.expect("read tail");
        assert_eq!(tail.as_ref(), &[0x22; 512]);

        let meta = std::fs::metadata(&path).expect("stat written file");
        assert!(
            meta.len() >= 4096 + 512,
            "file size should include the higher-offset write"
        );
    }

    #[tokio::test]
    async fn test_local_file_small_buffered_write_at() {
        let temp = TempDir::new().expect("tempdir");
        let path = temp.path().join("small-write-at.bin");
        let file = LocalFile::new(&path).expect("create local file");

        let payload = vec![0x5A; BUFFERED_PWRITE_FAST_PATH_MAX];
        let written = file
            .write_at(128, &payload)
            .await
            .expect("small buffered write_at");
        assert_eq!(written, payload.len());

        let got = file.read_at(128, payload.len()).await.expect("read back");
        assert_eq!(got.as_ref(), payload.as_slice());
    }

    #[tokio::test]
    async fn test_local_file_small_buffered_write_bytes_at() {
        let temp = TempDir::new().expect("tempdir");
        let path = temp.path().join("small-write-bytes-at.bin");
        let file = LocalFile::new(&path).expect("create local file");

        let payload = Bytes::from(vec![0x6B; 257]);
        let written = file
            .write_bytes_at(64, payload.clone())
            .await
            .expect("small buffered write_bytes_at");
        assert_eq!(written, payload.len());

        let got = file.read_at(64, payload.len()).await.expect("read back");
        assert_eq!(got.as_ref(), payload.as_ref());
    }

    #[tokio::test]
    async fn test_local_file_large_buffered_write_at() {
        let temp = TempDir::new().expect("tempdir");
        let path = temp.path().join("large-write-at.bin");
        let file = LocalFile::new(&path).expect("create local file");

        let payload = vec![0x7C; BUFFERED_PWRITE_FAST_PATH_MAX + 1];
        let written = file
            .write_at(0, &payload)
            .await
            .expect("large buffered write_at");
        assert_eq!(written, payload.len());

        let got = file.read_at(0, payload.len()).await.expect("read back");
        assert_eq!(got.as_ref(), payload.as_slice());
    }

    /// A device-aligned buffer pointer takes the fast path (no copy inside
    /// `write_direct_at`).  We verify the data round-trips correctly.
    #[tokio::test]
    async fn test_write_direct_at_aligned_ptr_fast_path() {
        let temp = TempDir::new().expect("tempdir");
        let path = temp.path().join("aligned.bin");
        let file = open_direct_io_file(&path);

        // Use the file's memory and offset limits for the no-copy path.
        let alignment = file.inner.alignment;
        let mut wbuf = AlignedBuffer::new(alignment.offset, alignment.memory).expect("alloc");
        wbuf.as_mut().fill(0xAB);
        file.write_at(0, wbuf.as_ref())
            .await
            .expect("aligned write");

        let got = file.read_at(0, alignment.offset).await.expect("read back");
        assert_eq!(got.as_ref(), vec![0xAB; alignment.offset]);
    }

    /// An unaligned buffer pointer triggers the bounce-buffer copy path inside
    /// `write_direct_at`.  We synthesise a guaranteed-unaligned pointer by
    /// shifting an aligned allocation by one byte.
    #[tokio::test]
    async fn test_write_direct_at_unaligned_ptr_bounce() {
        let temp = TempDir::new().expect("tempdir");
        let path = temp.path().join("bounce.bin");
        let file = open_direct_io_file(&path);

        // Shift the aligned base by one byte while preserving an aligned length.
        let alignment = file.inner.alignment;
        let mut wbuf = AlignedBuffer::new(alignment.offset + 1, alignment.memory).expect("alloc");
        wbuf.as_mut().fill(0xCD);
        let unaligned = wbuf
            .into_sub_range(1..alignment.offset + 1)
            .expect("sub-range");
        assert_ne!(
            unaligned.as_ref().as_ptr() as usize % alignment.memory,
            0,
            "pointer must be unaligned for this test to be meaningful"
        );

        file.write_at(0, unaligned.as_ref())
            .await
            .expect("unaligned-ptr write via bounce buffer");

        let got = file.read_at(0, alignment.offset).await.expect("read back");
        assert_eq!(got.as_ref(), vec![0xCD; alignment.offset]);
    }

    /// `write_at` on a direct-IO file must reject an offset that is not a
    /// multiple of the file's offset alignment.
    #[tokio::test]
    async fn test_write_direct_at_unaligned_offset_rejected() {
        let temp = TempDir::new().expect("tempdir");
        let path = temp.path().join("bad_offset.bin");
        let file = open_direct_io_file(&path);

        let err = file
            .write_at(1, &[0u8; 512])
            .await
            .expect_err("unaligned offset must be rejected");
        let msg = format!("{err}");
        assert!(
            msg.contains("not aligned"),
            "error should mention alignment, got: {msg}"
        );
    }

    /// `write_at` on a direct-IO file must reject a buffer whose length is not
    /// a multiple of the file's offset alignment.
    #[tokio::test]
    async fn test_write_direct_at_unaligned_len_rejected() {
        let temp = TempDir::new().expect("tempdir");
        let path = temp.path().join("bad_len.bin");
        let file = open_direct_io_file(&path);

        let err = file
            .write_at(0, &[0u8; 100])
            .await
            .expect_err("unaligned length must be rejected");
        let msg = format!("{err}");
        assert!(
            msg.contains("not aligned"),
            "error should mention alignment, got: {msg}"
        );
    }

    /// `write_bytes_at` on a direct-IO file dispatches through the same
    /// `write_direct_at` path and must round-trip correctly.
    #[tokio::test]
    async fn test_write_bytes_at_direct_io() {
        let temp = TempDir::new().expect("tempdir");
        let path = temp.path().join("bytes_at.bin");
        let file = open_direct_io_file(&path);

        let alignment = file.inner.alignment;
        let data = bytes::Bytes::from(vec![0xBB_u8; alignment.offset]);
        file.write_bytes_at(0, data).await.expect("write_bytes_at");

        let got = file.read_at(0, alignment.offset).await.expect("read back");
        assert_eq!(got.as_ref(), vec![0xBB; alignment.offset]);
    }

    /// Lower-layer reads may begin and end inside a device sector, including EOF.
    #[tokio::test]
    async fn test_direct_io_read_subsector_ranges() {
        let temp = TempDir::new().unwrap();
        let path = temp.path().join("lower.bin");
        let data: Vec<u8> = (0..8704).map(|i| (i % 251) as u8).collect();
        std::fs::write(&path, &data).unwrap();
        let file = LocalFile::builder()
            .write(false)
            .create(false)
            .direct_io(true)
            .open(&path)
            .unwrap();

        for (offset, len) in [(512, 512), (4095, 513), (8193, 1024), (8704, 512)] {
            let end = (offset + len).min(data.len());
            let expected = &data[offset..end];
            assert_eq!(file.read_at(offset as u64, len).await.unwrap(), expected);
            let mut dst = vec![0xFF; len + 1];
            let n = file
                .read_at_into(offset as u64, &mut dst[1..])
                .await
                .unwrap();
            assert_eq!(&dst[1..1 + n], expected);
            assert!(dst[1 + n..].iter().all(|&byte| byte == 0xFF));
        }
    }

    #[cfg(feature = "io-uring")]
    #[test]
    #[ignore = "requires a host with io-uring enabled; run explicitly with --ignored"]
    fn test_direct_io_context_alignment() {
        use storage_util::io_ring::{AsyncIoRing, AsyncIoRingBuilder, URING};

        let ring: AsyncIoRing = AsyncIoRingBuilder::new().build().unwrap();
        assert!(URING.with(|slot| slot.set(ring.clone())).is_ok());
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .on_thread_park(|| {
                URING.with(|slot| slot.get().unwrap().borrow().submit().unwrap());
            })
            .build()
            .unwrap();
        tokio::task::LocalSet::new().block_on(&runtime, async {
            let run = async {
                let temp = TempDir::new().unwrap();
                let path = temp.path().join("uring.bin");
                let data: Vec<u8> = (0..8704).map(|i| (i % 251) as u8).collect();
                std::fs::write(&path, &data).unwrap();
                let file = LocalFile::builder()
                    .create(false)
                    .direct_io(true)
                    .open(&path)
                    .unwrap();
                let ctx = IoCtx::new(&ring);
                for (offset, len) in [(512, 512), (4095, 513), (8193, 1024)] {
                    let expected = &data[offset..(offset + len).min(data.len())];
                    assert_eq!(
                        file.read_at_with_ctx(ctx, offset as u64, len)
                            .await
                            .unwrap(),
                        expected
                    );
                    // 512-aligned memory still requires a bounce on a 4K device.
                    let mut dst = AlignedBuffer::new(len, 512).unwrap();
                    let n = file
                        .read_at_into_with_ctx(ctx, offset as u64, dst.as_mut())
                        .await
                        .unwrap();
                    assert_eq!(&dst.as_ref()[..n], expected);
                }
                let mut aligned = AlignedBuffer::new(4096, 4096).unwrap();
                aligned.as_mut().fill(0xAB);
                assert_eq!(
                    file.write_at_with_ctx(ctx, 0, aligned.as_ref())
                        .await
                        .unwrap(),
                    4096
                );
                let mut bounce = AlignedBuffer::new(4097, 4096).unwrap();
                bounce.as_mut().fill(0xCD);
                assert_eq!(
                    file.write_at_with_ctx(ctx, 4096, &bounce.as_ref()[1..])
                        .await
                        .unwrap(),
                    4096
                );
                assert_eq!(
                    file.read_at_with_ctx(ctx, 0, 4096).await.unwrap().as_ref(),
                    &[0xAB; 4096]
                );
                assert_eq!(
                    file.read_at_with_ctx(ctx, 4096, 4096)
                        .await
                        .unwrap()
                        .as_ref(),
                    &[0xCD; 4096]
                );
            };
            tokio::select! {
                result = tokio::time::timeout(std::time::Duration::from_secs(30), run) => {
                    result.expect("io-uring test timed out");
                }
                result = ring.handle_completion() => panic!("io-uring stopped: {result:?}"),
            }
        });
    }

    #[tokio::test]
    async fn test_local_file_read_empty() {
        let tmp = NamedTempFile::new().expect("create temp");
        let path = tmp.path().to_path_buf();
        drop(tmp);

        let file = LocalFile::new(&path).unwrap();
        let data = file.read_at(0, 100).await.unwrap();
        assert_eq!(data.len(), 0);
    }

    #[tokio::test]
    async fn test_local_file_sync() {
        let tmp = NamedTempFile::new().expect("create temp");
        let path = tmp.path().to_path_buf();
        drop(tmp);

        let file = LocalFile::new(&path).unwrap();
        file.write_at(0, &[0xAA; 512]).await.unwrap();
        file.sync().await.unwrap();

        let data = file.read_at(0, 512).await.unwrap();
        assert_eq!(data.as_ref(), &[0xAA; 512]);
    }
}
