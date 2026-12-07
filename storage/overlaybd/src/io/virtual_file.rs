// src/core/fs.rs

use anyhow::{bail, Context, Result};
use async_trait::async_trait;
use bytes::Bytes;
use ring::digest::{Context as Sha256Context, SHA256};
#[cfg(feature = "io-uring")]
use std::future::Future;
#[cfg(feature = "io-uring")]
use std::pin::Pin;
use std::sync::Arc;

#[cfg(feature = "io-uring")]
use storage_util::io_ring::AsyncIoRing;
use storage_util::{CompactBuffer, CompactWriter, LayerDescriptor};
#[cfg(any(feature = "full", all(test, target_os = "linux")))]
use tokio::sync::Mutex;

/// Boxed non-`Send` future used by the `_with_ctx` variants on
/// [`VirtualFile`]. The `IoCtx` borrows a `!Send` [`AsyncIoRing`] (it holds
/// `Rc<...>` internally), so any future that captures the ring must also be
/// non-`Send`. The existing methods on the trait (transformed by
/// `#[async_trait]`) keep returning `Send` futures because `async_trait`
/// only rewrites `async fn` signatures, leaving these hand-rolled methods
/// untouched.
#[cfg(feature = "io-uring")]
pub type LocalBoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + 'a>>;

/// Per-IO context that lets callers pass a specific io_uring instance down
/// through the `VirtualFile` stack. The `_with_ctx` variants of read/write
/// methods accept this so that, e.g., ublk queue threads can submit IO via
/// their own [`AsyncIoRing`] instead of falling back to synchronous positional
/// I/O in [`VirtualFile::read_at`] and [`VirtualFile::write_at`].
#[cfg(feature = "io-uring")]
#[derive(Clone, Copy)]
pub struct IoCtx<'a> {
    ring: &'a AsyncIoRing,
}

#[cfg(feature = "io-uring")]
impl<'a> IoCtx<'a> {
    pub fn new(ring: &'a AsyncIoRing) -> Self {
        Self { ring }
    }

    pub fn ring(&self) -> &'a AsyncIoRing {
        self.ring
    }
}

/// A synchronous positional read that needs no async runtime. Calls may run
/// on several threads at the same time.
pub trait BlockingRead: Send + Sync {
    /// Reads at `offset` into `dst` and returns the number of bytes read. A
    /// count below `dst.len()` means that the source ends there.
    fn read_at_into_sync(&self, offset: u64, dst: &mut [u8]) -> Result<usize>;
}

#[async_trait]
pub trait VirtualFile: Send + Sync {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes>;

    async fn read_at_into(&self, offset: u64, dst: &mut [u8]) -> Result<usize> {
        if dst.is_empty() {
            return Ok(0);
        }
        let data = self.read_at(offset, dst.len()).await?;
        let n = data.len().min(dst.len());
        dst[..n].copy_from_slice(&data[..n]);
        Ok(n)
    }

    async fn write_at(&self, offset: u64, data: &[u8]) -> Result<usize>;

    async fn write_bytes_at(&self, offset: u64, data: Bytes) -> Result<usize> {
        self.write_at(offset, &data).await
    }

    /// Optional downcast handle for concrete-type fast paths. The default
    /// returns `None`; implementations that want to expose their concrete
    /// type (e.g. `LocalFile` for the zfile sync-pwrite fast path) override
    /// this to return `Some(self)`.
    fn as_any(&self) -> Option<&dyn std::any::Any> {
        None
    }

    /// This file as a [`BlockingRead`], when it has a synchronous read.
    fn into_blocking_read(self: Arc<Self>) -> Option<Arc<dyn BlockingRead>> {
        None
    }

    /// QoS origin class for remote network sources; returns `None` for purely
    /// local files so local reads never influence remote download QoS.
    fn remote_qos_domain(&self) -> Option<crate::download_gate::QosDomain> {
        None
    }

    /// Context-aware read. Default forwards to [`Self::read_at`], ignoring
    /// `ctx`. Implementations that can submit IO directly via the provided
    /// io_uring (e.g. `LocalFile`) override this and any layer that wants
    /// to keep the ctx alive while dispatching to inner files overrides it
    /// to propagate `ctx` downward.
    ///
    /// Returned future is **not** `Send` because `AsyncIoRing` is `!Send`
    /// (holds `Rc<...>`). The whole ublk dispatch path runs on a
    /// `LocalSet` single-thread runtime so this matches the execution model.
    #[cfg(feature = "io-uring")]
    fn read_at_with_ctx<'a>(
        &'a self,
        _ctx: IoCtx<'a>,
        offset: u64,
        len: usize,
    ) -> LocalBoxFuture<'a, Result<Bytes>> {
        Box::pin(self.read_at(offset, len))
    }

    /// Context-aware variant of [`Self::read_at_into`]. The default
    /// implementation mirrors `read_at_into`'s default but goes through
    /// [`Self::read_at_with_ctx`] so subclasses only need to override the
    /// bytes-returning variant when a single propagation point suffices.
    #[cfg(feature = "io-uring")]
    fn read_at_into_with_ctx<'a>(
        &'a self,
        ctx: IoCtx<'a>,
        offset: u64,
        dst: &'a mut [u8],
    ) -> LocalBoxFuture<'a, Result<usize>> {
        Box::pin(async move {
            if dst.is_empty() {
                return Ok(0);
            }
            let data = self.read_at_with_ctx(ctx, offset, dst.len()).await?;
            let n = data.len().min(dst.len());
            dst[..n].copy_from_slice(&data[..n]);
            Ok(n)
        })
    }

    /// Context-aware write. Default forwards to [`Self::write_at`].
    #[cfg(feature = "io-uring")]
    fn write_at_with_ctx<'a>(
        &'a self,
        _ctx: IoCtx<'a>,
        offset: u64,
        data: &'a [u8],
    ) -> LocalBoxFuture<'a, Result<usize>> {
        Box::pin(self.write_at(offset, data))
    }

    /// Context-aware variant of [`Self::write_bytes_at`]. The default
    /// implementation forwards through [`Self::write_at_with_ctx`] so a
    /// single override is enough for most implementations.
    #[cfg(feature = "io-uring")]
    fn write_bytes_at_with_ctx<'a>(
        &'a self,
        ctx: IoCtx<'a>,
        offset: u64,
        data: Bytes,
    ) -> LocalBoxFuture<'a, Result<usize>> {
        Box::pin(async move { self.write_at_with_ctx(ctx, offset, &data).await })
    }

    async fn size(&self) -> Result<u64>;

    async fn truncate(&self, _size: u64) -> Result<()> {
        bail!("truncate is not supported")
    }

    async fn sync(&self) -> Result<()> {
        bail!("sync is not supported")
    }

    async fn seek_data(&self, _offset: u64) -> Result<Option<u64>> {
        Ok(None)
    }

    async fn seek_hole(&self, _offset: u64) -> Result<Option<u64>> {
        Ok(None)
    }

    /// Discard a file range. Implementations may encode this as hole punching
    /// while preserving logical file size.
    async fn discard(&self, _offset: u64, _len: u64) -> Result<()> {
        bail!("discard is not supported")
    }

    /// Preallocate storage for `[offset, offset + len)` and extend logical size
    /// if needed so subsequent concurrent writes avoid extending-write
    /// serialization. Returns `Ok(true)` if storage was preallocated and
    /// `Ok(false)` when preallocation is unsupported by the backend or platform.
    async fn preallocate(&self, _offset: u64, _len: u64) -> Result<bool> {
        Ok(false)
    }

    /// Initiate non-blocking background writeback for `[offset, offset + len)`.
    /// Returns `Ok(true)` if writeback was initiated and `Ok(false)` when
    /// unsupported or unnecessary (e.g. `O_DIRECT`, non-Linux, in-memory).
    async fn start_writeback(&self, _offset: u64, _len: u64) -> Result<bool> {
        Ok(false)
    }

    /// Hint that underlying cache/page-cache for a range can be evicted.
    /// Implementations may return Unsupported when not available.
    async fn evict_range(&self, _offset: u64, _len: u64) -> Result<()> {
        Ok(())
    }

    /// Hint that underlying cache/page-cache for the whole file can be evicted.
    /// Implementations may return Unsupported when not available.
    async fn evict_all(&self) -> Result<()> {
        Ok(())
    }

    /// File xattr operations, aligned with overlaybd IFileXAttr semantics.
    async fn fgetxattr(&self, _name: &str) -> Result<Vec<u8>> {
        bail!("fgetxattr is not supported")
    }

    async fn flistxattr(&self) -> Result<Vec<String>> {
        bail!("flistxattr is not supported")
    }

    async fn fsetxattr(&self, _name: &str, _value: &[u8], _flags: i32) -> Result<()> {
        bail!("fsetxattr is not supported")
    }

    async fn fremovexattr(&self, _name: &str) -> Result<()> {
        bail!("fremovexattr is not supported")
    }
}

const DEFAULT_VIRTUAL_FILE_WRITER_BUFFER_SIZE: usize = 32 * 1024;
const LOCAL_COMPACTION_WRITER_BUFFER_SIZE: usize = 256 * 1024;
const ORDERED_LOCAL_WRITE_MAX_BYTES: usize = 256 * 1024;

/// [`CompactWriter`] backed by a [`VirtualFile`].
///
/// Allocates plain `Vec<u8>` buffers and delegates async writes through
/// [`VirtualFile::write_bytes_at`] for owned `Vec<u8>` buffers (falling back
/// to [`VirtualFile::write_at`] for custom buffer types). Small buffered local
/// compaction writers (`<= 256 KiB`) request ordered writes so `compact_to`
/// can stream source reads ahead in parallel into a dedicated ordered writer
/// thread without single-file inode lock contention, blocking-pool starvation,
/// or blocking async runtime threads.
pub struct VirtualFileWriter {
    file: Arc<dyn VirtualFile>,
    buf_size: usize,
}

impl VirtualFileWriter {
    /// Create a writer that uses 32 KiB buffers (the historical default).
    pub fn new(file: Arc<dyn VirtualFile>) -> Self {
        Self {
            file,
            buf_size: DEFAULT_VIRTUAL_FILE_WRITER_BUFFER_SIZE,
        }
    }

    /// Create a writer sized for compaction: 256 KiB for buffered local files,
    /// keeping the 32 KiB default for non-local or direct-IO files.
    pub(crate) fn for_compaction(file: Arc<dyn VirtualFile>) -> Self {
        let is_buffered_local = file
            .as_any()
            .and_then(|file| file.downcast_ref::<crate::backend::local::LocalFile>())
            .is_some_and(crate::backend::local::LocalFile::is_buffered);
        let buf_size = if is_buffered_local {
            LOCAL_COMPACTION_WRITER_BUFFER_SIZE
        } else {
            DEFAULT_VIRTUAL_FILE_WRITER_BUFFER_SIZE
        };
        Self { file, buf_size }
    }

    /// Create a writer with a custom buffer size.
    pub fn with_buffer_size(file: Arc<dyn VirtualFile>, buf_size: usize) -> Self {
        Self { file, buf_size }
    }

    pub(crate) fn buffered_local_file(&self) -> Option<&crate::backend::local::LocalFile> {
        self.file
            .as_any()
            .and_then(|file| file.downcast_ref::<crate::backend::local::LocalFile>())
            .filter(|file| file.is_buffered())
    }
}

#[async_trait]
impl CompactWriter for VirtualFileWriter {
    async fn alloc_buffer(&self) -> Result<Box<dyn CompactBuffer>> {
        Ok(Box::new(vec![0u8; self.buf_size]))
    }

    fn buffer_size(&self) -> usize {
        self.buf_size
    }

    fn as_any(&self) -> Option<&dyn std::any::Any> {
        Some(self)
    }

    fn requires_ordered_writes(&self) -> bool {
        self.buf_size <= ORDERED_LOCAL_WRITE_MAX_BYTES && self.buffered_local_file().is_some()
    }

    async fn write(&self, buf: Box<dyn CompactBuffer>, offset: u64, len: usize) -> Result<()> {
        let data_len = AsRef::<[u8]>::as_ref(buf.as_ref()).len();
        if len > data_len {
            bail!("VirtualFileWriter write len exceed buffer range");
        }
        let written = if buf.as_any().is::<Vec<u8>>() {
            let mut vec = buf
                .into_any()
                .downcast::<Vec<u8>>()
                .expect("checked Vec<u8> CompactBuffer");
            vec.truncate(len);
            self.file.write_bytes_at(offset, Bytes::from(*vec)).await?
        } else {
            let data = AsRef::<[u8]>::as_ref(buf.as_ref());
            self.file.write_at(offset, &data[..len]).await?
        };
        if written != len {
            bail!(
                "VirtualFileWriter: short write at offset {offset}: expected {len}, got {written}"
            );
        }
        Ok(())
    }

    /// Direct path: writes the caller's slice without an intermediate copy.
    async fn write_all_at(&self, data: &[u8], offset: u64) -> Result<()> {
        let written = self.file.write_at(offset, data).await?;
        if written != data.len() {
            bail!(
                "VirtualFileWriter: short write at offset {offset}: expected {}, got {written}",
                data.len()
            );
        }
        Ok(())
    }
}

// Index coalescing depends on chunk boundaries; keep the existing raw output layout.
#[cfg(any(feature = "full", all(test, target_os = "linux")))]
pub(crate) const DIGEST_COMPACT_WRITER_BUFFER_SIZE: usize = 1024 * 1024;

/// Tracks the digest and size of a contiguous output byte stream.
///
/// Callers must feed bytes in strictly increasing offset order. This mirrors
/// how content digests are defined and lets streaming upload paths verify the
/// exact bytes they emitted without buffering the whole output.
pub(crate) struct OutputDigest {
    hasher: Sha256Context,
    offset: u64,
}

impl Default for OutputDigest {
    fn default() -> Self {
        Self {
            hasher: Sha256Context::new(&SHA256),
            offset: 0,
        }
    }
}

impl OutputDigest {
    pub(crate) fn absorb(&mut self, offset: u64, data: &[u8]) -> Result<()> {
        if offset != self.offset {
            anyhow::bail!(
                "dense overlaybd writer received out-of-order write: got offset {}, expected {}",
                offset,
                self.offset
            );
        }
        self.hasher.update(data);
        self.offset = self
            .offset
            .checked_add(data.len() as u64)
            .context("dense overlaybd output size overflow")?;
        Ok(())
    }

    pub(crate) fn descriptor(&self) -> LayerDescriptor {
        LayerDescriptor {
            digest: format!("sha256:{}", hex::encode(self.hasher.clone().finish())),
            size: self.offset,
        }
    }
}

#[cfg(any(feature = "full", all(test, target_os = "linux")))]
pub(crate) struct DigestCompactWriter {
    buf_size: usize,
    state: Mutex<OutputDigest>,
    output: Arc<dyn VirtualFile>,
    buffer: Mutex<Option<Box<dyn CompactBuffer>>>,
}

#[cfg(any(feature = "full", all(test, target_os = "linux")))]
impl DigestCompactWriter {
    pub(crate) fn new(buf_size: usize, output: Arc<dyn VirtualFile>) -> Arc<Self> {
        Arc::new(Self {
            buf_size,
            state: Mutex::new(OutputDigest::default()),
            output,
            buffer: Mutex::new(None),
        })
    }

    async fn write_and_digest(&self, offset: u64, data: &[u8]) -> Result<()> {
        let written = self.output.write_at(offset, data).await?;
        anyhow::ensure!(
            written == data.len(),
            "short dense layer write at offset {offset}"
        );
        self.state.lock().await.absorb(offset, data)
    }
}

#[cfg(any(feature = "full", all(test, target_os = "linux")))]
#[async_trait]
impl CompactWriter for DigestCompactWriter {
    async fn alloc_buffer(&self) -> Result<Box<dyn CompactBuffer>> {
        Ok(self
            .buffer
            .lock()
            .await
            .take()
            .unwrap_or_else(|| Box::new(vec![0u8; self.buf_size])))
    }

    fn buffer_size(&self) -> usize {
        self.buf_size
    }

    fn requires_ordered_writes(&self) -> bool {
        true
    }

    async fn write(&self, buf: Box<dyn CompactBuffer>, offset: u64, len: usize) -> Result<()> {
        let data = AsRef::<[u8]>::as_ref(buf.as_ref());
        if len > data.len() {
            anyhow::bail!("dense overlaybd digest write len exceeds buffer range");
        }
        self.write_and_digest(offset, &data[..len]).await?;
        *self.buffer.lock().await = Some(buf);
        Ok(())
    }

    async fn write_all_at(&self, data: &[u8], offset: u64) -> Result<()> {
        self.write_and_digest(offset, data).await
    }

    async fn finalize(&self) -> Result<Option<LayerDescriptor>> {
        Ok(Some(self.state.lock().await.descriptor()))
    }
}
