use anyhow::{anyhow, bail, Context, Result};
use io_uring::{opcode, types};
use std::alloc::{alloc, dealloc, Layout};
use std::cell::OnceCell;
use std::ops::Range;
use std::rc::Rc;

use std::os::fd::{AsRawFd, RawFd};
use std::os::unix::fs::FileExt;
use storage_util::io_ring::{AsyncIoRing, BounceBudget, RegisteredBuf, RegisteredBufCopy};

/// What the zero-copy buffers of one queue share.
pub struct ZeroCopyQueue {
    /// The ublk char device, which serves user copy through `pread`/`pwrite`.
    cdev: std::fs::File,
    queue_id: u16,
    read_bounce: BounceBudget,
    write_bounce: BounceBudget,
}

/// Bounce memory one queue may hold per direction. Read and write budgets are
/// separate so a read waiting for bounce memory never waits on a write that
/// in turn waits for a lock the read holds.
///
/// Together they match the 4 MiB a copy-mode queue pins for its slots, and
/// are held only while such I/O is in flight. ZFile layers do not use them:
/// they copy decoded data into the request a batch at a time.
const BOUNCE_BUDGET_BYTES: u32 = 2 * 1024 * 1024;

impl ZeroCopyQueue {
    pub fn new(cdev: std::fs::File, queue_id: u16) -> Self {
        Self {
            cdev,
            queue_id,
            read_bounce: BounceBudget::new(BOUNCE_BUDGET_BYTES),
            write_bounce: BounceBudget::new(BOUNCE_BUDGET_BYTES),
        }
    }
}

/// The request buffer of a zero-copy slot (see
/// [`ublk_caps::ZERO_COPY_FLAGS`](crate::ublk_caps::ZERO_COPY_FLAGS)).
///
/// It owns no memory: while the slot holds a request, the kernel registers
/// the request's pages at this buffer's io_uring buffer index.
pub struct AutoRegBuffer {
    inner: Rc<AutoRegBufferInner>,
}

struct AutoRegBufferInner {
    data: ublk_sys::ublk_auto_buf_reg,
    pub ring: AsyncIoRing,
    /// The size of this buffer, it will be filled according to
    /// [ublk_sys::ublksrv_io_desc] after ublk server get IO request.
    size: usize,
    tag: u16,
    queue: Rc<ZeroCopyQueue>,
}

impl Drop for AutoRegBufferInner {
    fn drop(&mut self) {
        let _ = self.ring.release_sparse_buffer_index(self.data.index as _);
    }
}

impl AutoRegBuffer {
    pub async fn new(
        ring: AsyncIoRing,
        size: usize,
        tag: u16,
        queue: Rc<ZeroCopyQueue>,
    ) -> Result<Self> {
        let data = ublk_sys::ublk_auto_buf_reg {
            index: ring
                .occupy_sparse_buffer_index()
                .context("get sparse buf index")? as u16,
            flags: 0,
            ..Default::default()
        };
        Ok(Self {
            inner: Rc::new(AutoRegBufferInner {
                data,
                ring,
                size,
                tag,
                queue,
            }),
        })
    }

    pub fn as_ublk_auto_buf_reg(&self) -> &ublk_sys::ublk_auto_buf_reg {
        &self.inner.data
    }

    /// The first `len` bytes of the request this slot currently holds.
    pub fn registered(&self, len: usize) -> RegisteredBuf<'_> {
        RegisteredBuf::new(self.inner.data.index, len, self)
    }

    /// The char device position that addresses this slot's request data.
    fn user_copy_pos(&self, buf_offset: u64) -> u64 {
        ublk_sys::UBLKSRV_IO_BUF_OFFSET as u64
            + (u64::from(self.inner.queue.queue_id) << ublk_sys::UBLK_QID_OFF)
            + (u64::from(self.inner.tag) << ublk_sys::UBLK_TAG_OFF)
            + buf_offset
    }

    /// Read the data from io_ring_file_idx into buffer.
    /// - `offset`: file offset
    /// - `len`: number of bytes to read.
    /// - `buf_offset`: offset of the buffer.
    async unsafe fn read_all_from_fixed(
        &self,
        io_ring_file_idx: u32,
        offset: u64,
        len: usize,
        buf_offset: u64,
    ) -> std::io::Result<usize> {
        let mut done = 0;
        while done < len {
            let entry = opcode::ReadFixed::new(
                types::Fixed(io_ring_file_idx),
                (buf_offset + done as u64) as _,
                (len - done) as _,
                self.inner.data.index,
            )
            .offset(offset + done as u64)
            .build();
            let res = self.inner.ring.send(entry)?.await;
            if res == 0 {
                break;
            } else if res < 0 {
                if res == -libc::EINTR {
                    continue;
                }
                return Err(std::io::Error::from_raw_os_error(-res));
            }
            done += res as usize;
        }
        Ok(done)
    }

    /// Write the data from buffer into io_ring_file_idx.
    /// - `offset`: file offset
    /// - `len`: number of bytes to write.
    /// - `buf_offset`: offset of the buffer.
    async unsafe fn write_all_into_fixed(
        &self,
        io_ring_file_idx: u32,
        offset: u64,
        len: usize,
        buf_offset: u64,
    ) -> std::io::Result<usize> {
        let mut done = 0;
        while done < len {
            let entry = opcode::WriteFixed::new(
                types::Fixed(io_ring_file_idx),
                (buf_offset + done as u64) as _,
                (len - done) as _,
                self.inner.data.index,
            )
            .offset(offset + done as u64)
            .build();
            let res = self.inner.ring.send(entry)?.await;
            if res == 0 {
                break;
            } else if res < 0 {
                if res == -libc::EINTR {
                    continue;
                }
                return Err(std::io::Error::from_raw_os_error(-res));
            }
            done += res as usize;
        }
        Ok(done)
    }
}

impl RegisteredBufCopy for AutoRegBuffer {
    /// Copy `src` into the read request this slot holds.
    fn copy_in(&self, buf_offset: u64, src: &[u8]) -> std::io::Result<()> {
        self.inner
            .queue
            .cdev
            .write_all_at(src, self.user_copy_pos(buf_offset))
    }

    /// Fill `dst` from the write request this slot holds.
    fn copy_out(&self, buf_offset: u64, dst: &mut [u8]) -> std::io::Result<()> {
        self.inner
            .queue
            .cdev
            .read_exact_at(dst, self.user_copy_pos(buf_offset))
    }

    /// The kernel serves user copy on the char device to any thread, for as
    /// long as the request is in flight.
    fn copy_in_file(&self, buf_offset: u64) -> Option<(RawFd, u64)> {
        Some((
            self.inner.queue.cdev.as_raw_fd(),
            self.user_copy_pos(buf_offset),
        ))
    }

    fn read_bounce(&self) -> &BounceBudget {
        &self.inner.queue.read_bounce
    }

    fn write_bounce(&self) -> &BounceBudget {
        &self.inner.queue.write_bounce
    }
}

/// How often buffer registration is tried. With the backoff below, retries
/// span about 9 s.
const REGISTER_BUFFER_ATTEMPTS: u32 = 15;

/// Register `buf` with `ring`, retrying while pinning its pages fails.
///
/// io_uring pins registered buffers with `FOLL_LONGTERM`, which first
/// migrates pages that may not be pinned long-term. That fails transiently,
/// reported as `ENOMEM`, or pins only part of the buffer, reported as
/// `EFAULT`; it happens most when a replacement daemon re-registers every
/// device's buffers at once. A ublk slot that cannot register its buffer
/// never fetches, and the kernel then waits for that fetch forever in
/// START_DEV or END_USER_RECOVERY, so such a failure must not be final.
async fn register_buffer_with_retry(ring: &AsyncIoRing, buf: &mut [u8]) -> Result<u32> {
    let mut attempt = 1;
    loop {
        match ring.register_buffer(buf) {
            Ok(idx) => return Ok(idx),
            Err(err) if attempt < REGISTER_BUFFER_ATTEMPTS && is_transient_pin_error(&err) => {
                tracing::warn!(
                    attempt,
                    err = format_args!("{err:#}"),
                    "registering io buffer failed; retrying"
                );
                let delay_ms = (10u64 << attempt.min(7)).min(1000);
                tokio::time::sleep(std::time::Duration::from_millis(delay_ms)).await;
                attempt += 1;
            }
            Err(err) => return Err(err),
        }
    }
}

fn is_transient_pin_error(err: &anyhow::Error) -> bool {
    err.chain().any(|cause| {
        cause
            .downcast_ref::<std::io::Error>()
            .and_then(std::io::Error::raw_os_error)
            .is_some_and(|errno| {
                matches!(
                    errno,
                    libc::EFAULT | libc::ENOMEM | libc::EAGAIN | libc::EINTR
                )
            })
    })
}

pub struct UserBufferInner {
    ptr: *mut u8,
    layout: Layout,
    /// The index within io uring
    buf_idx: OnceCell<u32>,
    pub ring: AsyncIoRing,
}

impl UserBufferInner {
    pub async fn new_with_registration(
        ring: AsyncIoRing,
        size: usize,
        align: usize,
        register: bool,
    ) -> Result<Self> {
        let layout = Layout::from_size_align(size, align).context("invalid layout")?;
        if layout.size() == 0 {
            bail!("UserBufferInner size cannot be zero");
        }
        let ptr = unsafe { alloc(layout) };
        if ptr.is_null() {
            bail!("allocate UserBufferInner failed, size = {size} align = {align}");
        }
        let mut this = Self {
            ptr,
            layout,
            buf_idx: OnceCell::new(),
            ring: ring.clone(),
        };
        if register {
            // Register the buffer with io_uring for targets that issue fixed-buffer I/O.
            let idx = register_buffer_with_retry(&ring, this.as_mut()).await?;
            this.buf_idx
                .set(idx)
                .map_err(|_| anyhow!("cannot set buf_idx of UserBufferInner"))?;
        }
        Ok(this)
    }

    /// Return a **mutable** sub slice started from `offset`, and len = `len`.
    ///
    /// # Panic
    /// Panic if try to access a sub slice out of range.
    ///
    /// # Safety
    /// Users should make sure there at most one that access the sub slice in the requested range.
    #[allow(clippy::mut_from_ref)]
    pub fn subslice_mut(&self, offset: u64, len: usize) -> &mut [u8] {
        let offset = offset as usize;
        assert!(
            offset + len <= self.len(),
            "offset {offset} len = {len} out of range"
        );
        unsafe {
            let ptr = self.ptr.add(offset);
            std::slice::from_raw_parts_mut(ptr, len)
        }
    }

    /// Return a sub slice started from `offset`, span `len`.
    ///
    /// # Panic
    /// Panic if try to access a sub slice out of range.
    ///
    /// # Safety
    /// Users should make sure there are no others that mutablely access
    /// the requested range via [subslice_mut](Self::subslice_mut).
    pub fn subslice(&self, offset: u64, len: usize) -> &[u8] {
        let offset = offset as usize;
        assert!(
            offset + len <= self.len(),
            "offset {offset} len = {len} out of range"
        );
        unsafe {
            let ptr = self.ptr.add(offset);
            std::slice::from_raw_parts(ptr as _, len)
        }
    }

    pub fn len(&self) -> usize {
        self.layout.size()
    }
}

impl Drop for UserBufferInner {
    fn drop(&mut self) {
        if let Some(buf_idx) = self.buf_idx.get().cloned() {
            let _ = self.ring.unregister_buffer(buf_idx);
        }
        if self.layout.size() != 0 {
            unsafe {
                dealloc(self.ptr, self.layout);
            }
        }
    }
}

impl AsMut<[u8]> for UserBufferInner {
    fn as_mut(&mut self) -> &mut [u8] {
        unsafe { std::slice::from_raw_parts_mut(self.ptr, self.layout.size()) }
    }
}

/// An aligned user-space I/O buffer, optionally registered as an io_uring fixed buffer.
pub struct UserBuffer {
    inner: Rc<UserBufferInner>,
}

impl UserBuffer {
    pub async fn new(ring: AsyncIoRing, size: usize, align: usize) -> Result<Self> {
        Self::new_with_registration(ring, size, align, true).await
    }

    pub async fn new_unregistered(ring: AsyncIoRing, size: usize, align: usize) -> Result<Self> {
        Self::new_with_registration(ring, size, align, false).await
    }

    pub async fn new_with_registration(
        ring: AsyncIoRing,
        size: usize,
        align: usize,
        register: bool,
    ) -> Result<Self> {
        let inner = UserBufferInner::new_with_registration(ring, size, align, register).await?;
        Ok(Self {
            inner: Rc::new(inner),
        })
    }

    pub fn is_registered(&self) -> bool {
        self.inner.buf_idx.get().is_some()
    }

    /// Return a **mutable** sub slice started from `offset`, and len = `len`.
    ///
    /// # Panic
    /// Panic if try to access a sub slice out of range.
    ///
    /// # Safety
    /// Users should make sure there at most one that access the sub slice in the requested range.
    #[allow(clippy::mut_from_ref)]
    pub fn subslice_mut(&self, offset: u64, len: usize) -> &mut [u8] {
        self.inner.subslice_mut(offset, len)
    }

    /// Return a sub slice started from `offset`, span `len`.
    ///
    /// # Panic
    /// Panic if try to access a sub slice out of range.
    ///
    /// # Safety
    /// Users should make sure there are no others that mutablely access
    /// the requested range via [subslice_mut](Self::subslice_mut).
    pub fn subslice(&self, offset: u64, len: usize) -> &[u8] {
        self.inner.subslice(offset, len)
    }

    pub fn len(&self) -> usize {
        self.inner.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    // SAFETY: Caller must ensure this UserBuffer was constructed with io_uring
    // fixed-buffer registration enabled.
    pub fn uring_buf_idx(&self) -> u16 {
        self.inner
            .buf_idx
            .get()
            .copied()
            .expect("UserBuffer was not registered with io_uring") as u16
    }

    /// Read the data from io_ring_file_idx into buffer.
    /// - `offset`: file offset
    /// - `len`: number of bytes to read.
    /// - `buf_offset`: offset of the buffer.
    async unsafe fn read_all_from_fixed(
        &self,
        io_ring_file_idx: u32,
        offset: u64,
        len: usize,
        buf_offset: u64,
    ) -> std::io::Result<usize> {
        let mut done = 0;
        while done < len {
            let entry = opcode::ReadFixed::new(
                types::Fixed(io_ring_file_idx),
                self.inner.ptr.add(buf_offset as usize + done),
                (len - done) as _,
                self.uring_buf_idx(),
            )
            .offset(offset + done as u64)
            .build();
            let res = self.inner.ring.send(entry)?.await;
            if res == 0 {
                break;
            } else if res < 0 {
                if res == -libc::EINTR {
                    continue;
                }
                return Err(std::io::Error::from_raw_os_error(-res));
            }
            done += res as usize;
        }
        Ok(done)
    }

    /// Write the data from buffer into io_ring_file_idx.
    /// - `offset`: file offset
    /// - `len`: number of bytes to write.
    /// - `buf_offset`: offset of the buffer.
    async unsafe fn write_all_into_fixed(
        &self,
        io_ring_file_idx: u32,
        offset: u64,
        len: usize,
        buf_offset: u64,
    ) -> std::io::Result<usize> {
        let mut done = 0;
        while done < len {
            let entry = opcode::WriteFixed::new(
                types::Fixed(io_ring_file_idx),
                self.inner.ptr.add(buf_offset as usize + done),
                (len - done) as _,
                self.uring_buf_idx(),
            )
            .offset(offset + done as u64)
            .build();
            let res = self.inner.ring.send(entry)?.await;
            if res == 0 {
                break;
            } else if res < 0 {
                if res == -libc::EINTR {
                    continue;
                }
                return Err(std::io::Error::from_raw_os_error(-res));
            }
            done += res as usize;
        }
        Ok(done)
    }

    /// Copy from `src` into this user buffer at `offset`.
    ///
    /// Return error if it will copy out of range.
    pub fn copy_from(&self, src: &[u8], offset: u64) -> Result<()> {
        if offset as usize + src.len() > self.len() {
            bail!(
                "try copy exceed the user buffer, offset = {offset}, len = {}",
                src.len()
            );
        }
        self.subslice_mut(offset, src.len()).copy_from_slice(src);
        Ok(())
    }
}

pub enum IOBuffer {
    /// The UBLK_F_AUTO_BUF_REG feature of ublk
    AutoReg(AutoRegBuffer),
    /// User buffer means allocated at user space, and registered into io uring
    User(UserBuffer),
}

/// A subslice of the IOBuffer
pub struct IOBufferView {
    pub buffer: IOBuffer,
    pub range: Range<usize>,
}

impl IOBuffer {
    pub fn uring_buf_idx(&self) -> u16 {
        match self {
            IOBuffer::AutoReg(auto_buf) => auto_buf.inner.data.index,
            IOBuffer::User(user_buf) => user_buf.uring_buf_idx(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn len(&self) -> usize {
        match self {
            IOBuffer::AutoReg(auto_buf) => auto_buf.inner.size,
            IOBuffer::User(user_buf) => user_buf.len(),
        }
    }

    fn dup(&mut self) -> Self {
        match self {
            IOBuffer::AutoReg(auto_buf) => IOBuffer::AutoReg(AutoRegBuffer {
                inner: auto_buf.inner.clone(),
            }),
            IOBuffer::User(user_buf) => IOBuffer::User(UserBuffer {
                inner: user_buf.inner.clone(),
            }),
        }
    }

    pub fn ring(&self) -> &AsyncIoRing {
        match self {
            Self::AutoReg(auto_buf) => &auto_buf.inner.ring,
            Self::User(user_buf) => &user_buf.inner.ring,
        }
    }

    /// Returns two views of the io buffer, the first is [0, mid), the second
    /// is [mid, len).
    ///
    /// Returns `None` if mid > buffer length.
    pub fn split_at(&mut self, mid: usize) -> Option<(IOBufferView, IOBufferView)> {
        if mid > self.len() {
            return None;
        }
        let first = IOBufferView {
            buffer: self.dup(),
            range: (0..mid),
        };
        let second = IOBufferView {
            buffer: self.dup(),
            range: (mid..self.len()),
        };
        Some((first, second))
    }
}

impl IOBufferView {
    pub fn io_ring(&self) -> &AsyncIoRing {
        self.buffer.ring()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Size of this view of buffer.
    pub fn len(&self) -> usize {
        self.range.end.saturating_sub(self.range.start)
    }

    /// Returns two sub views of this view, the first is [0, offset), the second
    /// is [offset, len).
    ///
    /// Returns `None` if offset >= view length.
    pub fn split_at(self, mid: usize) -> Option<(IOBufferView, IOBufferView)> {
        if mid > self.len() {
            return None;
        }
        let IOBufferView { mut buffer, range } = self;
        let first = IOBufferView {
            buffer: buffer.dup(),
            range: range.start..range.start + mid,
        };
        let second = IOBufferView {
            buffer,
            range: range.start + mid..range.end,
        };
        Some((first, second))
    }

    /// Write the data from file into this io buffer view, filling the entire io buffer.
    /// - `io_ring_file_idx`: The index of the file registerred to io uring.
    /// - `offset`: The file offset to read, in bytes.
    pub async fn read_all_from_fixed(
        &self,
        io_ring_file_idx: u32,
        offset: u64,
    ) -> std::io::Result<usize> {
        match &self.buffer {
            IOBuffer::AutoReg(auto_buf) => unsafe {
                auto_buf
                    .read_all_from_fixed(
                        io_ring_file_idx,
                        offset,
                        self.len(),
                        self.range.start as u64,
                    )
                    .await
            },
            IOBuffer::User(user_buf) => unsafe {
                user_buf
                    .read_all_from_fixed(
                        io_ring_file_idx,
                        offset,
                        self.len(),
                        self.range.start as u64,
                    )
                    .await
            },
        }
    }

    /// Write the all data in this io buffer view into file.
    /// - `io_ring_file_idx`: The index of the file registerred to io uring.
    /// - `offset`: The file offset to write, in bytes.
    pub async fn write_all_into_fixed(
        &self,
        io_ring_file_idx: u32,
        offset: u64,
    ) -> std::io::Result<usize> {
        match &self.buffer {
            IOBuffer::AutoReg(auto_buf) => unsafe {
                auto_buf
                    .write_all_into_fixed(
                        io_ring_file_idx,
                        offset,
                        self.len(),
                        self.range.start as u64,
                    )
                    .await
            },
            IOBuffer::User(user_buf) => unsafe {
                user_buf
                    .write_all_into_fixed(
                        io_ring_file_idx,
                        offset,
                        self.len(),
                        self.range.start as u64,
                    )
                    .await
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::is_transient_pin_error;
    use anyhow::Context;

    #[test]
    fn pin_failures_are_retried_but_other_errors_are_not() {
        let registration_error = |errno| {
            Err::<(), _>(std::io::Error::from_raw_os_error(errno))
                .context("register buffers")
                .unwrap_err()
        };
        assert!(is_transient_pin_error(&registration_error(libc::EFAULT)));
        assert!(is_transient_pin_error(&registration_error(libc::ENOMEM)));
        assert!(!is_transient_pin_error(&registration_error(libc::EINVAL)));
        assert!(!is_transient_pin_error(&anyhow::anyhow!(
            "try to register too many buffers for io uring"
        )));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn unregistered_user_buffer_skips_uring_registration() {
        let ring = storage_util::io_ring::AsyncIoRingBuilder::new()
            .nr_sparse_buffer(1)
            .nr_sparse_file(1)
            .sqe_entries(4)
            .cqe_entries(8)
            .build()
            .expect("build io ring");
        // Allocate more buffers than `nr_sparse_buffer(1)` to prove none of
        // them consume an io_uring fixed-buffer slot.
        let mut bufs = Vec::new();
        for _ in 0..4 {
            let buf = super::UserBuffer::new_unregistered(ring.clone(), 4096, 512)
                .await
                .expect("allocate unregistered buffer");
            assert!(!buf.is_registered());
            assert_eq!(buf.len(), 4096);
            assert!((buf.subslice(0, 4096).as_ptr() as usize).is_multiple_of(512));
            bufs.push(buf);
        }
        bufs[0].copy_from(&[0x5Au8; 64], 512).expect("copy_from");
        assert!(bufs[0].subslice(512, 64).iter().all(|&b| b == 0x5A));
    }
}
