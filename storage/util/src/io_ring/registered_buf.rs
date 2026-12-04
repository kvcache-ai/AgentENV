//! Buffers the kernel registers with io_uring on the caller's behalf, such as
//! the request buffers of a ublk zero-copy device.
//!
//! Such a buffer has no userspace mapping. A file can be read straight into
//! it with `ReadFixed` and written straight from it with `WriteFixed`; code
//! that needs the data in userspace moves it through [`RegisteredBufCopy`],
//! staged in memory bounded by a [`BounceBudget`].

use std::ops::{Deref, DerefMut};
use std::os::fd::{AsRawFd, RawFd};
use std::sync::OnceLock;

use io_uring::opcode;
use tokio::sync::{Semaphore, SemaphorePermit};

use super::IoUringSubmitter;

/// How the owner of a registered buffer moves userspace data into it.
pub trait RegisteredBufCopy {
    /// Copy `src` into the buffer, starting `buf_offset` bytes in.
    fn copy_in(&self, buf_offset: u64, src: &[u8]) -> std::io::Result<()>;

    /// Fill `dst` from the buffer, starting `buf_offset` bytes in.
    fn copy_out(&self, buf_offset: u64, dst: &mut [u8]) -> std::io::Result<()>;

    /// A file descriptor and the position at which a plain `pwrite` stores
    /// data `buf_offset` bytes into the buffer, from any thread. `None` if
    /// only [`copy_in`](Self::copy_in) reaches the buffer.
    fn copy_in_file(&self, buf_offset: u64) -> Option<(RawFd, u64)> {
        let _ = buf_offset;
        None
    }

    /// Bounds the memory staged for reads that cannot go straight into the
    /// buffer.
    fn read_bounce(&self) -> &BounceBudget;

    /// Bounds the memory staged for writes that cannot go straight from the
    /// buffer.
    fn write_bounce(&self) -> &BounceBudget;
}

/// A window of a kernel-registered io_uring buffer.
#[derive(Clone, Copy)]
pub struct RegisteredBuf<'a> {
    index: u16,
    offset: u64,
    len: usize,
    copy: &'a dyn RegisteredBufCopy,
}

impl<'a> RegisteredBuf<'a> {
    /// The first `len` bytes of the buffer registered at `index`.
    pub fn new(index: u16, len: usize, copy: &'a dyn RegisteredBufCopy) -> Self {
        Self {
            index,
            offset: 0,
            len,
            copy,
        }
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// The `len` bytes starting `start` bytes into this window.
    ///
    /// # Panics
    /// Panics if the range does not lie inside this window.
    pub fn slice(self, start: usize, len: usize) -> Self {
        assert!(
            start <= self.len && len <= self.len - start,
            "slice {start}+{len} out of registered buffer window of {}",
            self.len
        );
        Self {
            offset: self.offset + start as u64,
            len,
            ..self
        }
    }

    /// Read from `fd` at `file_offset` straight into this window, until it is
    /// full or the file ends. Returns the number of bytes read.
    pub async fn read_from<S: IoUringSubmitter + ?Sized>(
        self,
        ring: &S,
        fd: RawFd,
        file_offset: u64,
    ) -> std::io::Result<usize> {
        let mut done = 0;
        while done < self.len {
            // For a kernel-registered buffer the address is an offset into
            // the buffer, not a pointer.
            let entry = opcode::ReadFixed::new(
                io_uring::types::Fd(fd),
                (self.offset + done as u64) as _,
                (self.len - done) as _,
                self.index,
            )
            .offset(file_offset + done as u64)
            .build();
            let res = ring.submit(entry).await?;
            if res == 0 {
                break;
            }
            if res > 0 {
                done += res as usize;
            } else if res != -libc::EINTR {
                return Err(std::io::Error::from_raw_os_error(-res));
            }
        }
        Ok(done)
    }

    /// Write this window to `fd` at `file_offset` straight from the buffer.
    /// Returns the number of bytes written, short only if the file stops
    /// accepting data.
    pub async fn write_to<S: IoUringSubmitter + ?Sized>(
        self,
        ring: &S,
        fd: RawFd,
        file_offset: u64,
    ) -> std::io::Result<usize> {
        let mut done = 0;
        while done < self.len {
            // As in `read_from`, the address is an offset into the buffer.
            let entry = opcode::WriteFixed::new(
                io_uring::types::Fd(fd),
                (self.offset + done as u64) as _,
                (self.len - done) as _,
                self.index,
            )
            .offset(file_offset + done as u64)
            .build();
            let res = ring.submit(entry).await?;
            if res == 0 {
                break;
            }
            if res > 0 {
                done += res as usize;
            } else if res != -libc::EINTR {
                return Err(std::io::Error::from_raw_os_error(-res));
            }
        }
        Ok(done)
    }

    /// Fill this window with zeroes.
    pub async fn fill_zero<S: IoUringSubmitter + ?Sized>(self, ring: &S) -> std::io::Result<()> {
        static DEV_ZERO: OnceLock<std::fs::File> = OnceLock::new();
        let zero = match DEV_ZERO.get() {
            Some(zero) => zero,
            None => {
                let zero = std::fs::File::open("/dev/zero")?;
                DEV_ZERO.get_or_init(|| zero)
            }
        };
        let n = self.read_from(ring, zero.as_raw_fd(), 0).await?;
        if n != self.len {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                format!("short zero fill: expect {}, got {n}", self.len),
            ));
        }
        Ok(())
    }

    /// Copy `src`, which must be exactly as long as this window, into it.
    pub fn copy_from(self, src: &[u8]) -> std::io::Result<()> {
        assert_eq!(src.len(), self.len, "source does not match window length");
        self.copy.copy_in(self.offset, src)
    }

    /// A handle that copies into this window from another thread, if the
    /// buffer can be reached that way.
    ///
    /// The handle holds the owner's file descriptor by number, so it must not
    /// be used once this window's borrow has ended.
    pub fn remote_writer(self) -> Option<RegisteredBufWriter> {
        let (fd, pos) = self.copy.copy_in_file(self.offset)?;
        Some(RegisteredBufWriter {
            fd,
            pos,
            len: self.len,
        })
    }

    /// Staging memory as long as this window, for data that has to pass
    /// through userspace before [`copy_from`](Self::copy_from).
    pub async fn bounce(self) -> BounceBuf<'a> {
        self.copy.read_bounce().alloc(self.len).await
    }

    /// This window's data, copied into bounce memory for code that needs it
    /// in userspace.
    pub async fn copy_to_bounce(self) -> std::io::Result<BounceBuf<'a>> {
        let mut bounce = self.copy.write_bounce().alloc(self.len).await;
        self.copy.copy_out(self.offset, &mut bounce)?;
        Ok(bounce)
    }
}

/// Copies into a window of a registered buffer from any thread; see
/// [`RegisteredBuf::remote_writer`].
#[derive(Clone, Copy)]
pub struct RegisteredBufWriter {
    fd: RawFd,
    pos: u64,
    len: usize,
}

impl RegisteredBufWriter {
    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Copy `src`, which must be exactly as long as the window, into it.
    pub fn write_all(&self, src: &[u8]) -> std::io::Result<()> {
        assert_eq!(src.len(), self.len, "source does not match window length");
        let mut done = 0;
        while done < src.len() {
            let rest = &src[done..];
            // SAFETY: `rest` is initialized memory of `rest.len()` bytes.
            let n = unsafe {
                libc::pwrite(
                    self.fd,
                    rest.as_ptr().cast(),
                    rest.len(),
                    (self.pos + done as u64) as libc::off_t,
                )
            };
            match n {
                n if n > 0 => done += n as usize,
                0 => return Err(std::io::ErrorKind::WriteZero.into()),
                _ => {
                    let err = std::io::Error::last_os_error();
                    if err.kind() != std::io::ErrorKind::Interrupted {
                        return Err(err);
                    }
                }
            }
        }
        Ok(())
    }
}

/// Caps the bounce memory in use at one time; allocations beyond it wait.
pub struct BounceBudget {
    sem: Semaphore,
    bytes: u32,
}

impl BounceBudget {
    pub fn new(bytes: u32) -> Self {
        Self {
            sem: Semaphore::new(bytes as usize),
            bytes,
        }
    }

    /// Allocate `len` zeroed bytes once the budget has room for them. A
    /// request larger than the whole budget takes all of it.
    pub async fn alloc(&self, len: usize) -> BounceBuf<'_> {
        let permits = len.min(self.bytes as usize) as u32;
        let permit = self
            .sem
            .acquire_many(permits)
            .await
            .expect("bounce budget semaphore is never closed");
        BounceBuf {
            data: vec![0u8; len],
            _permit: permit,
        }
    }
}

/// Bounce memory that returns its share of the [`BounceBudget`] on drop.
pub struct BounceBuf<'a> {
    data: Vec<u8>,
    _permit: SemaphorePermit<'a>,
}

impl Deref for BounceBuf<'_> {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        &self.data
    }
}

impl DerefMut for BounceBuf<'_> {
    fn deref_mut(&mut self) -> &mut [u8] {
        &mut self.data
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::future::Future;
    use std::pin::{pin, Pin};
    use std::task::{Context, Poll, Waker};

    fn poll_once<F: Future>(fut: Pin<&mut F>) -> Option<F::Output> {
        match fut.poll(&mut Context::from_waker(Waker::noop())) {
            Poll::Ready(out) => Some(out),
            Poll::Pending => None,
        }
    }

    #[test]
    fn bounce_budget_waits_for_room() {
        let budget = BounceBudget::new(1024);
        let first = poll_once(pin!(budget.alloc(768))).expect("budget has room");
        assert_eq!(first.len(), 768);

        let mut second = pin!(budget.alloc(512));
        assert!(poll_once(second.as_mut()).is_none());
        drop(first);
        let second = poll_once(second.as_mut()).expect("room was returned");
        assert_eq!(second.len(), 512);
    }

    #[test]
    fn bounce_budget_serves_requests_larger_than_itself() {
        let budget = BounceBudget::new(1024);
        let buf = poll_once(pin!(budget.alloc(4096))).expect("an empty budget serves any size");
        assert_eq!(buf.len(), 4096);
    }
}
