//! Page-cache residency of a file range: dropping it, and reading only what
//! is resident.

use std::os::fd::BorrowedFd;

use super::SysResult;

/// Hint that the page cache backing `[offset, offset + len)` can be dropped.
///
/// A `len` of zero means "through end of file", following the Linux
/// `posix_fadvise` convention.
///
/// This is advisory: it never changes what a subsequent read returns, only
/// whether that read has to touch the device. macOS has no equivalent and
/// returns [`super::SysError::Unsupported`], so callers that treat eviction as a
/// hint should map that variant to success rather than propagating it.
pub fn evict_page_cache(fd: BorrowedFd<'_>, offset: u64, len: u64) -> SysResult<()> {
    imp::evict_page_cache(fd, offset, len)
}

/// Start reading `[offset, offset + len)` into the page cache, without
/// waiting for it. Advisory: what is already resident is left alone, and a
/// failure, or a platform that cannot do it (macOS), only loses the head start.
pub fn prefetch_page_cache(fd: BorrowedFd<'_>, offset: u64, len: u64) {
    imp::prefetch_page_cache(fd, offset, len)
}

/// Fill `dst` from `offset` if the page cache holds all of it, without
/// waiting for the device. Returns whether `dst` was filled.
///
/// `false` covers every reason not to rely on `dst`: part of the range is
/// not resident, the read came up short, the call failed, or the platform
/// cannot ask (macOS). The caller then reads the range the ordinary way.
pub fn read_cached(fd: BorrowedFd<'_>, offset: u64, dst: &mut [u8]) -> bool {
    imp::read_cached(fd, offset, dst)
}

#[cfg(target_os = "linux")]
mod imp {
    use std::os::fd::{AsRawFd, BorrowedFd};

    use nix::errno::Errno;

    use super::super::{to_off_t, SysError, SysResult};

    pub(super) fn read_cached(fd: BorrowedFd<'_>, offset: u64, dst: &mut [u8]) -> bool {
        let Ok(offset) = to_off_t(offset) else {
            return false;
        };
        let iov = libc::iovec {
            iov_base: dst.as_mut_ptr().cast(),
            iov_len: dst.len(),
        };
        // SAFETY: `fd` is a live borrowed descriptor and `iov` describes
        // `dst`, which is exclusively borrowed for the call.
        let n = unsafe { libc::preadv2(fd.as_raw_fd(), &iov, 1, offset, libc::RWF_NOWAIT) };
        usize::try_from(n) == Ok(dst.len())
    }

    pub(super) fn prefetch_page_cache(fd: BorrowedFd<'_>, offset: u64, len: u64) {
        let (Ok(offset), Ok(len)) = (to_off_t(offset), to_off_t(len)) else {
            return;
        };
        // SAFETY: `fd` is a live borrowed descriptor and `posix_fadvise` only
        // reads its scalar arguments.
        unsafe { libc::posix_fadvise(fd.as_raw_fd(), offset, len, libc::POSIX_FADV_WILLNEED) };
    }

    pub(super) fn evict_page_cache(fd: BorrowedFd<'_>, offset: u64, len: u64) -> SysResult<()> {
        let offset = to_off_t(offset)?;
        let len = to_off_t(len)?;
        // SAFETY: `fd` is a live borrowed descriptor and `posix_fadvise` only
        // reads its scalar arguments.
        let ret =
            unsafe { libc::posix_fadvise(fd.as_raw_fd(), offset, len, libc::POSIX_FADV_DONTNEED) };
        if ret == 0 {
            return Ok(());
        }
        // `posix_fadvise` returns the error number directly instead of setting
        // `errno`.
        Err(SysError::Errno(Errno::from_raw(ret)))
    }
}

#[cfg(not(target_os = "linux"))]
mod imp {
    use std::os::fd::BorrowedFd;

    use super::super::{SysError, SysResult};

    /// Darwin has no `RWF_NOWAIT`; a plain read could block on the device.
    pub(super) fn read_cached(_fd: BorrowedFd<'_>, _offset: u64, _dst: &mut [u8]) -> bool {
        false
    }

    /// Darwin has no `posix_fadvise`; reads find the data the ordinary way.
    pub(super) fn prefetch_page_cache(_fd: BorrowedFd<'_>, _offset: u64, _len: u64) {}

    /// Darwin has no `posix_fadvise`. `F_NOCACHE` changes the caching policy for
    /// all future I/O on the descriptor rather than evicting a range that is
    /// already resident, so it is not a substitute; `madvise` only applies to a
    /// mapping the caller owns. Report the gap and let callers decide.
    pub(super) fn evict_page_cache(_fd: BorrowedFd<'_>, _offset: u64, _len: u64) -> SysResult<()> {
        Err(SysError::Unsupported("evict_page_cache"))
    }
}
