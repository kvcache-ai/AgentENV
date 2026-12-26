//! StratoVirt UFFD handoff and page-fault service.
use std::fs::File;
use std::io::{self, Read};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::fs::{FileExt, PermissionsExt};
use std::os::unix::net::UnixStream as StdUnixStream;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{bail, ensure, Context, Result};
use linux_raw_sys::general::{uffd_msg, uffdio_copy, UFFD_EVENT_PAGEFAULT};
use linux_raw_sys::ioctl::UFFDIO_COPY;
use nix::sys::signal::{kill, Signal};
use nix::unistd::Pid;
use tokio::net::UnixListener;
use tokio::sync::oneshot;

use super::memory::{validate_regions, Region};
use super::{StratoVirtVm, QMP_READY_TIMEOUT};

const PAGE: usize = 4096;

pub(crate) fn check_support() -> Result<()> {
    // SAFETY: short-lived descriptor, never shared.
    let fd = unsafe { libc::syscall(libc::SYS_userfaultfd, libc::O_CLOEXEC | libc::O_NONBLOCK) };
    if fd < 0 {
        return Err(io::Error::last_os_error())
            .context("StratoVirt layered memory requires userfaultfd access");
    }
    // SAFETY: fd was just returned by the kernel.
    drop(unsafe { OwnedFd::from_raw_fd(fd as i32) });
    Ok(())
}

pub(crate) struct Handoff {
    listener: UnixListener,
    _directory: tempfile::TempDir,
    pub(crate) socket: PathBuf,
    image: File,
}

impl Handoff {
    pub(crate) fn bind(runtime: &Path, image: &Path) -> Result<Self> {
        let directory = tempfile::Builder::new()
            .prefix("uffd-")
            .permissions(PermissionsExt::from_mode(0o700))
            .tempdir_in(runtime)?;
        let socket = directory.path().join("memory.sock");
        let listener = std::os::unix::net::UnixListener::bind(&socket)?;
        listener.set_nonblocking(true)?;
        let listener = UnixListener::from_std(listener)?;
        Ok(Self {
            listener,
            _directory: directory,
            socket,
            image: File::open(image).context("open shared OverlayBD memory device")?,
        })
    }

    pub(crate) async fn start(self, vm: &mut StratoVirtVm, size: u64) -> Result<PageServer> {
        let pid = vm.child.id().context("missing StratoVirt process")? as i32;
        let (peer, _) = tokio::select! {
            accepted = tokio::time::timeout(QMP_READY_TIMEOUT, self.listener.accept()) =>
                accepted.context("timed out waiting for StratoVirt userfaultfd")??,
            status = vm.child.wait() => bail!("StratoVirt exited before UFFD handoff: {}", status?),
        };
        if let Ok(cred) = peer.peer_cred() {
            ensure!(cred.pid() == Some(pid), "unexpected userfaultfd peer");
        }
        let peer = peer.into_std()?;
        // The worker uses blocking recvmsg. Accept can precede the fd send.
        peer.set_nonblocking(false)?;
        peer.set_read_timeout(Some(Duration::from_secs(5)))?;
        let (ready_tx, ready_rx) = oneshot::channel::<Result<()>>();
        let (done_tx, done_rx) = oneshot::channel();
        let counters = Arc::new(FaultStats::default());
        let stop = Arc::new(AtomicBool::new(false));
        let stop_thread = Arc::clone(&stop);
        std::thread::Builder::new()
            .name("sv-page-faults".into())
            .spawn(move || {
                let result = (|| {
                    let (fd, regions) = receive(&peer, size)?;
                    let _ = ready_tx.send(Ok(()));
                    serve(&fd, &regions, &self.image, &counters, &stop_thread)
                })();
                if let Err(error) = &result {
                    tracing::error!(pid, error = %format_args!("{error:#}"), "StratoVirt fault service failed");
                    let _ = kill(Pid::from_raw(pid), Signal::SIGKILL);
                }
                let _ = done_tx.send(result);
            })?;
        match ready_rx.await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => bail!("{error:#}"),
            Err(_) => bail!("StratoVirt UFFD handoff closed"),
        }
        Ok(PageServer {
            done: done_rx,
            stop,
        })
    }
}

#[derive(Default)]
struct FaultStats {
    faults: AtomicU64,
    copy_ns: AtomicU64,
}

pub(crate) struct PageServer {
    done: oneshot::Receiver<Result<()>>,
    stop: Arc<AtomicBool>,
}

impl PageServer {
    pub(crate) async fn finish(self) -> Result<()> {
        self.stop.store(true, Ordering::SeqCst);
        self.done.await.context("StratoVirt fault worker exited")?
    }
}

fn recv_fds(stream: &StdUnixStream, buffer: &mut [u8]) -> Result<(usize, Vec<OwnedFd>)> {
    let mut iov = libc::iovec {
        iov_base: buffer.as_mut_ptr().cast(),
        iov_len: buffer.len(),
    };
    let mut cmsg_buf = [0usize; 8];
    let mut msg: libc::msghdr = unsafe { std::mem::zeroed() };
    msg.msg_iov = &mut iov;
    msg.msg_iovlen = 1;
    msg.msg_control = cmsg_buf.as_mut_ptr().cast();
    msg.msg_controllen = std::mem::size_of_val(&cmsg_buf);
    // SAFETY: valid pointers and lengths for one recvmsg call.
    let n = unsafe { libc::recvmsg(stream.as_raw_fd(), &mut msg, libc::MSG_CMSG_CLOEXEC) };
    if n < 0 {
        return Err(io::Error::last_os_error()).context("receive StratoVirt UFFD handoff");
    }
    let mut fds = Vec::new();
    // SAFETY: kernel supplied cmsghdrs in cmsg_buf within msg_controllen.
    let mut cmsg = unsafe { libc::CMSG_FIRSTHDR(&msg) };
    while !cmsg.is_null() {
        let header = unsafe { &*cmsg };
        if header.cmsg_level == libc::SOL_SOCKET && header.cmsg_type == libc::SCM_RIGHTS {
            let payload_len = header.cmsg_len as usize - unsafe { libc::CMSG_LEN(0) } as usize;
            let count = payload_len / std::mem::size_of::<libc::c_int>();
            let data = unsafe { libc::CMSG_DATA(cmsg) };
            for index in 0..count {
                let mut raw = 0i32;
                unsafe {
                    std::ptr::copy_nonoverlapping(
                        data.add(index * std::mem::size_of::<libc::c_int>()),
                        (&mut raw as *mut i32).cast::<u8>(),
                        std::mem::size_of::<libc::c_int>(),
                    );
                }
                // SAFETY: fd ownership was transferred by SCM_RIGHTS.
                fds.push(unsafe { OwnedFd::from_raw_fd(raw) });
            }
        }
        cmsg = unsafe { libc::CMSG_NXTHDR(&msg, cmsg) };
    }
    ensure!(
        msg.msg_flags & (libc::MSG_CTRUNC | libc::MSG_TRUNC) == 0,
        "truncated UFFD handoff"
    );
    Ok((n as usize, fds))
}

pub(crate) fn receive(mut peer: &StdUnixStream, size: u64) -> Result<(OwnedFd, Vec<Region>)> {
    let mut buffer = vec![0u8; 64 * 1024];
    let (mut len, mut fds) = recv_fds(peer, &mut buffer)?;
    ensure!(
        fds.len() == 1,
        "expected one userfaultfd descriptor, got {}",
        fds.len()
    );
    let mut regions: Vec<Region> = loop {
        match serde_json::from_slice(&buffer[..len]) {
            Ok(regions) => break regions,
            Err(error) if error.is_eof() && len < buffer.len() => {
                let read = peer.read(&mut buffer[len..])?;
                ensure!(read > 0, "incomplete StratoVirt UFFD regions");
                len += read;
            }
            Err(error) => return Err(error).context("decode StratoVirt UFFD regions"),
        }
    };
    validate_regions(&mut regions, size)?;
    Ok((fds.remove(0), regions))
}

pub(crate) fn image_offset(regions: &[Region], address: u64) -> Result<u64> {
    for region in regions {
        if let Some(offset) = address.checked_sub(region.base_host_virt_addr) {
            if offset < region.size {
                return Ok(region.offset + offset);
            }
        }
    }
    bail!("fault outside registered RAM")
}

fn serve(
    fd: &OwnedFd,
    regions: &[Region],
    image: &File,
    stats: &FaultStats,
    stop: &AtomicBool,
) -> Result<()> {
    let mut pollfd = libc::pollfd {
        fd: fd.as_raw_fd(),
        events: libc::POLLIN,
        revents: 0,
    };
    let mut bytes = [0u8; std::mem::size_of::<uffd_msg>()];
    loop {
        if stop.load(Ordering::SeqCst) {
            return Ok(());
        }
        // SAFETY: pollfd points to one valid descriptor.
        let ready = unsafe { libc::poll(&mut pollfd, 1, 100) };
        if ready < 0 {
            let error = io::Error::last_os_error();
            if error.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return Err(error).context("poll StratoVirt userfaultfd");
        }
        if ready == 0 {
            continue;
        }
        if pollfd.revents & libc::POLLIN == 0 {
            return Ok(());
        }
        // SAFETY: the buffer fits one kernel uffd_msg.
        let n = unsafe { libc::read(fd.as_raw_fd(), bytes.as_mut_ptr().cast(), bytes.len()) };
        if n < 0 {
            let error = io::Error::last_os_error();
            if matches!(error.raw_os_error(), Some(libc::EINTR | libc::EAGAIN)) {
                continue;
            }
            return Err(error).context("read StratoVirt userfaultfd event");
        }
        if n == 0 {
            return Ok(());
        }
        ensure!(n as usize == bytes.len(), "short userfaultfd event");
        // SAFETY: one complete message, with no alignment guarantee.
        let event = unsafe { bytes.as_ptr().cast::<uffd_msg>().read_unaligned() };
        ensure!(
            u32::from(event.event) == UFFD_EVENT_PAGEFAULT,
            "unexpected userfaultfd event"
        );
        // SAFETY: the event tag selects the pagefault union member. This is a
        // host address. The validated regions bound its offset in guest RAM.
        let address = unsafe { event.arg.pagefault.address } & !(PAGE as u64 - 1);
        let offset = image_offset(regions, address)?;
        let mut page = [0u8; PAGE];
        image
            .read_exact_at(&mut page, offset)
            .context("read OverlayBD memory page")?;
        let copy_start = std::time::Instant::now();
        copy_page(fd, address, &page)?;
        stats.faults.fetch_add(1, Ordering::Relaxed);
        stats
            .copy_ns
            .fetch_add(copy_start.elapsed().as_nanos() as u64, Ordering::Relaxed);
    }
}

fn copy_page(fd: &OwnedFd, address: u64, page: &[u8; PAGE]) -> Result<()> {
    let mut op = uffdio_copy {
        dst: address,
        src: page.as_ptr() as u64,
        len: PAGE as u64,
        mode: 0,
        copy: 0,
    };
    loop {
        // SAFETY: UFFDIO_COPY uses this exact in/out ABI; buffers live across call.
        let result = unsafe { libc::ioctl(fd.as_raw_fd(), UFFDIO_COPY as _, &mut op) };
        if result == 0 {
            ensure!(op.copy == PAGE as i64, "short UFFDIO_COPY");
            return Ok(());
        }
        let error = io::Error::last_os_error();
        match error.raw_os_error() {
            Some(libc::EINTR) => continue,
            Some(libc::EEXIST | libc::EAGAIN) => return Ok(()),
            _ => return Err(error).context("install StratoVirt guest page"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use std::os::fd::AsFd;

    fn send_fixture(stream: &StdUnixStream, payload: &[u8], fd: Option<&File>) -> Result<()> {
        let mut iov = libc::iovec {
            iov_base: payload.as_ptr() as *mut _,
            iov_len: payload.len(),
        };
        let mut cmsg_buf = [0usize; 8];
        let mut msg: libc::msghdr = unsafe { std::mem::zeroed() };
        msg.msg_iov = &mut iov;
        msg.msg_iovlen = 1;
        if let Some(fd) = fd {
            msg.msg_control = cmsg_buf.as_mut_ptr().cast();
            msg.msg_controllen =
                unsafe { libc::CMSG_SPACE(std::mem::size_of::<libc::c_int>() as u32) } as usize;
            // SAFETY: cmsg buffer large enough; message header zeroed.
            unsafe {
                let cmsg = libc::CMSG_FIRSTHDR(&msg);
                (*cmsg).cmsg_level = libc::SOL_SOCKET;
                (*cmsg).cmsg_type = libc::SCM_RIGHTS;
                (*cmsg).cmsg_len =
                    libc::CMSG_LEN(std::mem::size_of::<libc::c_int>() as u32) as usize;
                let raw = fd.as_fd().as_raw_fd() as libc::c_int;
                std::ptr::copy_nonoverlapping(
                    (&raw as *const i32).cast::<u8>(),
                    libc::CMSG_DATA(cmsg),
                    std::mem::size_of::<libc::c_int>(),
                );
            }
        }
        let n = unsafe { libc::sendmsg(stream.as_raw_fd(), &msg, 0) };
        if n < 0 {
            return Err(io::Error::last_os_error().into());
        }
        Ok(())
    }

    #[test]
    fn vmm_stratovirt_uffd_fixture_receives_descriptor_and_maps_address() -> Result<()> {
        let (mut sender, receiver) = StdUnixStream::pair()?;
        let file = tempfile::NamedTempFile::new()?;
        let fixture =
            br#"[{"base_host_virt_addr":65536,"offset":0,"size":8192,"page_size_kib":4096}]"#;
        send_fixture(&sender, &fixture[..1], Some(file.as_file()))?;
        sender.write_all(&fixture[1..])?;
        let (_fd, regions) = receive(&receiver, 8192)?;
        assert_eq!(image_offset(&regions, 69632)?, 4096);
        assert!(image_offset(&regions, 73728).is_err());
        assert_eq!(image_offset(&regions, 70000)?, 4464);
        Ok(())
    }

    #[test]
    fn vmm_stratovirt_uffd_rejects_missing_descriptor() -> Result<()> {
        let (sender, receiver) = StdUnixStream::pair()?;
        let fixture =
            br#"[{"base_host_virt_addr":65536,"offset":0,"size":8192,"page_size_kib":4096}]"#;
        send_fixture(&sender, fixture, None)?;
        assert!(receive(&receiver, 8192).is_err());
        Ok(())
    }

    #[test]
    fn vmm_stratovirt_uffd_rejects_out_of_range_address() -> Result<()> {
        let mut regions = vec![Region {
            base_host_virt_addr: 65536,
            offset: 0,
            size: 8192,
            page_size: 4096,
        }];
        validate_regions(&mut regions, 8192)?;
        assert!(image_offset(&regions, 0).is_err());
        assert!(image_offset(&regions, 73728).is_err());
        Ok(())
    }
}
