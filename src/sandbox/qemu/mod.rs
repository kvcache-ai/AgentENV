//! QEMU (q35 + KVM) sandbox backend.
//!
//! [`QemuSandbox`] mirrors [`FirecrackerSandbox`](super::FirecrackerSandbox):
//! it shares the tools drive, OverlayBD rootfs, extra drives and network slot,
//! while QEMU's command line, QMP control socket and an in-namespace
//! metadata server replace Firecracker's API and MMDS. Windows guests boot
//! their own disk through UEFI, take their address over DHCP and expose
//! their console over VNC.

mod args;
mod config;
mod dhcp;
mod disk_image;
mod factory;
mod instance;
mod metadata;
mod qmp;
mod sandbox;

pub use disk_image::{prepare_disk, PreparedDisk, UnsupportedDisk};
pub use factory::QemuSandboxFactory;
pub use sandbox::QemuPausedState;
