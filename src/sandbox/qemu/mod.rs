//! QEMU (q35 + KVM) sandbox backend.
//!
//! [`QemuSandbox`] mirrors [`FirecrackerSandbox`](super::FirecrackerSandbox):
//! it shares the tools drive, OverlayBD rootfs, extra drives and network slot,
//! while QEMU's command line, QMP control socket and an in-namespace
//! metadata server replace Firecracker's API and MMDS.

mod args;
mod config;
mod factory;
mod instance;
mod metadata;
mod qmp;
mod sandbox;

pub use factory::QemuSandboxFactory;
