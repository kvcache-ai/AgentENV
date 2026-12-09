//! Firecracker-based sandbox backend implementation.
//!
//! Provides [`FirecrackerSandbox`] (the concrete VM-backed sandbox) and
//! [`FirecrackerSandboxFactory`] which wires sandbox configuration from the
//! global [`ConfigManager`][crate::cfg::ConfigManager].

mod config;
mod connector;
mod factory;
mod instance;
mod memory_snapshot;
mod mmds;
mod pool;
mod process_vm_reader;
pub(crate) mod resources;
mod sandbox;
mod socket;
mod startup_pack;

pub use config::{
    FirecrackerCommonConfig, FirecrackerRuntimePolicy, FirecrackerSandboxConfig,
    FirecrackerSnapshotConfig,
};
pub use factory::FirecrackerSandboxFactory;
pub(super) use instance::FirecrackerInstance;
pub(super) use memory_snapshot::MemoryCaptureMode;
pub(crate) use memory_snapshot::{capture_memory_snapshot, save_paused_memory};
pub(crate) use mmds::MmdsMetadata;
pub use pool::FirecrackerPool;
pub(crate) use sandbox::canonicalized_runtime_owned_roots;
pub use sandbox::{FirecrackerPausedState, FirecrackerSandbox};
