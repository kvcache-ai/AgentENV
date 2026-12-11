pub mod client;
pub mod protocol;
pub(crate) mod runtime;
pub mod server;

pub use client::{
    CreateOverlaybdRuntimeDeviceRequest, InvalidRequestError, OverlaybdRuntimeDevice,
    UblkDaemonClient, UblkDaemonSpawnConfig,
};
pub use overlaybd::backend::registryfs_v2::{RegistryReadError, RegistryReadFailure};
pub use overlaybd::RestackSnapshotTerminalFailure;
pub use protocol::{
    AccessMode, DaemonRequest, DaemonResponse, DeviceRole, DeviceSpec, FailedRecovery,
    ResizeToolSpec, SnapshotDeviceResult,
};
pub use server::UblkDaemonServer;
pub use warm_pool::PoolConfig;
