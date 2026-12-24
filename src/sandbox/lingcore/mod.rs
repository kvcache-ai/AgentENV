//! `lingcore` process sandbox backend.
//!
//! Runs each guest in a `lingcore` process over its control socket.

mod config;
mod factory;
mod instance;
mod sandbox;

pub use config::{LingcoreCommonConfig, LingcoreSandboxConfig, LingcoreSnapshotConfig};
pub use factory::LingcoreSandboxFactory;
pub use sandbox::{LingcorePausedState, LingcoreSandbox};
