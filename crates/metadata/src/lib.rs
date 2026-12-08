//! Unified SQL metadata service over embedded dispatch and HTTP JSON transport.
//!
//! Stores shared snapshots, GC pins, volumes, published OverlayBD images and
//! tags, asynchronous build jobs, and the common managed-layer DAG substrate.
mod build_jobs;
mod db;
mod error;
mod gc;
mod images;
mod layers;
mod pins;
mod server;
mod snapshots;
mod teams;
pub mod transport;
mod volumes;

pub use db::{migrations::MigrationStatus, DatabaseConfig};
pub use error::{MetaError, MetaResult};
pub use gc::{GcReport, GcStorage};
pub use server::MetaServer;
pub use snapshots::{SnapshotEntry, SnapshotState, TemplateEntry};
pub use transport::MetaClient;
