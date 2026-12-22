//! Standalone snapshot disk OCI image export (`aenv-snapshot-image`) and inspection helpers.

mod service;
mod target;

pub use service::{SnapshotImageResult, SnapshotImageService};
