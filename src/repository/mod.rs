//! Durable blob and content-addressed layer storage shared across nodes.

pub mod backends;
pub mod errors;
pub mod interfaces;
mod layers;
mod layout;

pub(crate) use backends::managed_layers_repo_blob_url_from_config;
pub use backends::open_from_config;
pub use errors::{RepositoryError, RepositoryResult};
pub use interfaces::{BlobBody, BlobLocation, LayerRole, PublishPolicy, Repository};
#[cfg(test)]
pub(crate) use layers::reuse_tests::write_sealed_disk;
pub(crate) use layers::{
    layer_chain_for_refs, materialize_layer_config, same_repo_blob_url,
    store_disk_layers_with_uploads, LayerRecovery, LayerUploads, RepositoryLayerWriter,
};
pub use layout::{BlobKey, SnapshotFile};
