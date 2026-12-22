use std::path::Path;

use super::acr::SourceRegistryRepository;
use super::regctl::Regctl;
use crate::digest::FileDigest;
use crate::layer::LayerRef;
use crate::repository::{
    same_repo_blob_url, BlobKey, BlobLocation, Repository, RepositoryError, RepositoryResult,
};

pub(super) fn is_managed_source(repository: &dyn Repository, url: &str) -> bool {
    repository
        .managed_layers_repo_blob_url()
        .is_some_and(|managed| same_repo_blob_url(url, &managed))
}

pub(super) fn checked_layer_size(
    digest: &str,
    declared: u64,
    actual: u64,
) -> RepositoryResult<u64> {
    if actual == 0 || (declared != 0 && declared != actual) {
        return Err(RepositoryError::IntegrityMismatch {
            artifact: format!("layer '{digest}'"),
            expected: if declared == 0 {
                "nonzero size".into()
            } else {
                declared.to_string()
            },
            actual: actual.to_string(),
        });
    }
    Ok(actual)
}

/// A zero in a historical record means the length is unknown. Resolve it
/// against the content-addressed blob before publishing a new descriptor.
pub(super) async fn fill_missing_layer_size(
    layer: &mut LayerRef,
    repository: &dyn Repository,
    regctl: &Regctl,
    retained_file: Option<&Path>,
    target_repository: Option<&str>,
) -> RepositoryResult<()> {
    let (digest, size, source_url) = match layer {
        LayerRef::Managed(layer) => (&layer.digest, &mut layer.size, None),
        LayerRef::External(layer) => (&layer.digest, &mut layer.size, Some(&layer.repo_blob_url)),
    };
    if *size != 0 {
        return Ok(());
    }
    if let Some(target) = target_repository {
        if let Some(actual) = regctl.blob_size(target, digest).await? {
            *size = checked_layer_size(digest, 0, actual)?;
            return Ok(());
        }
    }

    let external = source_url.filter(|url| !is_managed_source(repository, url));
    let actual = if let Some(url) = external {
        let source = SourceRegistryRepository::parse(url)?;
        let name = format!("{}/{}", source.registry, source.repository);
        regctl.require_blob_size(&name, digest).await?
    } else {
        let key = BlobKey::Layer(digest.clone());
        match repository.stat_blob(&key).await? {
            Some(size) => size,
            None => {
                // POSIX publication can restore a missing destination from the
                // retained capture file. Verify its digest before trusting its size.
                let (Some(file), BlobLocation::Local(_)) =
                    (retained_file, repository.locate_blob(&key)?)
                else {
                    return Err(RepositoryError::ManagedLayerNotFound {
                        digest: digest.clone(),
                    });
                };
                let actual = FileDigest::describe(file)
                    .await
                    .map_err(|error| RepositoryError::backend("read retained layer", error))?;
                if actual.sha256 != *digest {
                    return Err(RepositoryError::IntegrityMismatch {
                        artifact: file.display().to_string(),
                        expected: digest.clone(),
                        actual: actual.sha256,
                    });
                }
                actual.size
            }
        }
    };
    *size = checked_layer_size(digest, 0, actual)?;
    Ok(())
}
