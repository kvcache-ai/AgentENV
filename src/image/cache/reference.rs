//! Records of which cached source image a registry reference resolved to.
//!
//! A record lets a later resolution of the same reference find the image on
//! this node without asking the registry. It holds no image data: it names a
//! source image config, and is only as good as that config. A record whose
//! config is gone is ignored by readers and removed by cache maintenance.

use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};

use super::service::stage_temp_file;
use crate::digest;

/// What a registry reference resolved to on this node.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ImageReferenceRecord {
    /// The fully-qualified reference that was resolved, such as
    /// `registry.example.com/team/app:v1`.
    pub(crate) reference: String,
    /// The same image by the digest of its source manifest.
    pub(crate) source_image_ref: String,
    /// The manifest digest that keys the cached source image config: the
    /// source manifest, or the OverlayBD referrer used in its place.
    pub(crate) manifest_digest: String,
    /// The repository scope that keys the cached source image config.
    pub(crate) repository_scope: Option<String>,
    /// The format of the manifest named by `manifest_digest`.
    pub(crate) image_format: String,
    /// The source manifest to publish as the pulled-image tag of
    /// `reference`, when the image is one that can be published.
    pub(crate) pulled_manifest_digest: Option<String>,
}

pub(super) fn record_path(reference_dir: &Path, reference: &str) -> PathBuf {
    reference_dir.join(format!("{}.json", digest::sha256_hex(reference.as_bytes())))
}

/// Reads the record of `reference`, or `None` when there is none.
pub(super) async fn read_record(
    reference_dir: &Path,
    reference: &str,
) -> Result<Option<ImageReferenceRecord>> {
    let path = record_path(reference_dir, reference);
    let Some(record) = read_record_file(&path).await? else {
        return Ok(None);
    };
    // The file name is a hash of the reference.
    Ok((record.reference == reference).then_some(record))
}

pub(super) enum StoredRecord {
    Found(ImageReferenceRecord),
    Missing,
    Malformed,
}

pub(super) async fn read_record_file(path: &Path) -> Result<Option<ImageReferenceRecord>> {
    let bytes = match tokio::fs::read(path).await {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => {
            return Err(error)
                .with_context(|| format!("read image reference record {}", path.display()))
        }
    };
    let record = serde_json::from_slice(&bytes)
        .with_context(|| format!("parse image reference record {}", path.display()))?;
    Ok(Some(record))
}

/// Reads a reference record for maintenance, distinguishing malformed JSON
/// (which can be unlinked) from filesystem I/O errors (which propagate).
pub(super) async fn inspect_record_file(path: &Path) -> Result<StoredRecord> {
    let bytes = match tokio::fs::read(path).await {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(StoredRecord::Missing);
        }
        Err(error) => {
            return Err(error)
                .with_context(|| format!("read image reference record {}", path.display()))
        }
    };
    match serde_json::from_slice(&bytes) {
        Ok(record) => Ok(StoredRecord::Found(record)),
        Err(_) => Ok(StoredRecord::Malformed),
    }
}

pub(super) async fn write_record(
    reference_dir: &Path,
    record: &ImageReferenceRecord,
) -> Result<()> {
    let target = record_path(reference_dir, &record.reference);
    let bytes = serde_json::to_vec_pretty(record).context("serialize image reference record")?;
    tokio::task::spawn_blocking(move || -> Result<()> {
        let tmp = stage_temp_file(&target, &bytes, "image reference record")?;
        tmp.persist(&target)
            .map_err(|e| e.error)
            .with_context(|| format!("persist image reference record {}", target.display()))?;
        Ok(())
    })
    .await
    .context("join image reference record write")?
}
