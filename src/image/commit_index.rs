use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use tracing::debug;

use super::oci_image::LayerConversionKey;
use crate::digest;

const INDEX_SCHEMA_VERSION: u32 = 1;
const OCI_SOURCE_KIND: &str = "oci-layer";
const MAX_DIGEST_SLUG_LEN: usize = 160;
pub(crate) const OVERLAYBD_COMMIT_FILE: &str = "overlaybd.commit";
pub(crate) const QCOW2_CACHE_FILE: &str = "disk.qcow2";

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub(crate) struct CommitIndex {
    schema: u32,
    source_kind: String,
    source_digest: String,
    pub(crate) commit_digest: String,
    pub(crate) size: u64,
    converter: String,
    virtual_size_gib: u64,
    mkfs: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    parent_commit_digest: Option<String>,
}

impl CommitIndex {
    pub(crate) fn oci_layer(key: &LayerConversionKey, commit_digest: String, size: u64) -> Self {
        Self {
            schema: INDEX_SCHEMA_VERSION,
            source_kind: OCI_SOURCE_KIND.to_string(),
            source_digest: key.source_layer_digest.clone(),
            commit_digest,
            size,
            converter: key.converter_id.clone(),
            virtual_size_gib: key.virtual_size_gib,
            mkfs: key.mkfs,
            parent_commit_digest: key.parent_commit_digest.clone(),
        }
    }

    pub(crate) fn matches_oci_context(&self, key: &LayerConversionKey) -> bool {
        self.schema == INDEX_SCHEMA_VERSION
            && self.source_kind == OCI_SOURCE_KIND
            && self.source_digest == key.source_layer_digest
            && self.converter == key.converter_id
            && self.virtual_size_gib == key.virtual_size_gib
            && self.mkfs == key.mkfs
            && self.parent_commit_digest == key.parent_commit_digest
    }

    pub(crate) async fn read(path: &Path) -> Result<Option<Self>> {
        let bytes = match tokio::fs::read(path).await {
            Ok(bytes) => bytes,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(err) => {
                return Err(err).with_context(|| format!("read commit index {}", path.display()));
            }
        };
        serde_json::from_slice(&bytes)
            .with_context(|| format!("parse commit index {}", path.display()))
            .map(Some)
    }

    pub(crate) async fn write(&self, path: &Path) -> Result<()> {
        let parent = path.parent().unwrap_or_else(|| Path::new("."));
        tokio::fs::create_dir_all(parent)
            .await
            .with_context(|| format!("create commit index dir {}", parent.display()))?;

        let tmp = tempfile::NamedTempFile::new_in(parent)
            .with_context(|| format!("create temp commit index in {}", parent.display()))?;
        let tmp_path = tmp.path().to_path_buf();

        tokio::fs::write(&tmp_path, serde_json::to_vec_pretty(self)?)
            .await
            .with_context(|| format!("write temp commit index {}", tmp_path.display()))?;
        tmp.persist(path)
            .map_err(|err| err.error)
            .with_context(|| {
                format!(
                    "move commit index {} to {}",
                    tmp_path.display(),
                    path.display()
                )
            })?;
        Ok(())
    }
}

pub(crate) fn digest_slug(digest: &str) -> String {
    let slug = match digest.split_once(':') {
        Some((algo, hex)) if !algo.is_empty() && !hex.is_empty() => format!("{algo}-{hex}"),
        _ => format!("unknown-{digest}"),
    };
    sanitize_filename_component(&slug, MAX_DIGEST_SLUG_LEN)
}

pub(crate) fn commit_dir(commit_store: &Path, digest: &str) -> PathBuf {
    commit_store.join(digest_slug(digest))
}

pub(crate) fn cached_payload_metadata(dir: &Path) -> std::io::Result<(PathBuf, fs::Metadata)> {
    let native = dir.join(OVERLAYBD_COMMIT_FILE);
    match fs::symlink_metadata(&native) {
        Ok(metadata) => Ok((native, metadata)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            let qcow2 = dir.join(QCOW2_CACHE_FILE);
            fs::symlink_metadata(&qcow2).map(|metadata| (qcow2, metadata))
        }
        Err(error) => Err(error),
    }
}

pub(crate) fn cached_commit_file_if_usable(
    commit_store: &Path,
    digest: &str,
    size: u64,
) -> Option<PathBuf> {
    let dir = commit_dir(commit_store, digest);
    if !fs::symlink_metadata(&dir).is_ok_and(|m| m.file_type().is_dir()) {
        return None;
    }
    let (path, metadata) = cached_payload_metadata(&dir).ok()?;
    if metadata.file_type().is_file() && metadata.len() == size {
        Some(path)
    } else {
        None
    }
}

fn accept_existing_commit_file(destination: &Path, digest: &str, size: u64) -> Result<PathBuf> {
    let metadata = fs::symlink_metadata(destination)
        .with_context(|| format!("stat existing commit cache file {}", destination.display()))?;
    if !metadata.file_type().is_file() {
        bail!(
            "commit cache file {} for {digest} is not a regular file",
            destination.display()
        );
    }
    let existing_size = metadata.len();
    if existing_size != size {
        bail!(
            "commit cache file {} size mismatch for {digest}: expected {size}, found {existing_size}",
            destination.display()
        );
    }
    Ok(destination.to_path_buf())
}

pub(crate) fn seed_commit_file_trusted_descriptor(
    commit_store: &Path,
    source: &Path,
    digest: &str,
    size: u64,
    filename: &str,
) -> Result<PathBuf> {
    let destination = commit_dir(commit_store, digest).join(filename);
    if let Some(existing) = cached_commit_file_if_usable(commit_store, digest, size) {
        return Ok(existing);
    }

    let parent = destination
        .parent()
        .with_context(|| format!("resolve commit cache parent for {}", destination.display()))?;
    match fs::symlink_metadata(parent) {
        Ok(meta) if meta.file_type().is_dir() => {}
        Ok(_) => bail!(
            "commit cache dir {} is not a real directory",
            parent.display()
        ),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => fs::create_dir_all(parent)
            .with_context(|| format!("create commit cache dir {}", parent.display()))?,
        Err(err) => {
            return Err(err).with_context(|| format!("stat commit cache dir {}", parent.display()));
        }
    }

    let source_len = fs::metadata(source)
        .with_context(|| format!("stat source commit {}", source.display()))?
        .len();
    if source_len != size {
        bail!(
            "trusted commit cache seed size mismatch for {}: descriptor says {size}, file has {source_len}",
            source.display()
        );
    }

    match fs::hard_link(source, &destination) {
        Ok(()) => return Ok(destination),
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
            return accept_existing_commit_file(&destination, digest, size);
        }
        Err(error) => {
            debug!(
                source = %source.display(),
                destination = %destination.display(),
                error = %error,
                "hard-link overlaybd commit cache seed failed; falling back to copy"
            );
        }
    }

    let temp = tempfile::NamedTempFile::new_in(parent)
        .with_context(|| format!("create temp commit cache file in {}", parent.display()))?;
    fs::copy(source, temp.path()).with_context(|| {
        format!(
            "copy trusted source commit {} to temp {}",
            source.display(),
            temp.path().display()
        )
    })?;
    if temp
        .as_file()
        .metadata()
        .with_context(|| format!("stat temp commit cache file {}", temp.path().display()))?
        .len()
        != size
    {
        bail!(
            "trusted commit cache seed temp size mismatch for {}: expected {size}",
            source.display()
        );
    }
    temp.as_file()
        .sync_all()
        .with_context(|| format!("sync temp commit cache file {}", temp.path().display()))?;

    match temp.persist_noclobber(&destination) {
        Ok(_) => Ok(destination),
        Err(error) if error.error.kind() == std::io::ErrorKind::AlreadyExists => {
            accept_existing_commit_file(&destination, digest, size)
        }
        Err(error) => Err(error.error).with_context(|| {
            format!(
                "persist temp commit cache file {} to {}",
                error.file.path().display(),
                destination.display()
            )
        }),
    }
}

pub(crate) fn index_path(index_dir: &Path, key: &LayerConversionKey) -> PathBuf {
    #[derive(Serialize)]
    #[serde(rename_all = "camelCase")]
    struct IndexPathContext<'a> {
        converter: &'a str,
        virtual_size_gib: u64,
        mkfs: bool,
        parent_commit_digest: Option<&'a str>,
    }

    let context = serde_json::to_vec(&IndexPathContext {
        converter: &key.converter_id,
        virtual_size_gib: key.virtual_size_gib,
        mkfs: key.mkfs,
        parent_commit_digest: key.parent_commit_digest.as_deref(),
    })
    .expect("serialize commit index path context");
    index_dir
        .join(digest_slug(&key.source_layer_digest))
        .join(format!("sha256-{}.json", digest::sha256_hex(&context)))
}

pub(crate) fn sanitize_filename_component(value: &str, max_len: usize) -> String {
    let mut component = value
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' || c == '.' {
                c
            } else {
                '-'
            }
        })
        .collect::<String>();
    component.truncate(max_len);
    component
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn digest_slug_uses_algo_prefix() {
        assert_eq!(digest_slug("sha256:abc123"), "sha256-abc123");
    }

    #[test]
    fn digest_slug_is_bounded() {
        let digest = format!("sha256:{}", "a".repeat(MAX_DIGEST_SLUG_LEN * 2));
        assert_eq!(digest_slug(&digest).len(), MAX_DIGEST_SLUG_LEN);
    }

    #[test]
    fn accept_existing_commit_file_checks_size() {
        let temp = tempfile::tempdir().expect("tempdir");
        let destination = temp.path().join("overlaybd.commit");
        std::fs::write(&destination, b"sealed delta").expect("write destination");

        let accepted =
            accept_existing_commit_file(&destination, "sha256:existing", 12).expect("accept");
        assert_eq!(accepted, destination);

        let err = accept_existing_commit_file(&accepted, "sha256:existing", 11)
            .expect_err("size mismatch should fail");
        assert!(err.to_string().contains("size mismatch"));
    }

    #[test]
    fn seed_commit_file_trusted_descriptor_links_without_hashing() {
        let temp = tempfile::tempdir().expect("tempdir");
        let source = temp.path().join("snapshot.commit");
        std::fs::write(&source, b"sealed delta").expect("write source");

        let cached = seed_commit_file_trusted_descriptor(
            &temp.path().join("commits"),
            &source,
            "sha256:trusted",
            12,
            OVERLAYBD_COMMIT_FILE,
        )
        .expect("trusted seed");

        assert_eq!(
            cached,
            temp.path()
                .join("commits")
                .join(digest_slug("sha256:trusted"))
                .join(OVERLAYBD_COMMIT_FILE)
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;

            assert_eq!(
                std::fs::metadata(&source).expect("source metadata").ino(),
                std::fs::metadata(&cached).expect("cached metadata").ino()
            );
        }
        assert_eq!(std::fs::read(cached).expect("read cached"), b"sealed delta");
    }

    #[test]
    fn seed_commit_file_trusted_descriptor_rejects_size_mismatch() {
        let temp = tempfile::tempdir().expect("tempdir");
        let source = temp.path().join("snapshot.commit");
        std::fs::write(&source, b"sealed delta").expect("write source");

        let err = seed_commit_file_trusted_descriptor(
            &temp.path().join("commits"),
            &source,
            "sha256:trusted",
            11,
            OVERLAYBD_COMMIT_FILE,
        )
        .expect_err("size mismatch should fail");

        assert!(err.to_string().contains("size mismatch"));
    }

    #[test]
    fn oci_index_context_checks_parent_commit() {
        let with_parent = LayerConversionKey {
            source_layer_digest: "sha256:oci".into(),
            converter_id: "converter".into(),
            virtual_size_gib: 64,
            mkfs: false,
            parent_commit_digest: Some("sha256:parent".into()),
        };
        let without_parent = LayerConversionKey {
            parent_commit_digest: None,
            ..with_parent.clone()
        };
        let index = CommitIndex::oci_layer(&with_parent, "sha256:commit".into(), 123);

        assert!(index.matches_oci_context(&with_parent));
        assert!(!index.matches_oci_context(&without_parent));

        let root = Path::new("/cache/indexes");
        let path_with = index_path(root, &with_parent);
        assert_eq!(path_with.parent().unwrap(), root.join("sha256-oci"));
        assert_ne!(index_path(root, &without_parent), path_with);
    }
}
