use super::*;
use crate::cfg::OverlaybdCompressionAlgorithm;
use crate::repository::backends::PosixFsRepository;

const LZ4: OverlaybdCompactOutput = OverlaybdCompactOutput::ZFile {
    algorithm: OverlaybdCompressionAlgorithm::Lz4,
    workers: 4,
};

/// Write a sealed disk with one populated page for publication tests.
pub(crate) async fn write_sealed_disk(path: &Path, byte: u8) -> anyhow::Result<LayerFile> {
    use overlaybd::backend::local::LocalFile;
    use overlaybd::index_file::{create_file_rw, LayerInfo, RwLayout};
    use overlaybd::layer::RestackResult;
    use overlaybd::virtual_file::VirtualFile;
    use std::sync::Arc;

    let mut info = LayerInfo::new(
        Arc::new(LocalFile::new(path)?),
        Some(Arc::new(LocalFile::new(path.with_extension("index"))?)),
        8192,
    );
    info.rw_layout = RwLayout::HybridLogStructured;
    let upper = create_file_rw(info).await?;
    upper.write_at(0, &[byte; 4096]).await?;
    let descriptor = upper.close_seal().await?;
    drop(upper);
    let restack = RestackResult {
        sealed_upper: LayerFile::from_path(path.to_owned(), descriptor).await?,
        compacted_lowers: None,
    };
    Ok(restack.with_shared_exports().sealed_upper)
}

async fn seal(path: &Path, byte: u8) -> anyhow::Result<LayerSource> {
    Ok(LayerSource::File(write_sealed_disk(path, byte).await?))
}

#[tokio::test]
async fn successive_captures_prepare_only_the_new_disk_layer() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let repo = PosixFsRepository::new(root.path().join("repo"));
    let mut live = LayerChain::default();
    let mut previous = Vec::new();
    for turn in 1..=3 {
        live.layers
            .push(seal(&root.path().join(format!("{turn}.commit")), turn).await?);
        let capture = tempfile::tempdir_in(root.path())?;
        let mut retained = live.clone();
        for (index, source) in retained.layers.iter_mut().enumerate() {
            let path = capture.path().join(format!("{index}.commit"));
            std::fs::copy(source.path().unwrap(), &path)?;
            source.relocate_file(path);
        }
        let mut writer = RepositoryLayerWriter::new(&repo);
        writer.compression = LZ4;
        let layers = writer
            .store_disk_chain(&retained, LayerRole::Rootfs)
            .await?;
        assert!(layers.starts_with(&previous));
        assert_eq!(layers.len(), usize::from(turn));
        assert_eq!(
            writer.into_local_layers().prepared.len(),
            1,
            "new preparations on turn {turn}"
        );
        previous = layers;
    }
    Ok(())
}

async fn publish(
    repo: &impl Repository,
    source: &LayerSource,
    output: OverlaybdCompactOutput,
) -> RepositoryResult<(ManagedLayerRef, LayerUploads)> {
    let mut writer = RepositoryLayerWriter::new(repo);
    writer.compression = output;
    let chain = LayerChain::from(vec![source.clone()]);
    let layers = writer
        .store_disk_chain(&chain, LayerRole::AttachedDrive)
        .await?;
    let [LayerRef::Managed(layer)] = layers.as_slice() else {
        panic!("expected one managed disk layer");
    };
    Ok((layer.clone(), writer.into_local_layers()))
}

#[tokio::test]
async fn concurrent_captures_share_one_preparation() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let repo = PosixFsRepository::new(root.path().join("repo"));
    let source = seal(&root.path().join("disk.commit"), 0xAB).await?;
    let ((first, a), (second, b)) =
        tokio::try_join!(publish(&repo, &source, LZ4), publish(&repo, &source, LZ4))?;
    assert_eq!(first, second);
    assert_eq!(a.prepared.len() + b.prepared.len(), 1);
    assert_eq!(a.reused.len() + b.reused.len(), 1);
    Ok(())
}

#[tokio::test]
async fn missing_object_is_rebuilt_but_a_wrong_size_fails() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let repo = PosixFsRepository::new(root.path().join("repo"));
    let source = seal(&root.path().join("disk.commit"), 0xBC).await?;
    let (first, _) = publish(&repo, &source, LZ4).await?;
    let key = BlobKey::Layer(first.digest.clone());
    let bytes = repo.read_blob(&key).await?;
    repo.delete_blob(&key).await?;
    let (again, upload) = publish(&repo, &source, LZ4).await?;
    assert_eq!(first, again);
    assert_eq!(upload.prepared.len(), 1);
    assert_eq!(repo.read_blob(&key).await?, bytes);
    let BlobLocation::Local(path) = repo.locate_blob(&key)? else {
        unreachable!()
    };
    repo.delete_blob(&key).await?;
    std::fs::write(path, b"truncated")?;
    assert!(matches!(
        publish(&repo, &source, LZ4).await,
        Err(RepositoryError::IntegrityMismatch { .. })
    ));
    Ok(())
}

#[tokio::test]
async fn missing_object_cannot_be_repaired_with_changed_source_bytes() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let repo = PosixFsRepository::new(root.path().join("repo"));
    let path = root.path().join("disk.commit");
    let source = seal(&path, 0xCD).await?;
    let (first, _) = publish(&repo, &source, LZ4).await?;
    let key = BlobKey::Layer(first.digest);
    repo.delete_blob(&key).await?;
    let mut bytes = std::fs::read(&path)?;
    bytes[4096] ^= 1;
    std::fs::write(&path, bytes)?;
    assert!(matches!(
        publish(&repo, &source, LZ4).await,
        Err(RepositoryError::IntegrityMismatch { .. })
    ));
    assert!(!repo.has_blob(&key).await?);
    Ok(())
}

#[tokio::test]
async fn reuse_checks_the_retained_seal_and_output_format() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let repo = PosixFsRepository::new(root.path().join("repo"));
    let mut source = seal(&root.path().join("original.commit"), 0xDA).await?;
    let (compressed, _) = publish(&repo, &source, LZ4).await?;
    let blocked = root.path().join("blocked");
    std::fs::write(&blocked, b"file in place of repository directory")?;
    let broken = PosixFsRepository::new(blocked);
    assert!(publish(&broken, &source, OverlaybdCompactOutput::Raw)
        .await
        .is_err());
    let (_, again) = publish(&repo, &source, LZ4).await?;
    assert_eq!(again.reused.len(), 1);

    let (raw, upload) = publish(&repo, &source, OverlaybdCompactOutput::Raw).await?;
    assert_ne!(compressed.digest, raw.digest);
    assert_eq!(compressed.uuid, raw.uuid);
    assert_eq!(upload.prepared.len(), 1);
    let other = seal(&root.path().join("other.commit"), 0xDB).await?;
    source.relocate_file(other.path().unwrap().to_owned());
    let error = publish(&repo, &source, OverlaybdCompactOutput::Raw)
        .await
        .unwrap_err();
    assert!(format!("{error:#?}").contains("layer identity changed"));
    Ok(())
}

#[tokio::test]
async fn sharing_does_not_survive_serialization_or_extend_to_memory() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let repo = PosixFsRepository::new(root.path().join("repo"));
    let source = seal(&root.path().join("disk.commit"), 0xEF).await?;
    let bytes = serde_json::to_vec(&source)?;
    let (published, _) = publish(&repo, &source, LZ4).await?;
    assert_eq!(bytes, serde_json::to_vec(&source)?);
    let reopened: LayerSource = serde_json::from_slice(&bytes)?;
    assert_eq!(reopened, source);
    let (again, upload) = publish(&repo, &reopened, LZ4).await?;
    assert_eq!(published, again);
    assert_eq!(upload.prepared.len(), 1);
    let mut memory = RepositoryLayerWriter::new(&repo);
    memory.compression = LZ4;
    memory
        .store_memory_chain(&LayerChain::from(vec![source]))
        .await?;
    assert_eq!(memory.into_local_layers().prepared.len(), 1);
    Ok(())
}

#[tokio::test]
async fn concurrent_recovery_rebuilds_the_original_compressed_bytes() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let repo = PosixFsRepository::new(root.path().join("repo"));
    let source = seal(&root.path().join("disk.commit"), 0xab).await?;
    let (layer, _) = publish(&repo, &source, LZ4).await?;
    let (_, reused) = publish(&repo, &source, LZ4).await?;
    assert!(reused.prepared.is_empty());
    let key = BlobKey::Layer(layer.digest.clone());
    let bytes = repo.read_blob(&key).await?;
    assert_ne!(bytes, std::fs::read(source.path().unwrap())?);
    repo.delete_blob(&key).await?;
    let missing = [layer.uuid.clone().unwrap()];
    let layers = [&layer];
    tokio::try_join!(
        LayerRecovery::from(&reused).restore(&repo, &layers, &missing),
        LayerRecovery::from(&reused).restore(&repo, &layers, &missing)
    )?;
    assert_eq!(repo.read_blob(&key).await?, bytes);
    Ok(())
}

#[tokio::test]
async fn recovery_rejects_changed_bytes_under_the_original_digest() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let repo = PosixFsRepository::new(root.path().join("repo"));
    let path = root.path().join("disk.commit");
    let source = seal(&path, 0xAB).await?;
    let (layer, _) = publish(&repo, &source, OverlaybdCompactOutput::Raw).await?;
    let (_, reused) = publish(&repo, &source, OverlaybdCompactOutput::Raw).await?;
    assert_eq!(reused.reused.len(), 1);
    let key = BlobKey::Layer(layer.digest.clone());
    repo.delete_blob(&key).await?;
    let mut bytes = std::fs::read(&path)?;
    bytes[4096] ^= 1;
    // POSIX publication makes the original inode read-only.
    let replacement = root.path().join("replacement.commit");
    std::fs::write(&replacement, bytes)?;
    std::fs::rename(replacement, &path)?;
    let error = LayerRecovery::from(&reused)
        .restore(&repo, &[&layer], &[layer.uuid.clone().unwrap()])
        .await
        .unwrap_err();
    assert!(matches!(error, RepositoryError::IntegrityMismatch { .. }));
    assert!(!repo.has_blob(&key).await?);
    Ok(())
}
