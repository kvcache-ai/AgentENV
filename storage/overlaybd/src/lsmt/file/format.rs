//! Read-only layer formats behind one seam.
//!
//! Every source format is translated per layer into an in-memory
//! `ReadOnlyIndex` whose `moffset` addresses the original file or a decoding view. Layers of any
//! format therefore merge and read the same way, and a stack may mix formats.
//! Adding a format (e.g. VHDX) means adding an adapter module and a variant here.
use super::helper::*;
use super::readonly::LSMTReadOnlyFile;
use super::types::*;
use crate::io::virtual_file::VirtualFile;
use crate::lsmt::index::ReadOnlyIndex;
use crate::lsmt::{qcow2, LoadedReadOnlyLayer};
use anyhow::{bail, ensure, Context, Result};
use futures_util::stream::{self, StreamExt};
use std::sync::Arc;
use uuid::Uuid;

/// Format recognized from the file prefix. Native layers also carry their
/// header/trailer metadata, which keys the premerged index cache.
pub(super) enum ProbedLayer {
    Lsmt(NativeLayerMetadata),
    Qcow2,
}

impl ProbedLayer {
    fn uuid(&self) -> Uuid {
        match self {
            Self::Lsmt(m) => m.uuid,
            Self::Qcow2 => Uuid::nil(),
        }
    }

    async fn probe(file: &Arc<dyn VirtualFile>) -> Result<Self> {
        let mut bytes = vec![0u8; HEADER_SIZE as usize];
        let read = file.read_at_into(0, &mut bytes).await?;
        let bytes = &bytes[..read];
        if bytes.starts_with(qcow2::SIGNATURE) {
            return Ok(Self::Qcow2);
        }
        let header = parse_native_header(bytes)?;
        let file_size = file.size().await?;
        let trailer = verify_ht(file, true, file_size).await?;
        Ok(Self::Lsmt(NativeLayerMetadata::new(
            file_size, &header, &trailer,
        )))
    }

    async fn load(&self, file: &Arc<dyn VirtualFile>) -> Result<LoadedReadOnlyLayer> {
        match self {
            Self::Lsmt(m) => {
                let count = usize::try_from(m.index_size).context("index size overflow")?;
                let mappings = load_index_and_reset_tags(file, m.index_offset, count).await?;
                Ok(LoadedReadOnlyLayer {
                    decoded_file: None,
                    index: ReadOnlyIndex::new(mappings),
                    virtual_size: m.virtual_size,
                    has_backing: false,
                })
            }
            Self::Qcow2 => qcow2::load(file).await.context("invalid QCOW2 layer"),
        }
    }
}

pub(super) async fn load_layer(file: &Arc<dyn VirtualFile>) -> Result<LoadedReadOnlyLayer> {
    ProbedLayer::probe(file).await?.load(file).await
}

/// Open one layer without its ancestors. A differencing layer's inherited
/// ranges read as zero in this view.
pub(super) async fn open_layer(file: Arc<dyn VirtualFile>) -> Result<LSMTReadOnlyFile> {
    let probed = ProbedLayer::probe(&file).await?;
    let layer = probed.load(&file).await?;
    Ok(build_stack(
        &[layer.decoded_file.unwrap_or(file)],
        &[probed],
        layer.virtual_size,
        Arc::new(layer.index),
    ))
}

pub(crate) async fn load_native_layer_metadata(
    file: &Arc<dyn VirtualFile>,
) -> Result<NativeLayerMetadata> {
    match ProbedLayer::probe(file).await? {
        ProbedLayer::Lsmt(m) => Ok(m),
        ProbedLayer::Qcow2 => bail!("expected a native LSMT layer, found QCOW2"),
    }
}

/// Probe layers in input order (base to newest).
pub(super) async fn probe_layers(files: &[Arc<dyn VirtualFile>]) -> Result<Vec<ProbedLayer>> {
    let s = stream::iter(files.iter().enumerate())
        .map(|(i, file)| async move {
            ProbedLayer::probe(file)
                .await
                .with_context(|| format!("failed to read readonly layer {i} metadata"))
        })
        .buffered(files.len().min(PARALLEL_LOAD_INDEX))
        .collect::<Vec<_>>();
    storage_util::AlwaysSend::new(s).await.into_iter().collect()
}

fn all_native_metadata(probed: &[ProbedLayer]) -> Option<Vec<NativeLayerMetadata>> {
    probed
        .iter()
        .map(|p| match p {
            ProbedLayer::Lsmt(m) => Some(m.clone()),
            ProbedLayer::Qcow2 => None,
        })
        .collect()
}

/// Only all-native stacks have a stable premerged index cache key.
pub(super) fn premerged_cache_key(probed: &[ProbedLayer]) -> Option<PremergedIndexCacheKey> {
    PremergedIndexCacheKey::from_metadata(&all_native_metadata(probed)?)
}

/// Assemble a stack from a cached merged index. Only reachable with a key
/// from `premerged_cache_key`, so every layer is native.
pub(super) fn stack_from_premerged(
    files: &[Arc<dyn VirtualFile>],
    probed: &[ProbedLayer],
    merged: Arc<ReadOnlyIndex>,
) -> LSMTReadOnlyFile {
    let virtual_size = probed
        .iter()
        .rev()
        .find_map(|p| match p {
            ProbedLayer::Lsmt(m) if m.virtual_size > 0 => Some(m.virtual_size),
            _ => None,
        })
        .unwrap_or(0);
    build_stack(files, probed, virtual_size, merged)
}

/// Load, validate and merge a stack ordered base to newest.
pub(super) async fn open_stack(
    files: &[Arc<dyn VirtualFile>],
    probed: &[ProbedLayer],
) -> Result<LSMTReadOnlyFile> {
    ensure!(
        files.len() == probed.len(),
        "readonly files/metadata length mismatch"
    );
    let s = stream::iter(files.iter().zip(probed).enumerate())
        .map(|(i, (file, p))| async move {
            p.load(file)
                .await
                .with_context(|| format!("failed to load readonly layer {i} index"))
        })
        .buffered(files.len().min(PARALLEL_LOAD_INDEX))
        .collect::<Vec<_>>();
    let layers = storage_util::AlwaysSend::new(s)
        .await
        .into_iter()
        .collect::<Result<Vec<_>>>()?;
    validate_stack(probed, &layers)?;
    let indexes = layers.iter().rev().map(|l| &l.index).collect::<Vec<_>>();
    let merged = Arc::new(ReadOnlyIndex::merge(&indexes));
    let virtual_size = layers
        .iter()
        .rev()
        .map(|l| l.virtual_size)
        .find(|&s| s > 0)
        .unwrap_or(0);
    let files = layers
        .into_iter()
        .zip(files)
        .map(|(layer, file)| layer.decoded_file.unwrap_or_else(|| file.clone()))
        .collect::<Vec<_>>();
    Ok(build_stack(&files, probed, virtual_size, merged))
}

/// Pure native stacks keep their historical unchecked behavior. In partial
/// stacks the bottom layer may be a delta. In mixed stacks, verify UUID links only between adjacent native layers.
fn validate_stack(probed: &[ProbedLayer], layers: &[LoadedReadOnlyLayer]) -> Result<()> {
    if !probed.iter().any(|p| matches!(p, ProbedLayer::Qcow2)) {
        return Ok(());
    }
    for (i, layer) in layers.iter().enumerate() {
        match &probed[i] {
            ProbedLayer::Lsmt(m) => {
                if let (Some(parent), Some(ProbedLayer::Lsmt(below))) =
                    (m.parent_uuid, probed[..i].last())
                {
                    let actual = below.uuid;
                    ensure!(
                        actual == parent,
                        "parent uuid mismatch at layer {i}: got {actual}, expected {parent}"
                    );
                }
            }
            ProbedLayer::Qcow2 => {
                if !layer.has_backing {
                    // Unallocated base clusters read as zero; above other layers
                    // they would expose lower data instead.
                    ensure!(
                        i == 0,
                        "QCOW2 base disk must be the bottom layer, found at layer {i}"
                    );
                    continue;
                }
                if i == 0 {
                    continue;
                }
                let below = &layers[i - 1];
                ensure!(
                    matches!(probed[i - 1], ProbedLayer::Qcow2),
                    "QCOW2 parent format mismatch at layer {i}"
                );
                ensure!(
                    layer.virtual_size == below.virtual_size,
                    "QCOW2 parent virtual size mismatch at layer {i}"
                );
            }
        }
    }
    Ok(())
}

/// Discard format information after validation. Tag 0 is the newest layer.
fn build_stack(
    files: &[Arc<dyn VirtualFile>],
    probed: &[ProbedLayer],
    virtual_size: u64,
    merged: Arc<ReadOnlyIndex>,
) -> LSMTReadOnlyFile {
    let mut metadata = all_native_metadata(probed).unwrap_or_default();
    metadata.reverse();
    LSMTReadOnlyFile::from_merged_layers(
        files.iter().rev().cloned().collect(),
        merged,
        virtual_size,
        probed.iter().rev().map(ProbedLayer::uuid).collect(),
        metadata,
        LSMTFileType::ReadOnly,
    )
}
