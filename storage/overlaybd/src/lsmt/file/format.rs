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
use crate::lsmt::{qcow2, LayerDataSource, LoadedReadOnlyLayer};
use anyhow::{bail, ensure, Context, Result};
use futures_util::stream::{self, StreamExt};
use std::future::Future;
use std::sync::Arc;
use uuid::Uuid;

/// Format recognized from the file prefix. Native layers also carry their
/// header/trailer metadata, which keys the premerged index cache.
pub(super) enum ProbedLayer {
    Lsmt(NativeLayerMetadata),
    Qcow2(qcow2::Qcow2LayerMetadata),
}

impl ProbedLayer {
    fn uuid(&self) -> Uuid {
        match self {
            Self::Lsmt(m) => m.uuid,
            Self::Qcow2(_) => Uuid::nil(),
        }
    }

    fn virtual_size(&self) -> u64 {
        match self {
            Self::Lsmt(m) => m.virtual_size,
            Self::Qcow2(m) => m.virtual_size,
        }
    }

    async fn probe(file: &Arc<dyn VirtualFile>) -> Result<Self> {
        let mut bytes = vec![0u8; HEADER_SIZE as usize];
        let read = file.read_at_into(0, &mut bytes).await?;
        bytes.truncate(read);
        if bytes.starts_with(qcow2::SIGNATURE) {
            return Ok(Self::Qcow2(
                qcow2::probe(file, bytes)
                    .await
                    .context("invalid QCOW2 layer")?,
            ));
        }
        let header = parse_native_header(&bytes)?;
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
                    data_source: LayerDataSource::Direct(file.clone()),
                    index: ReadOnlyIndex::new(mappings),
                })
            }
            Self::Qcow2(m) => qcow2::load(file, m).await.context("invalid QCOW2 layer"),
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
        &[layer.data_source.into_file()],
        &[probed],
        Arc::new(layer.index),
    ))
}

pub(crate) async fn load_native_layer_metadata(
    file: &Arc<dyn VirtualFile>,
) -> Result<NativeLayerMetadata> {
    match ProbedLayer::probe(file).await? {
        ProbedLayer::Lsmt(m) => Ok(m),
        ProbedLayer::Qcow2(_) => bail!("expected a native LSMT layer, found QCOW2"),
    }
}

// Refill slots as layers finish, but return results and errors in stack order.
async fn collect_layers<T: Send, F: Future<Output = Result<T>> + Send>(
    count: usize,
    load: impl Fn(usize) -> F + Send,
) -> Result<Vec<T>> {
    let pending = stream::iter(0..count)
        .map(move |i| {
            let task = load(i);
            async move { (i, task.await) }
        })
        .buffer_unordered(PARALLEL_LOAD_INDEX)
        .collect::<Vec<_>>();
    let mut results = storage_util::AlwaysSend::new(pending).await;
    results.sort_unstable_by_key(|(i, _)| *i);
    results.into_iter().map(|(_, result)| result).collect()
}

/// Probe layers in input order (base to newest).
pub(super) async fn probe_layers(files: &[Arc<dyn VirtualFile>]) -> Result<Vec<ProbedLayer>> {
    collect_layers(files.len(), |i| async move {
        ProbedLayer::probe(&files[i])
            .await
            .with_context(|| format!("failed to read readonly layer {i} metadata"))
    })
    .await
}

fn all_native_metadata(probed: &[ProbedLayer]) -> Option<Vec<NativeLayerMetadata>> {
    probed
        .iter()
        .map(|p| match p {
            ProbedLayer::Lsmt(m) => Some(m.clone()),
            ProbedLayer::Qcow2(_) => None,
        })
        .collect()
}

/// Only all-native stacks have a stable premerged index cache key.
pub(super) fn premerged_cache_key(probed: &[ProbedLayer]) -> Option<PremergedIndexCacheKey> {
    PremergedIndexCacheKey::from_metadata(&all_native_metadata(probed)?)
}

/// Validate, load and merge a stack ordered base to newest.
pub(super) async fn open_stack(
    files: &[Arc<dyn VirtualFile>],
    probed: &[ProbedLayer],
) -> Result<LSMTReadOnlyFile> {
    ensure!(
        files.len() == probed.len(),
        "readonly files/metadata length mismatch"
    );
    validate_stack(probed)?;
    let layers = collect_layers(files.len(), |i| async move {
        probed[i]
            .load(&files[i])
            .await
            .with_context(|| format!("failed to load readonly layer {i} index"))
    })
    .await?;
    let indexes = layers.iter().rev().map(|l| &l.index).collect::<Vec<_>>();
    let merged = Arc::new(ReadOnlyIndex::merge(&indexes));
    let files = layers
        .into_iter()
        .map(|layer| layer.data_source.into_file())
        .collect::<Vec<_>>();
    Ok(build_stack(&files, probed, merged))
}

/// Pure native stacks keep their historical unchecked behavior. In partial
/// stacks the bottom layer may be a delta. In mixed stacks, verify UUID links only between adjacent native layers.
fn validate_stack(probed: &[ProbedLayer]) -> Result<()> {
    if probed.iter().all(|p| matches!(p, ProbedLayer::Lsmt(_))) {
        return Ok(());
    }
    for (i, pair) in probed.windows(2).enumerate() {
        let i = i + 1;
        match &pair[1] {
            ProbedLayer::Lsmt(m) => {
                if let (Some(parent), ProbedLayer::Lsmt(below)) = (m.parent_uuid, &pair[0]) {
                    let actual = below.uuid;
                    ensure!(
                        actual == parent,
                        "parent uuid mismatch at layer {i}: got {actual}, expected {parent}"
                    );
                }
            }
            ProbedLayer::Qcow2(m) => {
                ensure!(
                    m.has_backing,
                    "QCOW2 base disk must be the bottom layer, found at layer {i}"
                );
                let ProbedLayer::Qcow2(below) = &pair[0] else {
                    bail!("QCOW2 parent format mismatch at layer {i}");
                };
                ensure!(
                    m.virtual_size == below.virtual_size,
                    "QCOW2 parent virtual size mismatch at layer {i}"
                );
            }
        }
    }
    Ok(())
}

/// Discard format information after validation. Tag 0 is the newest layer.
pub(super) fn build_stack(
    files: &[Arc<dyn VirtualFile>],
    probed: &[ProbedLayer],
    merged: Arc<ReadOnlyIndex>,
) -> LSMTReadOnlyFile {
    let virtual_size = probed
        .iter()
        .rev()
        .map(ProbedLayer::virtual_size)
        .find(|&s| s > 0)
        .unwrap_or(0);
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
