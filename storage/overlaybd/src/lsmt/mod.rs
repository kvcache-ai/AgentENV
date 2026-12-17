use crate::io::virtual_file::VirtualFile;
use index::ReadOnlyIndex;
use std::sync::Arc;

pub mod file;
pub mod format;
pub mod index;
#[path = "qcow2/qcow2.rs"]
mod qcow2;

/// Direct mappings address the input file; adapted offsets require the supplied view.
enum LayerDataSource {
    Direct(Arc<dyn VirtualFile>),
    Adapted(Arc<dyn VirtualFile>),
}

impl LayerDataSource {
    fn into_file(self) -> Arc<dyn VirtualFile> {
        match self {
            Self::Direct(file) | Self::Adapted(file) => file,
        }
    }
}

struct LoadedReadOnlyLayer {
    index: ReadOnlyIndex,
    data_source: LayerDataSource,
}
