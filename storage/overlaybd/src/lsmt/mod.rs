use crate::io::virtual_file::VirtualFile;
use index::ReadOnlyIndex;
use std::sync::Arc;

pub mod file;
pub mod format;
pub mod index;
#[path = "qcow2/qcow2.rs"]
mod qcow2;

struct LoadedReadOnlyLayer {
    index: ReadOnlyIndex,
    /// Present when mappings require a decoding view instead of the source file.
    decoded_file: Option<Arc<dyn VirtualFile>>,
    virtual_size: u64,
    has_backing: bool,
}
