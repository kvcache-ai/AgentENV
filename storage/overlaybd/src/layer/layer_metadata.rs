use std::fs::File;
use std::mem::size_of;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};

use anyhow::{anyhow, ensure, Context, Result};
use uuid::Uuid;
use zerocopy::FromBytes;

use crate::config::LayerConfig;
use crate::lsmt::file::parse_native_header;
use crate::lsmt::format::HeaderTrailer;

/// The names [`resolve_local_layer_path`] probes inside a layer's `dir`, in this
/// order.
///
/// Public because they are a naming convention, not an implementation detail: anything
/// that *writes* a layer has to use one of these for the result to be findable from a
/// `LayerConfig` that carries only a directory. `COMMIT_FILE_NAME` is what to write;
/// `SEALED_FILE_NAME` is only read, for layers produced before that name settled.
pub const COMMIT_FILE_NAME: &str = "overlaybd.commit";
pub const SEALED_FILE_NAME: &str = "overlaybd.sealed";

pub fn resolve_local_layer_path(layer: &LayerConfig) -> Option<PathBuf> {
    if !layer.file.is_empty() {
        if layer.file.contains("://") {
            return None;
        }
        return Some(PathBuf::from(&layer.file));
    }
    if layer.dir.is_empty() {
        return None;
    }

    let commit = Path::new(&layer.dir).join(COMMIT_FILE_NAME);
    if commit.exists() {
        return Some(commit);
    }

    let sealed = Path::new(&layer.dir).join(SEALED_FILE_NAME);
    if sealed.exists() {
        return Some(sealed);
    }

    None
}

pub fn read_overlaybd_layer_virtual_size(path: impl AsRef<Path>) -> Result<u64> {
    Ok(read_overlaybd_layer_trailer(path)?.virtual_size.get())
}

pub fn read_overlaybd_layer_uuid(path: impl AsRef<Path>) -> Result<Uuid> {
    let trailer = read_overlaybd_layer_trailer(path)?;
    let raw = trailer.uuid.split(|b| *b == 0).next().unwrap_or(&[]);
    let s = std::str::from_utf8(raw).unwrap_or("");
    Ok(Uuid::parse_str(s).unwrap_or_else(|_| Uuid::nil()))
}

fn read_overlaybd_layer_trailer(path: impl AsRef<Path>) -> Result<HeaderTrailer> {
    let path = path.as_ref();
    let file =
        File::open(path).with_context(|| format!("open overlaybd layer {}", path.display()))?;
    let file_size = file
        .metadata()
        .with_context(|| format!("stat overlaybd layer {}", path.display()))?
        .len();
    ensure!(
        file_size >= HeaderTrailer::SPACE,
        "overlaybd layer {} is too small for trailer",
        path.display()
    );

    // A ZFile block can contain literal LSMT trailer bytes where a raw layer's
    // trailer would start. Identify the format before using that physical offset.
    let mut raw = [0u8; size_of::<HeaderTrailer>()];
    file.read_exact_at(&mut raw, 0)
        .with_context(|| format!("read overlaybd header {}", path.display()))?;
    parse_native_header(&raw)
        .with_context(|| format!("expected a raw LSMT header in {}", path.display()))?;

    file.read_exact_at(&mut raw, file_size - HeaderTrailer::SPACE)
        .with_context(|| format!("read overlaybd trailer {}", path.display()))?;

    let trailer = HeaderTrailer::read_from_bytes(&raw)
        .map_err(|_| anyhow!("invalid overlaybd trailer: {}", path.display()))?;
    ensure!(
        trailer.verify_magic()
            && trailer.is_trailer()
            && trailer.is_data_file()
            && trailer.is_sealed(),
        "overlaybd trailer mismatch for {}",
        path.display()
    );

    Ok(trailer)
}

#[cfg(test)]
mod tests {
    use super::*;
    use zerocopy::IntoBytes;

    #[test]
    fn raw_layer_probe_requires_lsmt_header() -> Result<()> {
        let layer = tempfile::NamedTempFile::new()?;
        let file = layer.as_file();
        file.set_len(2 * HeaderTrailer::SPACE)?;

        let mut header = HeaderTrailer::new();
        header.set_header();
        header.set_data_file();
        file.write_all_at(header.as_bytes(), 0)?;

        let mut trailer = header;
        trailer.set_trailer();
        trailer.set_sealed();
        trailer.virtual_size.set(64 << 30);
        file.write_all_at(trailer.as_bytes(), HeaderTrailer::SPACE)?;
        assert_eq!(read_overlaybd_layer_virtual_size(layer.path())?, 64 << 30);

        // A compressed block can contain these same trailer bytes at physical EOF - 4096.
        file.write_all_at(b"ZFile\0\x01\0", 0)?;
        assert!(read_overlaybd_layer_virtual_size(layer.path()).is_err());
        Ok(())
    }
}
