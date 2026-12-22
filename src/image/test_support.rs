use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::Result;
use overlaybd::{
    backend::local::LocalFile,
    index_file::{create_file_rw, LayerInfo},
    virtual_file::VirtualFile,
};
use serde_json::json;

use crate::digest::FileDigest;

pub(crate) async fn write_built_image(root: &Path) -> Result<PathBuf> {
    std::fs::create_dir_all(root)?;
    let layer = root.join("base.overlaybd.commit");
    let info = LayerInfo::new(
        Arc::new(LocalFile::new(&layer)?),
        Some(Arc::new(LocalFile::new(root.join("base.index"))?)),
        4 * 1024 * 1024,
    );
    let uuid = info.uuid;
    let rw = create_file_rw(info).await?;
    rw.write_at(0, &[0x42; 4096]).await?;
    rw.close_seal().await?;
    let descriptor = FileDigest::describe(&layer).await?;
    let config = root.join("image.json");
    std::fs::write(
        &config,
        serde_json::to_vec(&json!({
            "repoBlobUrl": "",
            "lowers": [{
                "file": layer,
                "digest": descriptor.sha256,
                "size": descriptor.size,
                "uuid": uuid.to_string(),
            }],
            "upper": {},
            "resultFile": "",
        }))?,
    )?;
    Ok(config)
}
