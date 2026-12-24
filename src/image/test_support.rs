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

pub(crate) fn write_fake_regctl(dir: &Path, script: &str) -> PathBuf {
    // Write in a child and wait for it to exit. Writing in this test process
    // lets concurrent forks inherit the writable fd and cause ETXTBSY even
    // after we close it and rename the file; CLOEXEC only closes it at exec.
    let binary = dir.join("regctl");
    let status = std::process::Command::new("/bin/sh")
        .arg("-c")
        .arg("printf '%s' \"$2\" > \"$1\" && chmod 755 \"$1\"")
        .arg("install-fake-regctl")
        .arg(&binary)
        .arg(script)
        .status()
        .expect("install fake regctl");
    assert!(status.success(), "install fake regctl: {status}");
    binary
}

pub(crate) async fn assert_pid_reaped(pid_file: &Path) {
    use std::time::Duration;
    let pid = std::fs::read_to_string(pid_file).unwrap();
    let path = PathBuf::from("/proc").join(pid.trim());
    assert!(Path::new("/proc/self").is_dir());
    for _ in 0..100 {
        if !path.try_exists().unwrap() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("regctl {pid} was not reaped");
}
