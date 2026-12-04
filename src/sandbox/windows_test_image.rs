//! Opt-in disk-image experiment for issue #390, not an OCI image format.
//!
//! A trusted node-local manifest names a standalone qcow2 system disk. It is
//! converted once into a cached OverlayBD image at resolve time, so launches
//! see an ordinary rootfs image. UEFI firmware ships with the QEMU runtime.
use crate::layer::LayerChain;
use anyhow::{ensure, Context, Result};
use serde::Deserialize;
use std::path::{Path, PathBuf};
use tokio::io::AsyncWriteExt;
use tokio::process::Command;

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct WindowsTestDisk {
    disk_path: PathBuf,
    disk_url: Option<String>,
}

/// A `windows-test:<name>` system disk as a cached OverlayBD image.
pub(crate) struct WindowsTestImage {
    pub(crate) image_config_path: PathBuf,
    pub(crate) layers: LayerChain,
}

pub(crate) async fn resolve_windows_test_image(name: &str) -> Result<WindowsTestImage> {
    ensure!(
        !name.is_empty()
            && name
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || c == b'-' || c == b'_'),
        "windows-test image name must contain only letters, digits, '-' or '_'"
    );
    let root = std::env::var_os("AENV_WINDOWS_TEST_IMAGE_DIR")
        .context("Windows disk experiment disabled: set AENV_WINDOWS_TEST_IMAGE_DIR")?;
    let root = PathBuf::from(root).canonicalize()?;
    let mut disk: WindowsTestDisk =
        serde_json::from_slice(&tokio::fs::read(root.join(format!("{name}.json"))).await?)?;
    if disk.disk_path.is_relative() {
        disk.disk_path = root.join(&disk.disk_path);
    }
    cache_disk(&disk.disk_path, disk.disk_url.as_deref()).await?;
    let disk_path = disk.disk_path.canonicalize()?;

    let config = crate::cfg::ConfigManager::global_config();
    crate::deps::ensure_qemu(config).await?;
    let qemu_img = config
        .resolved_qemu_binary_path()
        .with_file_name("qemu-img");
    let virtual_size = qcow2_virtual_size(&qemu_img, &disk_path).await?;
    let image_config_path = convert_qcow2_to_overlaybd(&disk_path, config, virtual_size).await?;
    let layers = super::ublk::resolve_layer_chain(&image_config_path, None).await?;
    Ok(WindowsTestImage {
        image_config_path,
        layers,
    })
}

async fn qcow2_virtual_size(qemu_img: &Path, disk: &Path) -> Result<u64> {
    let info = Command::new(qemu_img)
        .args(["info", "--output=json", "-f", "qcow2"])
        .arg(disk)
        .output()
        .await
        .with_context(|| format!("run {}", qemu_img.display()))?;
    ensure!(
        info.status.success(),
        "read Windows disk: {}",
        String::from_utf8_lossy(&info.stderr)
    );
    let info: serde_json::Value = serde_json::from_slice(&info.stdout)?;
    ensure!(
        info.get("backing-filename").is_none(),
        "Windows base disk must be standalone, not a backing chain"
    );
    info["virtual-size"]
        .as_u64()
        .context("Windows disk has no virtual size")
}

/// Convert the qcow2 once into a cached single-lower OverlayBD image. The
/// image is built in a private directory and renamed into place, so concurrent
/// resolves never observe or clobber a partial conversion.
async fn convert_qcow2_to_overlaybd(
    source: &Path,
    config: &crate::cfg::AppConfig,
    virtual_size: u64,
) -> Result<PathBuf> {
    let cache_root = config.home_path.join("windows-overlaybd");
    let key =
        crate::digest::sha256_digest(format!("{}:{}", source.display(), virtual_size).as_bytes());
    let target_dir = cache_root.join(&key);
    let cached = target_dir.join("image.json");
    if cached.is_file() {
        return Ok(cached);
    }

    let overlaybd_root = config.deps_path.join("overlaybd");
    let apply = overlaybd_root.join("bin/overlaybd-apply");
    let create = overlaybd_root.join("bin/overlaybd-create");
    let commit = overlaybd_root.join("bin/overlaybd-commit");
    ensure!(
        apply.is_file() && create.is_file() && commit.is_file(),
        "OverlayBD conversion tools are not installed"
    );
    tokio::fs::create_dir_all(&cache_root).await?;
    let staging = tempfile::Builder::new()
        .prefix(".convert-")
        .tempdir_in(&cache_root)?;
    let data = staging.path().join("upper.data");
    let index = staging.path().join("upper.index");
    let scratch_image = staging.path().join("upper.json");
    let result = staging.path().join("result.txt");
    let size_gib = virtual_size.div_ceil(1024 * 1024 * 1024).max(1);
    run_overlaybd_command(
        Command::new(&create)
            .arg(&data)
            .arg(&index)
            .arg(size_gib.to_string()),
        "create Windows OverlayBD layer",
    )
    .await?;
    tokio::fs::write(
        &scratch_image,
        serde_json::to_vec_pretty(&serde_json::json!({
            "lowers": [],
            "upper": {"data": data, "index": index},
            "resultFile": result,
        }))?,
    )
    .await?;
    let convert_config = config.resolved_overlaybd_convert_global_config_path();
    run_overlaybd_command(
        Command::new(&apply)
            .arg("--from_qcow2")
            .arg("--no-extract-rootfs")
            .arg(format!(
                "--service_config_path={}",
                convert_config.display()
            ))
            .arg(source)
            .arg(&scratch_image),
        "convert Windows QCOW2 to OverlayBD",
    )
    .await?;
    let layer = staging.path().join("windows.commit");
    run_overlaybd_command(
        Command::new(&commit).arg(&data).arg(&index).arg(&layer),
        "seal Windows OverlayBD layer",
    )
    .await?;
    for scratch in [&data, &index, &scratch_image, &result] {
        tokio::fs::remove_file(scratch).await?;
    }
    // The image references the layer by its final path, valid after rename.
    tokio::fs::write(
        staging.path().join("image.json"),
        serde_json::to_vec_pretty(&serde_json::json!({
            "repoBlobUrl": "",
            "lowers": [{
                "file": target_dir.join("windows.commit"),
                "size": tokio::fs::metadata(&layer).await?.len(),
            }],
            "upper": {"index": "", "data": "", "target": "", "gzipIndex": ""},
            "resultFile": ""
        }))?,
    )
    .await?;
    let staged = staging.keep();
    if let Err(error) = tokio::fs::rename(&staged, &target_dir).await {
        let _ = tokio::fs::remove_dir_all(&staged).await;
        // Another resolve finished the same conversion first.
        ensure!(cached.is_file(), "install converted Windows disk: {error}");
    }
    Ok(cached)
}

async fn run_overlaybd_command(command: &mut Command, operation: &str) -> Result<()> {
    let output = command.output().await.context(operation.to_owned())?;
    ensure!(
        output.status.success(),
        "{operation} failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    Ok(())
}

async fn cache_disk(path: &Path, url: Option<&str>) -> Result<()> {
    // A trusted node-local manifest chooses both the local cache and origin;
    // clients cannot submit arbitrary download URLs or host paths via the API.
    if path.is_file() {
        return Ok(());
    }
    let url = url.context("local Windows system disk missing and disk_url is not configured")?;
    let parent = path.parent().context("disk path has no parent")?;
    tokio::fs::create_dir_all(parent).await?;
    let temporary = tempfile::NamedTempFile::new_in(parent)?;
    let mut output = tokio::fs::File::from_std(temporary.reopen()?);
    let mut response = reqwest::Client::builder()
        .connect_timeout(std::time::Duration::from_secs(15))
        .timeout(std::time::Duration::from_secs(1800))
        .build()?
        .get(url)
        .send()
        .await?
        .error_for_status()?;
    while let Some(chunk) = response.chunk().await? {
        output.write_all(&chunk).await?;
    }
    output.sync_all().await?;
    drop(output);
    ensure!(
        temporary.as_file().metadata()?.len() > 0,
        "empty system disk download"
    );
    // Never replace a base disk another sandbox may already be reading.
    if let Err(error) = temporary.persist_noclobber(path) {
        if error.error.kind() != std::io::ErrorKind::AlreadyExists {
            return Err(error.into());
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncReadExt;

    #[tokio::test]
    async fn local_disk_wins_over_remote_and_missing_disk_downloads_atomically() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("disk.qcow2");
        tokio::fs::write(&path, b"local").await?;
        cache_disk(&path, Some("http://127.0.0.1:1/unreachable")).await?;
        assert_eq!(tokio::fs::read(&path).await?, b"local");
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("http://{}/disk", listener.local_addr()?);
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = [0; 1024];
            assert!(socket.read(&mut request).await.unwrap() > 0);
            socket
                .write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Length: 6\r\nConnection: close\r\n\r\nremote",
                )
                .await
                .unwrap();
        });
        let remote = dir.path().join("download.qcow2");
        cache_disk(&remote, Some(&url)).await?;
        server.await?;
        assert_eq!(tokio::fs::read(remote).await?, b"remote");
        let missing = dir.path().join("missing.qcow2");
        assert!(cache_disk(&missing, Some("http://127.0.0.1:1/unreachable"))
            .await
            .is_err());
        assert!(!missing.exists());
        Ok(())
    }
}
