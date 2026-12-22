//! Opt-in QEMU oracle test for read-only and COW QCOW2 chains through ImageService.
#![cfg(feature = "full")]

use anyhow::{ensure, Context, Result};
use overlaybd::backend::local::LocalFile;
use overlaybd::config::{GlobalConfig, OverlaybdCompactOutput, UpperMode};
use overlaybd::helper::prepare_runtime_upper;
use overlaybd::index_file::{is_lsmt, open_file_ro};
use overlaybd::virtual_file::VirtualFile;
use overlaybd::ImageService;
use serde_json::json;
use std::{fs, path::Path, process::Command, sync::Arc};

fn run(dir: &Path, tool: &str, args: &[&str]) -> Result<()> {
    let out = Command::new(tool).args(args).current_dir(dir).output()?;
    ensure!(
        out.status.success(),
        "{tool} {args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    Ok(())
}

fn create(dir: &Path, options: &[&str]) -> Result<()> {
    let mut args = vec!["create", "-f", "qcow2"];
    args.extend_from_slice(options);
    run(dir, "qemu-img", &args)
}

fn writes(dir: &Path, disk: &str, commands: &[&str]) -> Result<()> {
    let mut args = vec!["-f", "qcow2"];
    for &cmd in commands {
        args.extend(["-c", cmd]);
    }
    args.push(disk);
    run(dir, "qemu-io", &args)
}

fn reference(dir: &Path, disk: &str) -> Result<Vec<u8>> {
    run(
        dir,
        "qemu-img",
        &["convert", "-f", "qcow2", "-O", "raw", disk, "expected.raw"],
    )?;
    Ok(fs::read(dir.join("expected.raw"))?)
}

async fn check_disk(file: &dyn VirtualFile, expected: &[u8], stage: &str) -> Result<()> {
    assert_eq!(file.size().await?, expected.len() as u64, "{stage}");
    ensure!(
        file.read_at(0, expected.len()).await?.as_ref() == expected,
        "{stage}: disk contents differ"
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires qemu-img and qemu-io"]
async fn qcow2_chain_matches_qemu_and_supports_cow() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let dir = tmp.path();
    let mut config = GlobalConfig::default();
    config.cache_config.cache_dir = dir.join("cache").display().to_string();
    let svc = ImageService::new(config).await?;
    let cfg_path = dir.join("image.json");

    create(dir, &["-o", "compat=0.10", "base", "2M"])?;
    writes(
        dir,
        "base",
        &[
            "write -c -P 0x11 0 64k",
            "write -c -P 0x22 64k 64k",
            "write -P 0x33 2044k 4k",
        ],
    )?;
    create(dir, &["-F", "qcow2", "-b", "base", "mid"])?;
    writes(dir, "mid", &["write -z 0 64k", "write -P 0x44 256k 64k"])?;
    create(dir, &["-F", "qcow2", "-b", "mid", "top"])?;
    run(dir, "qemu-img", &["snapshot", "-c", "before", "top"])?;
    // Only the active L1 sees this write after the internal snapshot.
    writes(dir, "top", &["write -P 0x55 1024k 4k"])?;
    let mut expected = reference(dir, "top")?;

    let layers = ["base", "mid", "top"];
    let originals: Vec<_> = layers
        .iter()
        .map(|p| fs::read(dir.join(p)))
        .collect::<std::io::Result<_>>()?;
    let mut cfg = json!({ "lowers": layers.map(|p| json!({ "file": p })) });
    fs::write(&cfg_path, cfg.to_string())?;

    let ro = svc.create_image_file(&cfg_path).await?;
    check_disk(&ro, &expected, "chain").await?;
    ensure!(ro.write_at(512, &[0; 512]).await.is_err());
    let dest = Arc::new(LocalFile::new(dir.join("chain.commit"))?);
    ro.compact(dest.clone(), OverlaybdCompactOutput::Raw, false)
        .await?;
    assert_eq!(is_lsmt(dest.clone()).await, 1);
    let compacted = open_file_ro(dest).await?;
    check_disk(&compacted, &expected, "compacted QCOW2 chain").await?;
    drop(ro);

    let data = dir.join("upper.data");
    let idx = dir.join("upper.index");
    prepare_runtime_upper(
        &data,
        Some(&idx),
        expected.len() as u64,
        UpperMode::LogStructured,
    )?;
    cfg["upper"] = json!({ "data": data, "index": idx });
    fs::write(&cfg_path, cfg.to_string())?;

    let rw = svc.create_image_file(&cfg_path).await?;
    let offset = 65536 - 512;
    let update = [0xbd; 1024];
    assert_eq!(rw.write_at(offset, &update).await?, 1024);
    rw.sync().await?;
    let (_, restacked) = rw
        .create_snapshot_and_restack(&dir.join("snap.commit"), None, false)
        .await?;
    drop(rw);

    fs::write(&cfg_path, serde_json::to_vec(&restacked)?)?;
    let reopened = svc.create_image_file(&cfg_path).await?;
    expected[offset as usize..offset as usize + 1024].copy_from_slice(&update);
    check_disk(&reopened, &expected, "reopened restack").await?;
    ensure!(
        !dir.join("cache/premerged-index").exists(),
        "native index cache used for qcow2"
    );

    // Compact all QCOW2 and sealed LSMT lowers, then seal the live upper separately.
    reopened.write_at(0, &[0x77; 4096]).await?;
    let (result, config) = reopened
        .create_snapshot_and_restack(&dir.join("second.commit"), Some(0), false)
        .await?;
    let (range, layer) = result.unwrap().compacted_lowers.unwrap();
    assert_eq!(range, 0..layers.len() + 1);
    assert_eq!(config.lowers.len(), 2);
    let merged = Arc::new(LocalFile::open_ro(&layer.path)?);
    assert_eq!(is_lsmt(merged.clone()).await, 1);
    let merged = open_file_ro(merged).await?;
    check_disk(&merged, &expected, "compacted mixed lowers").await?;
    drop(reopened);
    fs::write(&cfg_path, serde_json::to_vec(&config)?)?;
    let restacked = svc.create_image_file(&cfg_path).await?;
    expected[..4096].fill(0x77);
    check_disk(&restacked, &expected, "compacted restack").await?;
    drop(restacked);

    for (p, orig) in layers.iter().zip(originals) {
        ensure!(fs::read(dir.join(p))? == orig, "{p} mutated");
    }

    Ok(())
}

#[tokio::test]
#[ignore = "requires qemu-img and qemu-io with extended L2 and zstd"]
async fn extended_l2_partial_compaction_matches_qemu() -> Result<()> {
    use overlaybd::index_file::{merge_files_ro, open_files_ro, CommitArgs};
    let tmp = tempfile::tempdir()?;
    let dir = tmp.path();
    create(dir, &["base", "16400K"])?;
    writes(dir, "base", &["write -P 0xaa 0 64k"])?;
    let options = "extended_l2=on,cluster_size=16384,compression_type=zstd";
    create(dir, &["-F", "qcow2", "-b", "base", "-o", options, "delta"])?;
    // The second L2 table starts at 16 MiB for 16 KiB clusters.
    writes(
        dir,
        "delta",
        &[
            "write -P 0x43 512 512",
            "write -z 1024 512",
            "write -c -P 0x5a 16k 16k",
            "write -P 0x77 16776704 1024",
        ],
    )?;
    let expected = reference(dir, "delta")?;
    let base: Arc<dyn VirtualFile> = Arc::new(LocalFile::open_ro(dir.join("base"))?);
    let delta: Arc<dyn VirtualFile> = Arc::new(LocalFile::open_ro(dir.join("delta"))?);
    let view = open_files_ro(&[base.clone(), delta.clone()]).await?;
    check_disk(&view, &expected, "extended L2").await?;
    let output = Arc::new(LocalFile::new(dir.join("delta.commit"))?);
    merge_files_ro(&[delta], CommitArgs::new(output.clone())).await?;
    let restacked = open_files_ro(&[base, output]).await?;
    check_disk(&restacked, &expected, "compacted delta").await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires qemu-img and qemu-io with zstd"]
async fn compressed_cluster_at_unpadded_eof() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let dir = tmp.path();
    for codec in ["zlib", "zstd"] {
        let option = format!("compression_type={codec}");
        create(dir, &["-o", &option, codec, "64K"])?;
        writes(dir, codec, &["write -c -P 0xab 0 64k"])?;
        let file = Arc::new(LocalFile::open_ro(dir.join(codec))?);
        let view = open_file_ro(file)
            .await
            .with_context(|| format!("open {codec} tail"))?;
        check_disk(&view, &[0xab; 65536], codec).await?;
    }
    Ok(())
}
