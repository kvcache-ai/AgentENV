use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use agentenv::cfg::{ConfigManager, OverlaybdCompressionAlgorithm};
use agentenv::sandbox::{
    BaseSandboxNetworkPolicy, FirecrackerPausedState, FirecrackerSandbox, PausedSandboxState,
    ProcessOutput, SandboxBackend, SandboxExecutor, SandboxNetworkEgressPolicy,
    SandboxNetworkPolicy,
};
use agentenv::snapshot::mock::wait_for_startup_recording;
use agentenv::snapshot::SnapshotPlacement;
use agentenv::types::SandboxId;
use anyhow::{bail, Context, Result};
use overlaybd::backend::local::LocalFile;
use overlaybd::config::ImageConfig;
use overlaybd::virtual_file::VirtualFile;
use overlaybd::zfile::{is_zfile, zfile_open_ro, CompressOptions};

use crate::common;
use crate::common::TEST_DNS_SERVER;

const DISK_MARKER: &str = "agentenv-disk-test-ok";
const DISK_MARKER_PATH: &str = "/tmp/agentenv-test-marker";

fn lower_file_paths_from_image_config(image_config_path: &Path) -> Result<Vec<PathBuf>> {
    let image_config: ImageConfig = serde_json::from_slice(
        &fs::read(image_config_path)
            .with_context(|| format!("read image config {}", image_config_path.display()))?,
    )
    .with_context(|| format!("parse image config {}", image_config_path.display()))?;
    let image_config_dir = image_config_path
        .parent()
        .context("image config should have a parent directory")?;

    image_config
        .lowers
        .into_iter()
        .filter_map(|lower| {
            if !lower.file.is_empty() {
                Some(lower.file)
            } else if !lower.dir.is_empty() {
                Some(lower.dir)
            } else {
                None
            }
        })
        .map(|lower| {
            let lower_path = Path::new(&lower);
            let resolved = if lower_path.is_absolute() {
                lower_path.to_path_buf()
            } else {
                image_config_dir.join(lower_path)
            };
            Ok(fs::canonicalize(&resolved).unwrap_or(resolved))
        })
        .collect()
}

fn assert_no_lower_paths_under(paths: &[PathBuf], root: &Path, context: &str) {
    let canonical_root = fs::canonicalize(root).unwrap_or_else(|_| root.to_path_buf());
    assert!(
        paths.iter().all(|path| !path.starts_with(&canonical_root)),
        "{context} should not reference managed snapshot lower paths under {}: {paths:?}",
        canonical_root.display()
    );
}

/// Write a marker file to guest disk via envd and verify it was written.
async fn write_disk_marker(sandbox: &mut FirecrackerSandbox) -> Result<()> {
    let output = sandbox
        .run_command(
            "sh",
            &["-c", &format!("echo {DISK_MARKER} > {DISK_MARKER_PATH}")],
        )
        .await?;
    if output.exit_code != 0 {
        bail!("write marker failed: {}", output.stderr);
    }
    Ok(())
}

/// Read the marker file from guest disk and verify it contains the expected value.
async fn verify_disk_marker(sandbox: &mut FirecrackerSandbox) -> Result<()> {
    let output = sandbox.run_command("cat", &[DISK_MARKER_PATH]).await?;
    if output.exit_code != 0 {
        bail!(
            "read marker failed (exit {}): {}",
            output.exit_code,
            output.stderr
        );
    }
    assert!(
        output.stdout.trim().contains(DISK_MARKER),
        "marker mismatch: expected '{}', got '{}'",
        DISK_MARKER,
        output.stdout.trim()
    );
    Ok(())
}

/// Assert that the newest local memory lower matches the effective repository
/// publish compression policy for `placement`.
async fn assert_memory_layer_matches_config(
    image_config_path: &Path,
    placement: SnapshotPlacement,
) -> Result<()> {
    let publish_compression =
        ConfigManager::global_config().effective_snapshot_publish_compression();
    let should_compress = match placement {
        SnapshotPlacement::Distributed => publish_compression.enabled,
        SnapshotPlacement::Local => {
            publish_compression.enabled && publish_compression.precompress_local
        }
    };
    let image_config: ImageConfig = serde_json::from_slice(
        &fs::read(image_config_path)
            .with_context(|| format!("read image config {}", image_config_path.display()))?,
    )
    .with_context(|| format!("parse image config {}", image_config_path.display()))?;
    let image_config_dir = image_config_path
        .parent()
        .context("image config should have a parent directory")?;
    let newest_lower = image_config
        .lowers
        .iter()
        .rev()
        .find(|lower| !lower.file.is_empty())
        .context("memory snapshot should reference at least one local lower")?;
    let lower_path = image_config_dir.join(&newest_lower.file);
    let file: Arc<dyn VirtualFile> = Arc::new(LocalFile::open_ro(&lower_path)?);
    let zfile_flag = is_zfile(file.clone()).await?;
    if !should_compress {
        assert_eq!(zfile_flag, 0, "{} should be raw", lower_path.display());
        return Ok(());
    }
    let expected_algo = match publish_compression.algorithm {
        OverlaybdCompressionAlgorithm::Lz4 => CompressOptions::LZ4,
        OverlaybdCompressionAlgorithm::Zstd => CompressOptions::ZSTD,
        OverlaybdCompressionAlgorithm::Qpl => CompressOptions::QPL,
    };
    assert_eq!(zfile_flag, 1, "{} should be ZFile", lower_path.display());
    let zfile = zfile_open_ro(file, false).await?;
    assert_eq!(zfile.options().algo, expected_algo);
    assert_eq!(zfile.options().block_size, 4096);
    Ok(())
}

#[tokio::test]
async fn microvm_lifecycle_and_snapshot_preserve_disk_state() -> Result<()> {
    common::setup().await;
    let sandbox_config = common::default_sandbox_config()?;
    let mut sandbox = FirecrackerSandbox::new(sandbox_config, SandboxId::new(), None)?;
    sandbox.start().await?;

    write_disk_marker(&mut sandbox).await?;
    let snapshot = sandbox
        .capture_snapshot(
            agentenv::snapshot::SnapshotId::generate(),
            SnapshotPlacement::Distributed,
        )
        .await?;
    assert!(snapshot.runtime_manifest().vm_state_path.exists());
    assert!(snapshot
        .runtime_manifest()
        .memory
        .image_config_path
        .exists());

    sandbox.resume().await?;
    verify_disk_marker(&mut sandbox).await?;
    wait_for_startup_recording(snapshot).await?;

    let snapshot = sandbox
        .capture_snapshot(
            agentenv::snapshot::SnapshotId::generate(),
            SnapshotPlacement::Distributed,
        )
        .await?;
    sandbox.stop().await?;

    let mut resumed = FirecrackerSandbox::from_snapshot_files(
        std::sync::Arc::clone(&snapshot),
        agentenv::sandbox::FirecrackerCommonConfig::from_global_config()
            .expect("snapshot launch config"),
        SandboxId::new(),
        None,
    )?;
    resumed.start().await?;
    verify_disk_marker(&mut resumed).await?;
    resumed.stop().await?;
    wait_for_startup_recording(snapshot).await
}

async fn serve_tools_rootfs(
    rootfs: &Path,
) -> Result<(String, tokio::task::JoinHandle<std::io::Result<()>>)> {
    use axum::{extract::Path as RoutePath, routing::get, Router};
    use bytes::Bytes;
    use serde_json::json;
    use sha2::{Digest, Sha256};

    let mut archive = tar::Builder::new(Vec::new());
    archive.follow_symlinks(false);
    archive.append_dir_all(".", rootfs)?;
    let layer = archive.into_inner()?;
    let digest = |bytes: &[u8]| format!("sha256:{:x}", Sha256::digest(bytes));
    let layer_digest = digest(&layer);
    let config = serde_json::to_vec(&json!({
        "architecture": if std::env::consts::ARCH == "x86_64" { "amd64" } else { "arm64" },
        "os": "linux",
        "config": {"Labels": {"io.agentenv.tools-drive.format": "oci-rootfs-v1"}},
        "rootfs": {"type": "layers", "diff_ids": [layer_digest]}
    }))?;
    let config_digest = digest(&config);
    let manifest_type = "application/vnd.oci.image.manifest.v1+json";
    let manifest = Bytes::from(serde_json::to_vec(&json!({
        "schemaVersion": 2,
        "mediaType": manifest_type,
        "config": {"mediaType": "application/vnd.oci.image.config.v1+json", "digest": config_digest, "size": config.len()},
        "layers": [{"mediaType": "application/vnd.oci.image.layer.v1.tar", "digest": layer_digest, "size": layer.len()}]
    }))?);
    let manifest_digest = digest(&manifest);
    let blobs = Arc::new(std::collections::HashMap::from([
        (layer_digest, Bytes::from(layer)),
        (config_digest, Bytes::from(config)),
    ]));
    let app = Router::new()
        .route("/v2/", get(|| async { "{}" }))
        .route(
            "/v2/tools/manifests/{reference}",
            get(move || {
                let body = manifest.clone();
                let digest = manifest_digest.clone();
                async move {
                    (
                        [
                            ("content-type", manifest_type.to_string()),
                            ("docker-content-digest", digest),
                        ],
                        body,
                    )
                }
            }),
        )
        .route(
            "/v2/tools/blobs/{digest}",
            get(move |RoutePath(digest): RoutePath<String>| {
                let blobs = Arc::clone(&blobs);
                async move {
                    blobs
                        .get(&digest)
                        .cloned()
                        .ok_or(axum::http::StatusCode::NOT_FOUND)
                }
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let registry = listener.local_addr()?.to_string();
    let server = tokio::spawn(async move { axum::serve(listener, app).await });
    Ok((registry, server))
}

#[tokio::test]
async fn oci_tools_share_a_readonly_device_across_concurrent_launches() -> Result<()> {
    use std::os::unix::fs::{symlink, FileTypeExt, PermissionsExt};

    common::setup().await;
    let global = ConfigManager::global_config();
    let tools_dir = global.deps_path.join("tools");
    fs::create_dir_all(&tools_dir)?;
    let release = tempfile::Builder::new()
        .prefix("0.0.0-oci-")
        .tempdir_in(&tools_dir)?;
    let version = release
        .path()
        .file_name()
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    let rootfs = release.path().join("rootfs");
    fs::create_dir(&rootfs)?;

    // Reuse the provisioned guest binaries, regardless of the default tools format.
    let mut seed = FirecrackerSandbox::new(
        common::default_sandbox_config()?,
        agentenv::types::SandboxId::new(),
        None,
    )?;
    seed.start().await?;
    let extracted = tokio::process::Command::new("debugfs")
        .args(["-R", &format!("rdump / {}", rootfs.display())])
        .arg(seed.work_rootfs_path().with_file_name("rootfs.ext4"))
        .output()
        .await;
    seed.stop().await?;
    let extracted = extracted?;
    assert!(
        extracted.status.success(),
        "{}",
        String::from_utf8_lossy(&extracted.stderr)
    );
    fs::write(
        rootfs.join("agentenv/tools-drive-version"),
        format!("{version}\n"),
    )?;

    let mut setup = global.clone();
    setup.home_path = release.path().join("home");
    setup.image.cache.root_dir = release.path().join("image-cache");
    setup.deps_path = release.path().join("deps");
    setup.ublk.overlaybd.global_config_path = release.path().join("config/overlaybd.json");
    setup.memory_snapshot.overlaybd_global_config_path = release.path().join("config/memory.json");
    setup.firecracker.binary_path = Some(global.resolved_firecracker_binary_path());
    setup.kernel.image_path = Some(global.resolved_kernel_image_path());
    setup.tools.drive_path = None;
    setup.tools.version = Some(version.clone());
    let regctl = setup.resolved_regctl_binary();
    fs::create_dir_all(regctl.parent().unwrap())?;
    symlink(
        global.deps_path.join("overlaybd"),
        setup.deps_path.join("overlaybd"),
    )?;
    let (registry, server) = serve_tools_rootfs(&rootfs).await?;
    setup.tools.url = Some(format!("{registry}/tools:{{version}}"));
    let prepared = async {
        fs::write(
            &regctl,
            format!(
                "#!/bin/sh\nexec {} --host reg={registry},tls=disabled \"$@\"\n",
                shell_util::shell_quote(&global.resolved_regctl_binary().to_string_lossy())
            ),
        )?;
        fs::set_permissions(&regctl, fs::Permissions::from_mode(0o755))?;
        agentenv::setup::ensure_provisioning(&setup).await
    }
    .await;
    server.abort();
    prepared?;
    for entry in fs::read_dir(setup.deps_path.join("tools").join(&version))? {
        let entry = entry?;
        fs::rename(entry.path(), release.path().join(entry.file_name()))?;
    }

    let mut config = common::default_sandbox_config()?;
    config.common.sandbox.tools_drive_version = version.clone();
    let mut first =
        FirecrackerSandbox::new(config.clone(), agentenv::types::SandboxId::new(), None)?;
    let mut second = FirecrackerSandbox::new(config, agentenv::types::SandboxId::new(), None)?;
    tokio::try_join!(first.start(), second.start())?;
    let backing = |sandbox: &FirecrackerSandbox| {
        fs::canonicalize(sandbox.work_rootfs_path().with_file_name("rootfs.ext4"))
    };
    let device = backing(&first)?;
    assert!(fs::metadata(&device)?.file_type().is_block_device());
    assert_eq!(device, backing(&second)?);
    first.stop().await?;
    let output = second
        .run_command(
            "/agentenv/bin/busybox",
            &["cat", "/agentenv/tools-drive-version", "/sys/block/vda/ro"],
        )
        .await?;
    assert_eq!(output.exit_code, 0);
    assert_eq!(output.stdout.trim(), format!("{version}\n1"));
    let paused = second.pause().await?;
    assert_eq!(
        paused
            .downcast_ref::<FirecrackerPausedState>()
            .unwrap()
            .snapshot_config()
            .common
            .sandbox
            .tools_drive_version,
        version
    );
    second.resume().await?;
    assert_eq!(device, backing(&second)?);
    second.stop().await?;
    Ok(())
}

/// Shared body of the memory snapshot format test: pause a marked sandbox into
/// a temp dir, assert the direct OverlayBD snapshot artifact layout, validate
/// that the newest memory lower matches `[snapshot.publish_compression]`, and
/// verify that a resume round-trip preserves guest disk state.
async fn run_memory_snapshot_format_and_resume_case() -> Result<()> {
    let sandbox_config = common::default_sandbox_config()?;
    let mut sandbox = FirecrackerSandbox::new(sandbox_config, SandboxId::new(), None)?;
    sandbox.start().await?;

    write_disk_marker(&mut sandbox).await?;
    let snapshot = sandbox
        .capture_snapshot(
            agentenv::snapshot::SnapshotId::generate(),
            SnapshotPlacement::Distributed,
        )
        .await?;
    sandbox.stop().await?;

    let manifest = snapshot.runtime_manifest();
    let snapshot_dir = manifest
        .vm_state_path
        .parent()
        .expect("snapshot dir")
        .to_path_buf();
    assert!(manifest.vm_state_path.exists());
    assert!(manifest.memory.image_config_path.exists());
    assert!(snapshot_dir.join("mem_overlaybd/overlaybd.commit").exists());
    assert!(snapshot_dir.join("mem_image.json").exists());
    assert!(
        !snapshot_dir.join("mem.bin").exists(),
        "direct OverlayBD snapshot should not create mem.bin"
    );
    assert_memory_layer_matches_config(
        &manifest.memory.image_config_path,
        SnapshotPlacement::Distributed,
    )
    .await?;

    let mut resumed = FirecrackerSandbox::from_snapshot_files(
        Arc::clone(&snapshot),
        agentenv::sandbox::FirecrackerCommonConfig::from_global_config()?,
        SandboxId::new(),
        None,
    )?;
    resumed.start().await?;
    verify_disk_marker(&mut resumed).await?;
    resumed.stop().await?;
    wait_for_startup_recording(snapshot).await
}

/// Direct OverlayBD memory layers are built from Firecracker memory ranges
/// without an intermediate raw memory file and match the configured publish
/// compression format.
#[tokio::test]
async fn memory_snapshot_format_matches_config_and_resumes() -> Result<()> {
    common::setup().await;
    run_memory_snapshot_format_and_resume_case().await
}

#[tokio::test]
async fn firecracker_control_probe_detects_stop_resume_and_exit() -> Result<()> {
    use nix::sys::signal::{kill, Signal};
    common::setup().await;
    let mut sandbox =
        FirecrackerSandbox::new(common::default_sandbox_config()?, SandboxId::new(), None)?;
    sandbox.start().await?;
    let probe = sandbox.runtime_probe().context("no Firecracker probe")?;
    probe.check().await?;
    kill(probe.pid, Signal::SIGSTOP)?;
    let stopped = probe.check().await;
    kill(probe.pid, Signal::SIGCONT)?;
    assert!(stopped.is_err());
    probe.check().await?;
    kill(probe.pid, Signal::SIGKILL)?;
    assert!(probe.check().await.is_err());
    sandbox.stop().await
}

#[tokio::test]
async fn backend_pause_state_round_trips_through_encoded_artifacts() -> Result<()> {
    common::setup().await;
    let sandbox_config = common::default_sandbox_config()?;
    let tools_version = sandbox_config.common.sandbox.tools_drive_version.clone();
    let temp = tempfile::tempdir()?;
    let artifact_root = temp.path().join("paused-artifacts");
    fs::create_dir_all(&artifact_root)?;
    let id = SandboxId::new();
    let mut sandbox = FirecrackerSandbox::new(sandbox_config, id, Some(&artifact_root))?;
    sandbox.start().await?;

    write_disk_marker(&mut sandbox).await?;
    let paused_state = SandboxBackend::pause(&mut sandbox).await?;
    sandbox.stop().await?;

    let encoded = paused_state.encode()?;
    assert_eq!(encoded["common"]["tools_drive_version"], tools_version);
    assert!(encoded.get("tools").is_none());
    assert!(!artifact_root.join("tools").exists());
    drop(paused_state);

    let decoded = agentenv::sandbox::FirecrackerPausedState::decode(encoded)?;
    let mut resumed = FirecrackerSandbox::from_paused_state(&decoded, id, None, &artifact_root)?;
    resumed.start().await?;
    verify_disk_marker(&mut resumed).await?;
    resumed.stop().await?;
    Ok(())
}

#[tokio::test]
async fn consecutive_captures_keep_memory_baseline_and_release_generations() -> Result<()> {
    // A background startup recorder can hold a generation after its last reader exits.
    async fn wait_for_release(dir: &Path) -> Result<()> {
        tokio::time::timeout(std::time::Duration::from_secs(15), async {
            while dir.exists() {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .with_context(|| format!("snapshot generation still in use: {}", dir.display()))
    }

    const MEMORY_REQUEST: &str = "printf '%s\\n' \"$1\" > /tmp/memory-commands; \
        read -r state < /tmp/memory-replies; printf '%s' \"$state\"";
    common::setup().await;
    let mut sandbox =
        FirecrackerSandbox::new(common::default_sandbox_config()?, SandboxId::new(), None)?;
    sandbox.start().await?;
    let output = sandbox
        .run_command(
            "sh",
            &[
                "-c",
                "mkfifo /tmp/memory-commands /tmp/memory-replies; \
                 (first=base; second=base; exec 3<>/tmp/memory-commands; \
                 exec 4<>/tmp/memory-replies; while read -r command <&3; do \
                 case $command in first) first=changed;; second) second=changed;; esac; \
                 printf '%s:%s\\n' \"$first\" \"$second\" >&4; done) \
                 </dev/null >/dev/null 2>&1 &",
            ],
        )
        .await?;
    assert_eq!(output.exit_code, 0, "{}", output.stderr);
    let baseline = sandbox
        .capture_snapshot(
            agentenv::snapshot::SnapshotId::generate(),
            SnapshotPlacement::Distributed,
        )
        .await?;
    sandbox.stop().await?;
    drop(sandbox);
    let baseline_dir = baseline
        .runtime_manifest()
        .vm_state_path
        .parent()
        .unwrap()
        .to_path_buf();
    // Each generation owns its files, so compare layer identities across captures.
    let memory_layer_ids = |path: &Path| -> Result<Vec<String>> {
        Ok(overlaybd::config::load_image_config(path)?
            .lowers
            .into_iter()
            .map(|layer| layer.uuid)
            .collect())
    };
    let mut previous = memory_layer_ids(&baseline.runtime_manifest().memory.image_config_path)?;
    let initial_len = previous.len();
    let common = agentenv::sandbox::FirecrackerCommonConfig::from_global_config()?;
    let incremental = common.track_dirty_pages && common.clear_dirty_pages;
    let mut running = FirecrackerSandbox::from_snapshot_files(
        std::sync::Arc::clone(&baseline),
        common,
        SandboxId::new(),
        None,
    )?;
    running.start().await?;
    drop(baseline);

    for (command, expected) in [
        ("first", "changed:base"),
        ("second", "changed:changed"),
        ("report", "changed:changed"),
    ] {
        let output = running
            .run_command("sh", &["-c", MEMORY_REQUEST, "memory-request", command])
            .await?;
        assert_eq!(output.exit_code, 0, "{}", output.stderr);
        assert_eq!(output.stdout, expected);
        let captured = SandboxBackend::snapshot(
            &mut running,
            agentenv::snapshot::SnapshotId::generate(),
            agentenv::snapshot::SnapshotPlacement::Distributed,
        )
        .await?;
        let manifest = captured.runtime_manifest();
        let generation_dir = manifest.vm_state_path.parent().unwrap().to_path_buf();
        let layers = memory_layer_ids(&manifest.memory.image_config_path)?;
        let (delta, inherited) = layers.split_last().context("missing memory delta")?;
        assert!(
            !delta.is_empty() && !previous.contains(delta),
            "{command}: expected a new memory delta"
        );
        // The first dirty capture advances the incremental baseline. Later
        // captures may skip CLEAR on high overlap and replace only the last delta.
        let expected = if !incremental {
            &previous[..initial_len]
        } else if previous.len() > initial_len + 1 && inherited.len() < previous.len() {
            &previous[..previous.len() - 1]
        } else {
            &previous[..]
        };
        assert_eq!(inherited, expected, "{command}: unexpected memory baseline");
        previous = layers;
        drop(captured);
        wait_for_release(&generation_dir).await?;
        assert!(
            baseline_dir.exists(),
            "running memory still needs its baseline"
        );
    }

    let paused = running
        .capture_snapshot(
            agentenv::snapshot::SnapshotId::generate(),
            SnapshotPlacement::Distributed,
        )
        .await?;
    running.stop().await?;
    drop(running);
    wait_for_release(&baseline_dir).await?;
    let final_dir = paused
        .runtime_manifest()
        .vm_state_path
        .parent()
        .unwrap()
        .to_path_buf();
    let mut resumed = FirecrackerSandbox::from_snapshot_files(
        paused,
        agentenv::sandbox::FirecrackerCommonConfig::from_global_config()
            .expect("snapshot launch config"),
        SandboxId::new(),
        None,
    )?;
    resumed.start().await?;
    let output = resumed
        .run_command("sh", &["-c", MEMORY_REQUEST, "memory-request", "report"])
        .await?;
    assert_eq!(output.exit_code, 0, "{}", output.stderr);
    assert_eq!(output.stdout, "changed:changed");
    resumed.stop().await?;
    drop(resumed);
    wait_for_release(&final_dir).await?;
    Ok(())
}

#[tokio::test]
async fn repeated_capture_and_pause_compacts_live_disks_without_losing_old_snapshots() -> Result<()>
{
    common::setup().await;
    let storage = tempfile::tempdir()?;
    let runtime = storage.path().join("runtime");
    fs::create_dir(&runtime)?;
    let id = SandboxId::new();
    let mut config = common::default_sandbox_config()?;
    config.vcpu_count = 1;
    config.mem_size_mib = 128;
    let mut sandbox = FirecrackerSandbox::new(config, id, Some(&runtime))?;
    sandbox.start().await?;
    let runtime_config = runtime.join("overlaybd/image.json");
    let initial_layers = overlaybd::config::load_image_config(&runtime_config)?
        .lowers
        .len();
    let mut retained = Vec::new();
    let mut previous_layers = initial_layers;
    let mut compactions = 0;
    for capture in 1..=70 {
        let marker = capture.to_string();
        let output = sandbox
            .run_command(
                "sh",
                &["-c", &format!("echo {marker} > {DISK_MARKER_PATH}")],
            )
            .await?;
        assert_eq!(output.exit_code, 0, "{}", output.stderr);
        let old_paths = lower_file_paths_from_image_config(&runtime_config)?;
        let snapshot = sandbox
            .capture_snapshot(
                agentenv::snapshot::SnapshotId::generate(),
                SnapshotPlacement::Local,
            )
            .await?;
        if capture == 1 {
            assert_memory_layer_matches_config(
                &snapshot.runtime_manifest().memory.image_config_path,
                SnapshotPlacement::Local,
            )
            .await?;
        }
        if capture == 3 {
            assert_eq!(
                lower_file_paths_from_image_config(
                    &snapshot.runtime_manifest().memory.image_config_path
                )?
                .len(),
                2,
                "full memory history must compact before appending the next delta"
            );
        }
        let new_paths = lower_file_paths_from_image_config(&runtime_config)?;
        if new_paths.len() < previous_layers {
            compactions += 1;
            for path in &old_paths {
                if path.starts_with(&runtime) && !new_paths.contains(path) {
                    assert!(
                        !path.exists(),
                        "compacted runtime name must be reclaimed: {}",
                        path.display()
                    );
                }
            }
        }
        previous_layers = new_paths.len();
        assert!(new_paths.len() <= initial_layers + 32);
        if capture == 1 || capture == 35 {
            retained.push((snapshot, marker.clone()));
        }
        sandbox.resume().await?;
        let paused = SandboxBackend::pause(&mut sandbox).await?;
        sandbox.stop().await?;
        drop(sandbox);
        let mut state = FirecrackerPausedState::decode(paused.encode()?)?;
        drop(paused);
        if capture == 2 {
            let mut config = state.snapshot_config().clone();
            // Incremental capture retains the first delta before the next pause
            // seals its upper. Pad with the newest layer to preserve both writes.
            let incremental = config.common.track_dirty_pages && config.common.clear_dirty_pages;
            let expected_layers = if incremental { 2 } else { 1 };
            let memory = &mut config.mem_overlaybd_config;
            let path = &memory.image_config_path;
            let mut image = overlaybd::config::load_image_config(path)?;
            assert_eq!(image.lowers.len(), expected_layers);
            image.lowers.resize(
                overlaybd::index_file::MAX_STACK_LAYERS,
                image.lowers.last().unwrap().clone(),
            );
            fs::write(path, serde_json::to_vec(&image)?)?;
            let layers = memory
                .layers
                .as_mut()
                .context("paused memory layer chain")?;
            assert_eq!(layers.layers.len(), expected_layers);
            layers.layers.resize(
                overlaybd::index_file::MAX_STACK_LAYERS,
                layers.layers.last().unwrap().clone(),
            );
            state = FirecrackerPausedState::new(config);
        }
        sandbox = FirecrackerSandbox::from_paused_state(&state, id, None, &runtime)?;
        sandbox.start().await?;
        let output = sandbox.run_command("cat", &[DISK_MARKER_PATH]).await?;
        assert_eq!(output.stdout.trim(), marker);
    }
    assert!(
        compactions >= 2,
        "test must cross multiple compaction thresholds"
    );
    sandbox.stop().await?;
    drop(sandbox);
    fs::remove_dir_all(runtime)?;
    for (snapshot, marker) in retained {
        let mut restored = FirecrackerSandbox::from_snapshot_files(
            std::sync::Arc::clone(&snapshot),
            agentenv::sandbox::FirecrackerCommonConfig::from_global_config()
                .expect("snapshot launch config"),
            SandboxId::new(),
            None,
        )?;
        restored.start().await?;
        let output = restored.run_command("cat", &[DISK_MARKER_PATH]).await?;
        assert_eq!(output.stdout.trim(), marker);
        restored.stop().await?;
    }
    Ok(())
}

#[tokio::test]
async fn fork_children_keep_their_snapshot_after_source_teardown() -> Result<()> {
    common::setup().await;
    let mut config = common::default_sandbox_config()?;
    config.vcpu_count = 1;
    config.mem_size_mib = 128;
    let mut source = FirecrackerSandbox::new(config, SandboxId::new(), None)?;
    source.start().await?;
    write_disk_marker(&mut source).await?;
    let child_ids = [SandboxId::new(), SandboxId::new()];
    let storage = tempfile::tempdir()?;
    let child_roots = child_ids
        .iter()
        .map(|id| {
            let path = storage.path().join(id.to_string());
            fs::create_dir(&path).unwrap();
            agentenv::sandbox::SandboxForkSpec {
                sandbox_id: *id,
                storage_root: path,
                envd_access_token: None,
                extra_drives: Vec::new(),
                replace_drive_ids: Vec::new(),
            }
        })
        .collect::<Vec<_>>();
    let children =
        SandboxBackend::fork(&mut source, Box::pin(async move { Ok(child_roots) })).await?;
    assert_eq!(children.len(), child_ids.len());
    verify_disk_marker(&mut source).await?;
    source.stop().await?;
    drop(source);

    for child in children {
        let mut child = child?;
        let paused = child.pause().await?;
        child.stop().await?;
        drop(child);
        let state = paused.downcast_ref::<FirecrackerPausedState>().unwrap();
        let storage_root = state
            .snapshot_config()
            .vm_state_path
            .parent()
            .unwrap()
            .to_path_buf();
        let encoded = state.encode()?;
        drop(paused);
        let restored = FirecrackerPausedState::decode(encoded)?;
        let mut resumed = FirecrackerSandbox::from_paused_state(
            &restored,
            SandboxId::new(),
            None,
            &storage_root,
        )?;
        resumed.start().await?;
        verify_disk_marker(&mut resumed).await?;
        resumed.stop().await?;
    }
    Ok(())
}

#[tokio::test]
async fn snapshot_chain_survives_after_parent_snapshot_handle_is_dropped() -> Result<()> {
    common::setup().await;
    let sandbox_config = common::default_sandbox_config()?;
    let mut sandbox = FirecrackerSandbox::new(sandbox_config, SandboxId::new(), None)?;
    sandbox.start().await?;

    write_disk_marker(&mut sandbox).await?;
    let first_snapshot = sandbox
        .capture_snapshot(
            agentenv::snapshot::SnapshotId::generate(),
            SnapshotPlacement::Distributed,
        )
        .await?;
    sandbox.stop().await?;
    drop(sandbox);
    assert_memory_layer_matches_config(
        &first_snapshot.runtime_manifest().memory.image_config_path,
        SnapshotPlacement::Distributed,
    )
    .await?;
    let first_snapshot_dir = fs::canonicalize(
        first_snapshot
            .runtime_manifest()
            .vm_state_path
            .parent()
            .unwrap(),
    )?;
    let first_persistent_generation = fs::canonicalize(
        first_snapshot
            .runtime_manifest()
            .memory
            .image_config_path
            .parent()
            .context("first memory image should live under a persistent generation dir")?,
    )?;
    let first_rootfs_commit = lower_file_paths_from_image_config(
        &first_snapshot.runtime_manifest().rootfs.image_config_path,
    )?
    .pop()
    .context("first snapshot should contain a captured rootfs layer")?;
    assert!(
        first_snapshot_dir.exists(),
        "first snapshot tempdir should exist at {}",
        first_snapshot_dir.display()
    );

    // Resume from first, write additional data, pause again.
    let mut resumed = FirecrackerSandbox::from_snapshot_files(
        Arc::clone(&first_snapshot),
        agentenv::sandbox::FirecrackerCommonConfig::from_global_config()?,
        SandboxId::new(),
        None,
    )?;
    resumed.start().await?;
    verify_disk_marker(&mut resumed).await?;
    let second_snapshot = resumed
        .capture_snapshot(
            agentenv::snapshot::SnapshotId::generate(),
            SnapshotPlacement::Distributed,
        )
        .await?;
    resumed.stop().await?;
    drop(resumed);
    assert_memory_layer_matches_config(
        &second_snapshot.runtime_manifest().memory.image_config_path,
        SnapshotPlacement::Distributed,
    )
    .await?;
    let second_snapshot_dir = fs::canonicalize(
        second_snapshot
            .runtime_manifest()
            .vm_state_path
            .parent()
            .unwrap(),
    )?;
    let second_mem_lowers = lower_file_paths_from_image_config(
        &second_snapshot.runtime_manifest().memory.image_config_path,
    )?;
    assert!(
        second_mem_lowers
            .iter()
            .all(|path| !path.starts_with(&first_persistent_generation)),
        "second memory snapshot should adopt first generation layers instead of referencing {}: {second_mem_lowers:?}",
        first_persistent_generation.display(),
    );
    assert!(
        second_mem_lowers
            .iter()
            .any(|path| path.starts_with(second_snapshot_dir.join("layers"))),
        "second memory snapshot should retain adopted layers under its own generation",
    );
    assert!(
        second_mem_lowers.iter().all(|path| path.exists()),
        "second memory snapshot should reference existing lower files",
    );

    let second_rootfs_lowers = lower_file_paths_from_image_config(
        &second_snapshot.runtime_manifest().rootfs.image_config_path,
    )?;
    let second_rootfs_dir = fs::canonicalize(
        second_snapshot
            .runtime_manifest()
            .rootfs
            .image_config_path
            .parent()
            .context("second rootfs image should have a parent dir")?,
    )?;
    assert!(
        second_rootfs_lowers
            .iter()
            .all(|path| path != &first_rootfs_commit),
        "second rootfs snapshot should adopt first generation layers instead of referencing {}: {second_rootfs_lowers:?}",
        first_rootfs_commit.display(),
    );
    assert!(
        second_rootfs_lowers
            .iter()
            .any(|path| path.starts_with(second_rootfs_dir.join("layers"))),
        "second rootfs snapshot should retain adopted layers under its own rootfs dir",
    );
    assert!(
        second_rootfs_lowers.iter().all(|path| path.exists()),
        "second rootfs snapshot should reference existing lower files",
    );

    // Drop first snapshot handle — second snapshot's layers should still be valid.
    wait_for_startup_recording(first_snapshot).await?;
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while first_snapshot_dir.exists() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .context("first snapshot must be reclaimed before testing the next generation")?;

    let mut resumed_again = FirecrackerSandbox::from_snapshot_files(
        std::sync::Arc::clone(&second_snapshot),
        agentenv::sandbox::FirecrackerCommonConfig::from_global_config()
            .expect("snapshot launch config"),
        SandboxId::new(),
        None,
    )?;
    resumed_again.start().await?;
    verify_disk_marker(&mut resumed_again).await?;

    // A subsequent capture owns its closure in the directory named by its ID.
    let next_id = agentenv::snapshot::SnapshotId::generate();
    let dir_snapshot = resumed_again
        .capture_snapshot(next_id.clone(), SnapshotPlacement::Distributed)
        .await?;
    resumed_again.stop().await?;
    drop(resumed_again);
    let actual_snapshot_dir = dir_snapshot
        .runtime_manifest()
        .vm_state_path
        .parent()
        .unwrap();
    assert_eq!(
        actual_snapshot_dir,
        ConfigManager::global_config()
            .snapshot
            .local_root
            .join(next_id.to_string())
    );
    let memory_lowers = lower_file_paths_from_image_config(
        &dir_snapshot.runtime_manifest().memory.image_config_path,
    )?;
    let disk_lowers = lower_file_paths_from_image_config(
        &dir_snapshot.runtime_manifest().rootfs.image_config_path,
    )?;
    for paths in [&memory_lowers, &disk_lowers] {
        assert_no_lower_paths_under(paths, &second_snapshot_dir, "independent captured snapshot");
        assert!(paths.iter().all(|path| path.exists()));
    }
    wait_for_startup_recording(second_snapshot).await?;
    let mut resumed_from_dir = FirecrackerSandbox::from_snapshot_files(
        Arc::clone(&dir_snapshot),
        agentenv::sandbox::FirecrackerCommonConfig::from_global_config()?,
        SandboxId::new(),
        None,
    )?;
    resumed_from_dir.start().await?;
    verify_disk_marker(&mut resumed_from_dir).await?;
    resumed_from_dir.stop().await?;
    wait_for_startup_recording(dir_snapshot).await
}

/// Verify multiple resumes from the same snapshot each get independent writable
/// state. Each instance reads the shared marker and writes its own file.
#[tokio::test]
async fn multiple_resumes_have_independent_disk_state() -> Result<()> {
    common::setup().await;
    let sandbox_config = common::default_sandbox_config()?;
    let mut sandbox = FirecrackerSandbox::new(sandbox_config, SandboxId::new(), None)?;
    sandbox.start().await?;

    write_disk_marker(&mut sandbox).await?;
    let snapshot = sandbox
        .capture_snapshot(
            agentenv::snapshot::SnapshotId::generate(),
            SnapshotPlacement::Distributed,
        )
        .await?;
    sandbox.stop().await?;

    // Resume multiple VMs sequentially from the same snapshot.
    // Each one should see the original marker and produce its own independent snapshot.
    let vm_count = 2;
    let mut snapshots = Vec::new();
    for i in 0..vm_count {
        let mut resumed = FirecrackerSandbox::from_snapshot_files(
            std::sync::Arc::clone(&snapshot),
            agentenv::sandbox::FirecrackerCommonConfig::from_global_config()
                .expect("snapshot launch config"),
            SandboxId::new(),
            None,
        )?;
        resumed.start().await?;
        verify_disk_marker(&mut resumed).await?;
        // Write a per-instance marker to prove writable state is independent.
        let per_vm_marker = format!("{DISK_MARKER_PATH}.vm{i}");
        let output = resumed
            .run_command("sh", &["-c", &format!("echo ok > {per_vm_marker}")])
            .await?;
        assert_eq!(
            output.exit_code, 0,
            "per-vm write failed: {}",
            output.stderr
        );
        let snap = resumed
            .capture_snapshot(
                agentenv::snapshot::SnapshotId::generate(),
                SnapshotPlacement::Distributed,
            )
            .await?;
        resumed.stop().await?;
        snapshots.push(snap);
    }

    // Verify each snapshot still has the original marker.
    for snap in &snapshots {
        let mut sandbox = FirecrackerSandbox::from_snapshot_files(
            std::sync::Arc::clone(snap),
            agentenv::sandbox::FirecrackerCommonConfig::from_global_config()
                .expect("snapshot launch config"),
            SandboxId::new(),
            None,
        )?;
        sandbox.start().await?;
        verify_disk_marker(&mut sandbox).await?;
        sandbox.stop().await?;
        wait_for_startup_recording(snap).await?;
    }

    wait_for_startup_recording(snapshot).await
}

/// Runs a connectivity probe, retrying expected successes so transient public
/// DNS or upstream failures do not fail policy assertions. Expected failures
/// run once: a retry cannot turn a correctly blocked connection into a pass.
async fn run_connectivity_probe(
    sandbox: &mut FirecrackerSandbox,
    cmd: &str,
    args: &[&str],
    should_succeed: bool,
) -> Result<ProcessOutput> {
    const ATTEMPTS: usize = 3;
    let mut attempt = 1;
    loop {
        let output = sandbox.run_command(cmd, args).await?;
        if output.exit_code == 0 || !should_succeed || attempt == ATTEMPTS {
            // Finish teardown before a failed assertion drops the test runtime.
            if (output.exit_code == 0) != should_succeed {
                sandbox.stop().await?;
            }
            return Ok(output);
        }
        tracing::warn!(
            attempt,
            exit_code = output.exit_code,
            stderr = %output.stderr,
            "connectivity probe failed; retrying"
        );
        attempt += 1;
        tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    }
}

async fn assert_tcp_connect(
    sandbox: &mut FirecrackerSandbox,
    destination: &str,
    should_succeed: bool,
) -> Result<()> {
    let cmd = format!("timeout 5 bash -lc ': </dev/tcp/{destination}'");
    let output = run_connectivity_probe(sandbox, "bash", &["-lc", &cmd], should_succeed).await?;
    assert_eq!(
        output.exit_code == 0,
        should_succeed,
        "tcp connectivity expectation failed for {destination}; exit={}, stdout={}, stderr={}",
        output.exit_code,
        output.stdout,
        output.stderr
    );
    Ok(())
}

async fn assert_curl(
    sandbox: &mut FirecrackerSandbox,
    url: &str,
    should_succeed: bool,
) -> Result<()> {
    let output = run_connectivity_probe(
        sandbox,
        "curl",
        &[
            "--noproxy",
            "*",
            "-4",
            "-sS",
            "--connect-timeout",
            "5",
            "--max-time",
            "10",
            "-o",
            "/dev/null",
            "--",
            url,
        ],
        should_succeed,
    )
    .await?;
    assert_eq!(
        output.exit_code == 0,
        should_succeed,
        "curl expectation failed for {url}; exit={}, stdout={}, stderr={}",
        output.exit_code,
        output.stdout,
        output.stderr
    );
    Ok(())
}

async fn test_network(sandbox: &mut FirecrackerSandbox, after_resume: bool) -> Result<()> {
    let checks = [("tcp_ip", "8.8.8.8/53"), ("tcp_host", "www.baidu.com/443")];

    for (name, destination) in checks {
        if let Err(err) = assert_tcp_connect(sandbox, destination, true).await {
            tracing::error!(
                name,
                after_resume,
                error = %err,
                "connectivity check failed"
            );
            return Err(err).with_context(|| format!("connectivity check failed: {name}"));
        }
    }

    Ok(())
}

#[tokio::test]
async fn microvm_can_access_internet() -> Result<()> {
    common::setup().await;
    let sandbox_config = common::default_sandbox_config()?;
    let mut sandbox = FirecrackerSandbox::new(sandbox_config, SandboxId::new(), None)?;
    sandbox.start().await?;
    write_guest_resolv_conf(&mut sandbox, &format!("nameserver {TEST_DNS_SERVER}\n")).await?;
    test_network(&mut sandbox, false).await?;
    let snapshot = sandbox
        .capture_snapshot(
            agentenv::snapshot::SnapshotId::generate(),
            SnapshotPlacement::Distributed,
        )
        .await?;
    sandbox.stop().await?;

    let mut resumed_sandbox = FirecrackerSandbox::from_snapshot_files(
        std::sync::Arc::clone(&snapshot),
        agentenv::sandbox::FirecrackerCommonConfig::from_global_config()
            .expect("snapshot launch config"),
        SandboxId::new(),
        None,
    )?;
    resumed_sandbox.start().await?;
    test_network(&mut resumed_sandbox, true).await?;
    resumed_sandbox.stop().await?;

    wait_for_startup_recording(snapshot).await
}

/// Checks that `/etc/hosts` alone maps the guest hostname to the address the
/// kernel took from the `ip=` boot argument.
async fn assert_hostname_resolves_from_hosts_file(sandbox: &mut FirecrackerSandbox) -> Result<()> {
    let script = r#"host=$(hostname)
addr=$(sed -n 's/.*[[:space:]]ip=\([0-9.]*\):.*/\1/p' /proc/cmdline)
resolved=$(getent -s files hosts "$host" | awk '{print $1}')
echo "$host $addr $resolved""#;
    let output = sandbox.run_command("sh", &["-c", script]).await?;
    assert_eq!(output.exit_code, 0, "stderr: {}", output.stderr);
    let fields: Vec<&str> = output.stdout.split_whitespace().collect();
    assert!(
        matches!(fields.as_slice(), ["instance", addr, resolved] if addr == resolved),
        "expected hostname `instance` to resolve to the guest address from /etc/hosts, \
         got (hostname, guest address, resolved address) = {fields:?}"
    );
    Ok(())
}

/// Issue #319: the guest hostname must resolve without DNS, on cold start and
/// after a snapshot restore.
#[tokio::test]
async fn guest_hostname_resolves_without_dns() -> Result<()> {
    common::setup().await;
    let sandbox_config = common::default_sandbox_config()?;
    let mut sandbox = FirecrackerSandbox::new(sandbox_config, SandboxId::new(), None)?;
    sandbox.start().await?;
    assert_hostname_resolves_from_hosts_file(&mut sandbox).await?;
    let snapshot = sandbox
        .capture_snapshot(
            agentenv::snapshot::SnapshotId::generate(),
            SnapshotPlacement::Distributed,
        )
        .await?;
    sandbox.stop().await?;

    let mut resumed_sandbox = FirecrackerSandbox::from_snapshot_files(
        std::sync::Arc::clone(&snapshot),
        agentenv::sandbox::FirecrackerCommonConfig::from_global_config()
            .expect("snapshot launch config"),
        SandboxId::new(),
        None,
    )?;
    resumed_sandbox.start().await?;
    assert_hostname_resolves_from_hosts_file(&mut resumed_sandbox).await?;
    resumed_sandbox.stop().await?;

    wait_for_startup_recording(snapshot).await
}

/// Points the guest resolver at an explicit address.
///
/// The node advertises `TEST_DNS_SERVER` through `AENV_NETWORK_GUEST_DNS_SERVER`,
/// but the guest only picks the `ip=` boot argument up in `/proc/net/pnp`, and
/// the test rootfs ships its own `/etc/resolv.conf`, so write the same address
/// where glibc looks for it.
async fn write_guest_resolv_conf(sandbox: &mut FirecrackerSandbox, contents: &str) -> Result<()> {
    let result = sandbox
        .run_command(
            "sh",
            &[
                "-c",
                "printf '%s' \"$1\" > /etc/resolv.conf",
                "sh",
                contents,
            ],
        )
        .await;
    if result.as_ref().is_ok_and(|output| output.exit_code == 0) {
        return Ok(());
    }

    sandbox.stop().await?;
    let output = result.context("write guest /etc/resolv.conf")?;
    bail!("write guest /etc/resolv.conf failed: {output:?}");
}

async fn assert_guest_dns(sandbox: &mut FirecrackerSandbox, allowed: bool) -> Result<()> {
    // Query the configured resolver directly through glibc, bypassing /etc/hosts.
    // use-vc forces a TCP query even for a small response.
    for transport in ["", "use-vc"] {
        let options = format!("RES_OPTIONS=attempts:1 timeout:2 {transport}");
        let output = run_connectivity_probe(
            sandbox,
            "env",
            &[&options, "getent", "-s", "dns", "ahostsv4", "example.com"],
            allowed,
        )
        .await?;
        if output.exit_code != if allowed { 0 } else { 2 } {
            sandbox.stop().await?;
        }
        assert_eq!(
            output.exit_code,
            if allowed { 0 } else { 2 },
            "{options}: {output:?}"
        );
        if allowed {
            let resolved = output
                .stdout
                .split_whitespace()
                .any(|field| field.parse::<std::net::Ipv4Addr>().is_ok());
            if !resolved {
                sandbox.stop().await?;
            }
            assert!(resolved, "DNS query returned no IPv4 address: {output:?}");
        }
    }
    Ok(())
}

#[tokio::test]
async fn microvm_network_policy_controls_egress() -> Result<()> {
    common::setup().await;
    let mut config = common::default_sandbox_config()?;
    config.common.sandbox.network_policy = Some(SandboxNetworkPolicy {
        base_policy: BaseSandboxNetworkPolicy::Deny,
        ..Default::default()
    });
    let mut sandbox = FirecrackerSandbox::new(config, SandboxId::new(), None)?;
    sandbox.start().await?;
    // Guest queries, node DNS grants, and policy grants all use this resolver.
    write_guest_resolv_conf(&mut sandbox, &format!("nameserver {TEST_DNS_SERVER}\n")).await?;
    assert_guest_dns(&mut sandbox, false).await?;

    let mut policy = SandboxNetworkPolicy::new(
        true,
        BaseSandboxNetworkPolicy::Default,
        SandboxNetworkEgressPolicy::new(
            Some(vec!["example.com".into()]),
            Some(vec!["0.0.0.0/0".into()]),
            Some(&[TEST_DNS_SERVER.to_string()]),
        )?,
    );
    sandbox.update_network_policy(Some(policy.clone())).await?;
    assert_tcp_connect(&mut sandbox, &format!("{TEST_DNS_SERVER}/53"), true).await?;
    assert_guest_dns(&mut sandbox, true).await?;

    policy.egress.dns_servers = Some(vec![]);
    sandbox.update_network_policy(Some(policy)).await?;
    assert_guest_dns(&mut sandbox, false).await?;
    assert_tcp_connect(&mut sandbox, &format!("{TEST_DNS_SERVER}/53"), false).await?;
    // The domain proxy must still resolve its upstream when guest DNS is denied.
    let output = run_connectivity_probe(
        &mut sandbox,
        "curl",
        &[
            "--noproxy",
            "*",
            "--resolve",
            "example.com:443:203.0.113.1",
            "-sS",
            "--max-time",
            "10",
            "https://example.com/",
        ],
        true,
    )
    .await?;
    assert_eq!(output.exit_code, 0, "{}", output.stderr);

    sandbox.update_network_policy(None).await?;
    assert_guest_dns(&mut sandbox, true).await?;

    sandbox
        .update_network_policy(Some(SandboxNetworkPolicy::new(
            true,
            BaseSandboxNetworkPolicy::Deny,
            SandboxNetworkEgressPolicy::new(Some(vec!["8.8.8.8".to_string()]), None, None)?,
        )))
        .await?;

    assert_tcp_connect(&mut sandbox, "8.8.8.8/53", true).await?;
    assert_tcp_connect(&mut sandbox, "1.1.1.1/53", false).await?;

    sandbox
        .update_network_policy(Some(SandboxNetworkPolicy::new(
            true,
            BaseSandboxNetworkPolicy::Deny,
            SandboxNetworkEgressPolicy::new(Some(vec!["1.1.1.1".to_string()]), None, None)?,
        )))
        .await?;

    assert_tcp_connect(&mut sandbox, "8.8.8.8/53", false).await?;
    assert_tcp_connect(&mut sandbox, "1.1.1.1/53", true).await?;

    sandbox
        .update_network_policy(Some(SandboxNetworkPolicy::new(
            true,
            BaseSandboxNetworkPolicy::Allow,
            SandboxNetworkEgressPolicy::new(
                Some(vec!["8.8.8.8".to_string()]),
                Some(vec!["8.8.8.0/24".to_string(), "1.1.1.1".to_string()]),
                None,
            )?,
        )))
        .await?;

    assert_tcp_connect(&mut sandbox, "8.8.8.8/53", true).await?;
    assert_tcp_connect(&mut sandbox, "1.1.1.1/53", false).await?;
    assert_tcp_connect(&mut sandbox, "8.8.4.4/53", true).await?;

    sandbox.update_network_policy(None).await?;
    assert_tcp_connect(&mut sandbox, "8.8.8.8/53", true).await?;
    assert_tcp_connect(&mut sandbox, "1.1.1.1/53", true).await?;
    assert_tcp_connect(&mut sandbox, "10.11.0.9/80", false).await?;

    // Node-level denies take precedence over allowOut.
    sandbox
        .update_network_policy(Some(SandboxNetworkPolicy::new(
            true,
            BaseSandboxNetworkPolicy::Allow,
            SandboxNetworkEgressPolicy::new(Some(vec!["10.11.0.9".to_string()]), None, None)?,
        )))
        .await?;
    assert_tcp_connect(&mut sandbox, "10.11.0.9/80", false).await?;

    sandbox
        .update_network_policy(Some(SandboxNetworkPolicy::new(
            true,
            BaseSandboxNetworkPolicy::Default,
            SandboxNetworkEgressPolicy::new(
                Some(vec!["www.baidu.com".to_string()]),
                Some(vec!["0.0.0.0/0".to_string()]),
                Some(&[TEST_DNS_SERVER.to_string()]),
            )?,
        )))
        .await?;

    assert_curl(&mut sandbox, "http://www.baidu.com/", true).await?;
    assert_curl(&mut sandbox, "https://www.baidu.com/", true).await?;
    assert_curl(&mut sandbox, "https://www.qq.com/", false).await?;

    sandbox
        .update_network_policy(Some(SandboxNetworkPolicy::new(
            true,
            BaseSandboxNetworkPolicy::Default,
            SandboxNetworkEgressPolicy::new(
                Some(vec!["www.qq.com".to_string()]),
                Some(vec!["0.0.0.0/0".to_string()]),
                Some(&[TEST_DNS_SERVER.to_string()]),
            )?,
        )))
        .await?;

    assert_curl(&mut sandbox, "https://www.baidu.com/", false).await?;
    assert_curl(&mut sandbox, "https://www.qq.com/", true).await?;

    sandbox.update_network_policy(None).await?;
    assert_curl(&mut sandbox, "https://www.baidu.com/", true).await?;
    assert_curl(&mut sandbox, "https://www.qq.com/", true).await?;

    sandbox.stop().await?;
    Ok(())
}
