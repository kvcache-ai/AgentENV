use std::sync::Arc;

use agentenv::sandbox::{
    LingcorePausedState, LingcoreSandbox, LingcoreSandboxConfig, OverlaybdConfig, SandboxBackend,
    SandboxBackendFactory, SandboxExecutor, SandboxForkSpec, SandboxLaunchConfig,
};
use agentenv::snapshot::{SnapshotHandle, SnapshotPlacement};
use agentenv::types::SandboxId;
use anyhow::{bail, Result};
use tempfile::TempDir;

use crate::common;

fn test_config() -> Result<LingcoreSandboxConfig> {
    let (_, image_config_path) = common::default_rootfs_template_build_spec_with_image_config();
    let mut config = LingcoreSandboxConfig::from_global_config_with_user_image(OverlaybdConfig {
        layers: None,
        image_config_path,
        read_only: false,
        runtime_upper_mode: overlaybd::config::UpperMode::LogStructured,
    })?;
    config.common.vcpu_count = 1;
    config.common.mem_size_mib = 512;
    Ok(config)
}

async fn run_ok(sandbox: &LingcoreSandbox, script: &str) -> Result<String> {
    let output = sandbox.run_command("sh", &["-lc", script]).await?;
    if output.exit_code != 0 {
        bail!(
            "command '{script}' failed ({}): stdout={} stderr={}",
            output.exit_code,
            output.stdout,
            output.stderr
        );
    }
    Ok(output.stdout.trim().to_string())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lingcore_boot_snapshot_pause_resume_and_fork() -> Result<()> {
    common::setup().await;
    if std::env::var_os("AENV_LINGCORE_BINARY").is_none()
        && !agentenv::cfg::ConfigManager::global_config()
            .resolved_lingcore_binary_path()
            .is_file()
    {
        eprintln!(
            "skipping lingcore test: set AENV_LINGCORE_BINARY or install lingcore under AENV_DEPS_PATH/lingcore/<version>/bin"
        );
        return Ok(());
    }
    let root = TempDir::new()?;

    let id = SandboxId::new();
    let launch = SandboxLaunchConfig {
        sandbox_id: id,
        snapshot_id: "lingcore-integration".to_string(),
        ..Default::default()
    };
    let mut sandbox = LingcoreSandbox::new(
        test_config()?.apply_launch_config(&launch),
        id,
        Some(root.path()),
    )?;
    sandbox.start().await?;

    let hostname = run_ok(&sandbox, "hostname").await?;
    assert!(!hostname.is_empty());
    run_ok(
        &sandbox,
        "mount -t tmpfs tmpfs /mnt && printf 'ram-marker' > /mnt/ram && printf 'disk-marker' > /root/disk",
    )
    .await?;

    // 1. Distributed/local snapshot captured from a running guest, then resumed.
    let snapshot = sandbox
        .snapshot(
            agentenv::snapshot::SnapshotId::generate(),
            SnapshotPlacement::Local,
        )
        .await?;
    assert_eq!(
        snapshot.runtime_manifest().backend,
        agentenv::snapshot::LINGCORE_BACKEND
    );
    assert_eq!(run_ok(&sandbox, "cat /mnt/ram").await?, "ram-marker");
    run_ok(&sandbox, "printf 'after-snapshot' > /mnt/after").await?;

    // 2. Fork two children from the running source; COW keeps them independent.
    let child_roots = [TempDir::new()?, TempDir::new()?];
    let child_ids = [SandboxId::new(), SandboxId::new()];
    let specs = {
        let roots: Vec<_> = child_roots
            .iter()
            .map(|dir| dir.path().to_path_buf())
            .collect();
        Box::pin(async move {
            Ok(child_ids
                .iter()
                .copied()
                .zip(roots)
                .map(|(sandbox_id, storage_root)| SandboxForkSpec {
                    storage_root,
                    sandbox_id,
                    envd_access_token: None,
                    extra_drives: Vec::new(),
                    replace_drive_ids: Vec::new(),
                })
                .collect())
        })
    };
    let mut children = sandbox
        .fork(specs)
        .await
        .map_err(|err| anyhow::anyhow!("fork failed: {err}"))?;
    assert_eq!(children.len(), 2);
    let mut child_a = children.remove(0)?;
    let mut child_b = children.remove(0)?;
    assert_eq!(run_ok_dyn(&*child_a, "cat /mnt/ram").await?, "ram-marker");
    assert_eq!(
        run_ok_dyn(&*child_b, "cat /root/disk").await?,
        "disk-marker"
    );
    run_ok_dyn(&*child_a, "printf 'child-a' > /mnt/ram").await?;
    assert_eq!(run_ok_dyn(&*child_b, "cat /mnt/ram").await?, "ram-marker");
    assert_eq!(run_ok(&sandbox, "cat /mnt/ram").await?, "ram-marker");
    child_a.stop().await?;
    child_b.stop().await?;

    // 3. Pause -> stop -> decode persisted paused state -> resume in a fresh instance.
    let paused = sandbox
        .pause()
        .await
        .map_err(|err| anyhow::anyhow!("pause failed: {err}"))?;
    let encoded = paused.encode()?;
    sandbox.stop().await?;

    // Route the paused resume through SandboxFactory to cover its backend
    // dispatch for lingcore states.
    let factory = agentenv::sandbox::SandboxFactory::new();
    let decoded = factory.decode_paused_state(encoded)?;
    assert!(decoded.downcast_ref::<LingcorePausedState>().is_some());
    let mut resumed = factory.build_from_paused_state(id, decoded.as_ref(), None, root.path())?;
    resumed.start().await?;
    assert_eq!(
        run_ok_dyn(&*resumed, "cat /mnt/after").await?,
        "after-snapshot"
    );
    assert_eq!(
        run_ok_dyn(&*resumed, "cat /root/disk").await?,
        "disk-marker"
    );
    resumed.stop().await?;

    // 4. Restore the earlier snapshot in a new sandbox: `after-snapshot` must not exist.
    let restore_root = TempDir::new()?;
    let record = snapshot_record_for_test(snapshot);
    let restore_id = SandboxId::new();
    let restore_launch = SandboxLaunchConfig {
        sandbox_id: restore_id,
        snapshot_id: record.id.to_string(),
        ..Default::default()
    };
    let mut restored =
        LingcoreSandbox::from_snapshot(&record, &restore_launch, Some(restore_root.path()))?;
    restored.start().await?;
    assert_eq!(run_ok(&restored, "cat /mnt/ram").await?, "ram-marker");
    assert_eq!(run_ok(&restored, "cat /root/disk").await?, "disk-marker");
    run_ok(&restored, "test ! -e /mnt/after").await?;
    restored.stop().await?;
    Ok(())
}

async fn run_ok_dyn(sandbox: &dyn SandboxBackend, script: &str) -> Result<String> {
    let executor = sandbox.process_executor()?;
    let output = executor.run_command("sh", &["-lc", script]).await?;
    if output.exit_code != 0 {
        bail!(
            "command '{script}' failed ({}): {}",
            output.exit_code,
            output.stderr
        );
    }
    Ok(output.stdout.trim().to_string())
}

fn snapshot_record_for_test(
    handle: Arc<SnapshotHandle>,
) -> agentenv::snapshot::SnapshotRecord<Arc<SnapshotHandle>> {
    let mut record =
        agentenv::snapshot::SnapshotRecord::mock_ready(Default::default()).with_manifest(handle);
    record.config.resources.cpu_count = 1;
    record.config.resources.memory_mib = 512;
    record.config.runtime_versions.tools_drive_version =
        agentenv::cfg::ConfigManager::global_config()
            .resolved_tools_version()
            .to_string();
    record
}
