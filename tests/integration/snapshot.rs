use agentenv::snapshot::mock::{snapshot_config_for_test, wait_for_startup_recording};
use agentenv::snapshot::SnapshotPlacement;
use std::collections::HashMap;
use std::time::{SystemTime, UNIX_EPOCH};

use agentenv::cfg::ConfigManager;
use agentenv::sandbox::{FirecrackerSandbox, SandboxBackend, SandboxExecutor, SandboxLaunchConfig};
use agentenv::snapshot::{
    SnapshotAlias, SnapshotId, SnapshotRecord, SnapshotRuntimeVersions, SnapshotSource,
};
use agentenv::template::TemplateBuildSpec;
use agentenv::types::{SandboxId, SandboxResources};
use anyhow::{anyhow, bail, Context, Result};
use tempfile::tempdir;

use crate::common;

fn sample_runtime_versions() -> SnapshotRuntimeVersions {
    SnapshotRuntimeVersions {
        kernel_version: "kernel".to_string(),
        vmm_version: "fc".to_string(),
        envd_version: "envd".to_string(),
        tools_drive_version: ConfigManager::global_config()
            .resolved_tools_version()
            .to_string(),
        tools_drive_source: None,
    }
}

async fn write_guest_file(sandbox: &FirecrackerSandbox, path: &str, contents: &str) -> Result<()> {
    let escaped_path = path.replace('\'', "'\\''");
    let escaped_contents = contents.replace('\'', "'\\''");
    let command = format!(
        "mkdir -p \"$(dirname '{escaped_path}')\" && printf '%s' '{escaped_contents}' > '{escaped_path}'"
    );
    let output = sandbox.run_command("sh", &["-lc", &command]).await?;
    if output.exit_code != 0 {
        bail!("write guest file {path} failed: {}", output.stderr);
    }
    Ok(())
}

async fn assert_guest_file(
    sandbox: &FirecrackerSandbox,
    path: &str,
    expected_contents: &str,
) -> Result<()> {
    let output = sandbox.run_command("cat", &[path]).await?;
    if output.exit_code != 0 {
        bail!(
            "read guest file {path} failed (exit {}): {}",
            output.exit_code,
            output.stderr
        );
    }
    assert_eq!(
        output.stdout, expected_contents,
        "guest file {path} contents changed"
    );
    Ok(())
}

async fn assert_guest_path_absent(sandbox: &FirecrackerSandbox, path: &str) -> Result<()> {
    let output = sandbox.run_command("test", &["!", "-e", path]).await?;
    assert_eq!(
        output.exit_code, 0,
        "guest path {path} unexpectedly exists: {}",
        output.stderr
    );
    Ok(())
}

async fn publish_captured_snapshot_for_test(
    snapshot_manager: &agentenv::snapshot::SnapshotManager,
    alias: &str,
    source_sandbox_id: SandboxId,
    captured_snapshot: std::sync::Arc<agentenv::snapshot::SnapshotHandle>,
) -> Result<SnapshotRecord> {
    Ok(snapshot_manager
        .publish_snapshot(
            agentenv::types::DEFAULT_TEAM_ID,
            captured_snapshot,
            agentenv::snapshot::SnapshotPlacement::Distributed,
            Some(SnapshotAlias::parse(alias)?),
            agentenv::snapshot::SnapshotConfig {
                source: SnapshotSource::Sandbox {
                    source_sandbox_id: source_sandbox_id.to_string(),
                    source_sandbox_metadata: None,
                },
                context: agentenv::snapshot::CommandContext::default(),
                startup: None,
                resources: SandboxResources {
                    cpu_count: 1,
                    memory_mib: 128,
                    disk_size_mib: 0,
                },
                runtime_versions: sample_runtime_versions(),
                virtualization_mode: agentenv::cfg::ConfigManager::global_config()
                    .virtualization_mode,
                image_configs: agentenv::types::ImageConfigs::new(),
                volume_snapshots: Vec::new(),
                custom_extension_params: None,
            },
        )
        .await?)
}

struct DeterministicRng {
    state: u64,
}

impl DeterministicRng {
    fn new(seed: u64) -> Self {
        Self { state: seed }
    }

    fn next_u64(&mut self) -> u64 {
        self.state = self
            .state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1);
        self.state
    }

    fn index(&mut self, len: usize) -> usize {
        ((self.next_u64() >> 33) as usize) % len
    }
}

enum ScenarioSandboxRuntime {
    Running(Box<FirecrackerSandbox>),
    Paused(std::sync::Arc<agentenv::snapshot::SnapshotHandle>),
}

struct ScenarioSandbox {
    name: String,
    sandbox_id: SandboxId,
    runtime: ScenarioSandboxRuntime,
    expected_files: HashMap<String, String>,
    captures: usize,
    ever_paused_after_capture: bool,
    captured_snapshot_deleted_after_child_start: bool,
}

struct ScenarioSnapshot {
    alias: String,
    record: SnapshotRecord,
    expected_files: HashMap<String, String>,
    deleted: bool,
    is_template: bool,
    source_sandbox_id: Option<SandboxId>,
    child_starts: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RandomLifecycleOperation {
    WriteMarker,
    CaptureSnapshot,
    StartSandbox,
    PauseSandbox,
    ResumeSandbox,
    DeleteSandbox,
    DeleteSnapshotOrTemplate,
}

#[derive(Default)]
struct LifecycleCoverage {
    repeated_capture_same_sandbox: bool,
    child_started_from_captured_snapshot: bool,
    captured_snapshot_deleted_after_child_start: bool,
    captured_sandbox_paused: bool,
    captured_sandbox_resumed_after_snapshot_delete: bool,
}

async fn assert_expected_files(
    sandbox: &FirecrackerSandbox,
    expected_files: &HashMap<String, String>,
) -> Result<()> {
    for (path, contents) in expected_files {
        assert_guest_file(sandbox, path, contents).await?;
    }
    Ok(())
}

fn running_sandbox_indices(sandboxes: &[ScenarioSandbox]) -> Vec<usize> {
    sandboxes
        .iter()
        .enumerate()
        .filter_map(|(index, sandbox)| match sandbox.runtime {
            ScenarioSandboxRuntime::Running(_) => Some(index),
            ScenarioSandboxRuntime::Paused(_) => None,
        })
        .collect()
}

fn paused_sandbox_indices(sandboxes: &[ScenarioSandbox]) -> Vec<usize> {
    sandboxes
        .iter()
        .enumerate()
        .filter_map(|(index, sandbox)| match sandbox.runtime {
            ScenarioSandboxRuntime::Paused(_) => Some(index),
            ScenarioSandboxRuntime::Running(_) => None,
        })
        .collect()
}

fn live_snapshot_indices(snapshots: &[ScenarioSnapshot]) -> Vec<usize> {
    snapshots
        .iter()
        .enumerate()
        .filter_map(|(index, snapshot)| (!snapshot.deleted).then_some(index))
        .collect()
}

fn push_weighted(
    operations: &mut Vec<RandomLifecycleOperation>,
    operation: RandomLifecycleOperation,
    weight: usize,
) {
    operations.extend(std::iter::repeat_n(operation, weight));
}

#[tokio::test]
async fn built_and_derived_snapshot_can_be_launched() -> Result<()> {
    common::setup().await;
    let store = tempdir()?;
    let (builder, snapshot_manager, _) = common::snapshot_test_parts(store.path()).await;
    let base_alias = unique_alias_for_test("snapshot_showcase");
    let derived_alias = unique_alias_for_test("snapshot_showcase_derived");

    let build_spec = common::default_rootfs_template_build_spec()
        .alias(base_alias.clone())
        .resources(1, 128)
        .run("mkdir -p /workspace")
        .workdir("/workspace")
        .env("TEMPLATE_MARK", "snapshot-ready")
        .run("printf '%s' \"$TEMPLATE_MARK\" > env.txt && pwd > cwd.txt")
        .run("echo base > base.txt");
    let base_snapshot = builder
        .build_and_publish(
            &snapshot_manager,
            agentenv::types::DEFAULT_TEAM_ID,
            build_spec,
        )
        .await?;

    let loaded_base = snapshot_manager
        .get(agentenv::types::Scope::DEFAULT_TEAM, &base_alias)
        .await?
        .ok_or_else(|| anyhow!("snapshot should exist"))?;
    assert_eq!(loaded_base.id.to_string(), base_snapshot.id.to_string());

    let runnable = snapshot_manager
        .resolve_runnable(loaded_base.clone())
        .await?;
    let derived_id = SnapshotId::generate();
    builder
        .build_from_snapshot_and_publish(
            &snapshot_manager,
            agentenv::types::DEFAULT_TEAM_ID,
            TemplateBuildSpec::new()
                .alias(derived_alias.clone())
                .resources(1, 128)
                .run("echo rebuilt > rebuilt.txt"),
            derived_id.clone(),
            &runnable,
        )
        .await?;

    let derived = snapshot_manager
        .get(agentenv::types::Scope::DEFAULT_TEAM, &derived_alias)
        .await?
        .ok_or_else(|| anyhow!("derived snapshot should exist"))?;
    assert_eq!(derived.id, derived_id);
    assert_eq!(
        derived.alias.as_ref().map(ToString::to_string),
        Some(derived_alias.clone())
    );

    let runnable = snapshot_manager.resolve_runnable(derived.clone()).await?;
    // A successful resolve must survive deletion before Firecracker opens VM state.
    snapshot_manager
        .delete(agentenv::types::Scope::DEFAULT_TEAM, &derived_alias)
        .await?;
    assert!(snapshot_manager
        .get(agentenv::types::Scope::DEFAULT_TEAM, &derived_alias)
        .await?
        .is_none());
    assert!(snapshot_manager
        .get(
            agentenv::types::Scope::DEFAULT_TEAM,
            &derived_id.to_string()
        )
        .await?
        .is_none());
    let mut sandbox =
        FirecrackerSandbox::from_snapshot(&runnable, &SandboxLaunchConfig::default(), None)?;
    sandbox.start().await?;
    let version_out = sandbox
        .run_command("sh", &["-lc", "envd --version 2>&1 || envd -version 2>&1"])
        .await?;
    assert_eq!(version_out.exit_code, 0);
    assert!(version_out
        .stdout
        .contains(&derived.config.runtime_versions.envd_version));
    let env_out = sandbox.run_command("cat", &["/workspace/env.txt"]).await?;
    assert_eq!(env_out.exit_code, 0);
    assert_eq!(env_out.stdout.trim(), "snapshot-ready");

    let cwd_out = sandbox.run_command("cat", &["/workspace/cwd.txt"]).await?;
    assert_eq!(cwd_out.exit_code, 0);
    assert_eq!(cwd_out.stdout.trim(), "/workspace");

    let base_out = sandbox.run_command("cat", &["/workspace/base.txt"]).await?;
    assert_eq!(base_out.exit_code, 0);
    assert_eq!(base_out.stdout.trim(), "base");

    let rebuilt_out = sandbox
        .run_command("cat", &["/workspace/rebuilt.txt"])
        .await?;
    assert_eq!(rebuilt_out.exit_code, 0);
    assert_eq!(rebuilt_out.stdout.trim(), "rebuilt");

    sandbox.stop().await?;
    Ok(())
}

#[tokio::test]
async fn persistent_snapshot_lifecycle_preserves_original_pause_resume_state() -> Result<()> {
    common::setup().await;
    let store = tempdir()?;
    let (_, snapshot_manager, _) = common::snapshot_test_parts(store.path()).await;

    let mut sandbox_config = common::default_sandbox_config()?;
    sandbox_config.vcpu_count = 1;
    sandbox_config.mem_size_mib = 128;
    let mut original = FirecrackerSandbox::new(sandbox_config, SandboxId::new(), None)?;
    original.start().await?;
    let source_sandbox_id = SandboxId::new();

    write_guest_file(&original, "/tmp/agentenv-lifecycle/base.txt", "base").await?;
    let first_alias = unique_alias_for_test("lifecycle_first");
    let first_capture = SandboxBackend::snapshot(
        &mut original,
        agentenv::snapshot::SnapshotId::generate(),
        SnapshotPlacement::Distributed,
    )
    .await?;
    assert_guest_file(&original, "/tmp/agentenv-lifecycle/base.txt", "base").await?;
    write_guest_file(
        &original,
        "/tmp/agentenv-lifecycle/after-first.txt",
        "after-first",
    )
    .await?;
    let first_snapshot = publish_captured_snapshot_for_test(
        &snapshot_manager,
        &first_alias,
        source_sandbox_id,
        first_capture,
    )
    .await?;

    let second_alias = unique_alias_for_test("lifecycle_second");
    let second_capture = SandboxBackend::snapshot(
        &mut original,
        agentenv::snapshot::SnapshotId::generate(),
        SnapshotPlacement::Distributed,
    )
    .await?;
    assert_guest_file(&original, "/tmp/agentenv-lifecycle/base.txt", "base").await?;
    assert_guest_file(
        &original,
        "/tmp/agentenv-lifecycle/after-first.txt",
        "after-first",
    )
    .await?;
    let second_snapshot = publish_captured_snapshot_for_test(
        &snapshot_manager,
        &second_alias,
        source_sandbox_id,
        second_capture,
    )
    .await?;

    let first_runnable = snapshot_manager
        .resolve_runnable(first_snapshot.clone())
        .await?;
    let second_runnable = snapshot_manager
        .resolve_runnable(second_snapshot.clone())
        .await?;
    let mut children = Vec::new();
    for (index, runnable) in [&first_runnable, &first_runnable, &second_runnable]
        .into_iter()
        .enumerate()
    {
        let launch_config = SandboxLaunchConfig {
            sandbox_id: SandboxId::new(),
            team_id: agentenv::types::DEFAULT_TEAM_ID,
            snapshot_id: runnable.id.to_string(),
            env_vars: None,
            network: None,
            extra_mmds: serde_json::Map::new(),
            extra_drives: Vec::new(),
            extra_drives_in_snapshot: false,
            custom_extension_params: None,
            user_metadata: None,
            envd_access_token: None,
        };
        let mut child = FirecrackerSandbox::from_snapshot(runnable, &launch_config, None)?;
        child.start().await?;
        assert_guest_file(&child, "/tmp/agentenv-lifecycle/base.txt", "base").await?;
        if runnable.id == first_snapshot.id {
            assert_guest_path_absent(&child, "/tmp/agentenv-lifecycle/after-first.txt").await?;
        } else {
            assert_guest_file(
                &child,
                "/tmp/agentenv-lifecycle/after-first.txt",
                "after-first",
            )
            .await?;
        }
        write_guest_file(
            &child,
            &format!("/tmp/agentenv-lifecycle/child-{index}.txt"),
            "child",
        )
        .await?;
        children.push(child);
    }

    let paused_original = original
        .capture_snapshot(
            agentenv::snapshot::SnapshotId::generate(),
            SnapshotPlacement::Distributed,
        )
        .await?;
    original.stop().await?;
    drop(original);

    snapshot_manager
        .delete(agentenv::types::Scope::DEFAULT_TEAM, &first_alias)
        .await?;
    snapshot_manager
        .delete(agentenv::types::Scope::DEFAULT_TEAM, &second_alias)
        .await?;
    for child in &mut children {
        child.stop().await?;
    }
    drop(children);
    drop(first_runnable);
    drop(second_runnable);
    drop(first_snapshot);
    drop(second_snapshot);

    let mut resumed_original = FirecrackerSandbox::from_snapshot_files(
        std::sync::Arc::clone(&paused_original),
        agentenv::sandbox::FirecrackerCommonConfig::from_global_config()
            .expect("snapshot launch config"),
        SandboxId::new(),
        None,
    )?;
    resumed_original.start().await?;
    assert_guest_file(
        &resumed_original,
        "/tmp/agentenv-lifecycle/base.txt",
        "base",
    )
    .await?;
    assert_guest_file(
        &resumed_original,
        "/tmp/agentenv-lifecycle/after-first.txt",
        "after-first",
    )
    .await?;
    resumed_original.stop().await?;
    wait_for_startup_recording(paused_original).await
}

#[tokio::test]
async fn local_snapshot_child_survives_source_deletion_and_temporal_resume() -> Result<()> {
    common::setup().await;
    let store = tempdir()?;
    let (_server, snapshot_manager) =
        agentenv::snapshot::mock::test_snapshot_manager(store.path()).await;
    let snapshot_manager = snapshot_manager.with_node_id("node-a");

    let mut source =
        FirecrackerSandbox::new(common::default_sandbox_config()?, SandboxId::new(), None)?;
    source.start().await?;
    write_guest_file(&source, "/tmp/local-child-marker.txt", "local-child").await?;

    let captured = SandboxBackend::snapshot(
        &mut source,
        agentenv::snapshot::SnapshotId::generate(),
        SnapshotPlacement::Local,
    )
    .await?;
    let mut config = snapshot_config_for_test(SnapshotSource::Sandbox {
        source_sandbox_id: SandboxId::new().to_string(),
        source_sandbox_metadata: None,
    });
    config.resources = SandboxResources {
        cpu_count: 1,
        memory_mib: 128,
        disk_size_mib: 0,
    };
    let local = snapshot_manager
        .publish_snapshot(
            agentenv::types::DEFAULT_TEAM_ID,
            captured,
            SnapshotPlacement::Local,
            None,
            config,
        )
        .await?;
    source.stop().await?;
    drop(source);

    let runnable = snapshot_manager.resolve_runnable(local.clone()).await?;
    let local_root = runnable
        .manifest
        .runtime_manifest()
        .vm_state_path
        .parent()
        .context("Local snapshot root")?
        .to_path_buf();
    let launch_config = SandboxLaunchConfig {
        sandbox_id: SandboxId::new(),
        snapshot_id: local.id.to_string(),
        ..SandboxLaunchConfig::default()
    };
    let child_root = tempdir()?;
    let mut child =
        FirecrackerSandbox::from_snapshot(&runnable, &launch_config, Some(child_root.path()))?;
    drop(runnable);
    // The child retains the Local artifact lease, so deleting the canonical
    // record must not reclaim the bytes it is about to start from.
    snapshot_manager
        .delete(agentenv::types::Scope::DEFAULT_TEAM, local.id.to_string())
        .await?;
    child.start().await?;
    assert_guest_file(&child, "/tmp/local-child-marker.txt", "local-child").await?;

    let checkpoint = child
        .capture_snapshot(
            agentenv::snapshot::SnapshotId::generate(),
            SnapshotPlacement::Local,
        )
        .await?;
    child.resume().await?;

    let paused = SandboxBackend::pause(&mut child).await?;
    child.stop().await?;
    let encoded = paused.encode()?;
    drop(paused);
    drop(child);
    // Reclamation is asynchronous; remove the source now so neither restore
    // can accidentally pass by reading files awaiting background cleanup.
    match std::fs::remove_dir_all(&local_root) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        result => result?,
    }

    let mut forked = FirecrackerSandbox::from_snapshot_files(
        std::sync::Arc::clone(&checkpoint),
        agentenv::sandbox::FirecrackerCommonConfig::from_global_config()
            .expect("snapshot launch config"),
        SandboxId::new(),
        None,
    )?;
    forked.start().await?;
    assert_guest_file(&forked, "/tmp/local-child-marker.txt", "local-child").await?;
    forked.stop().await?;
    drop(forked);
    drop(checkpoint);

    let decoded = agentenv::sandbox::FirecrackerPausedState::decode(encoded)?;
    let mut resumed = FirecrackerSandbox::from_paused_state(
        &decoded,
        launch_config.sandbox_id,
        None,
        child_root.path(),
    )?;
    resumed.start().await?;
    assert_guest_file(&resumed, "/tmp/local-child-marker.txt", "local-child").await?;
    resumed.stop().await?;
    Ok(())
}

#[tokio::test]
async fn promoted_snapshot_launches_on_another_owner_and_preserves_local_child() -> Result<()> {
    common::setup().await;
    let store = tempdir()?;
    let (_server, manager) = agentenv::snapshot::mock::test_snapshot_manager(store.path()).await;
    let manager = manager.with_node_id("node-a");
    let source_id = SandboxId::new();
    let mut source = FirecrackerSandbox::new(common::default_sandbox_config()?, source_id, None)?;
    source.start().await?;
    write_guest_file(&source, "/tmp/promoted.txt", "promoted").await?;
    let captured = SandboxBackend::snapshot(
        &mut source,
        agentenv::snapshot::SnapshotId::generate(),
        SnapshotPlacement::Local,
    )
    .await?;
    let mut config = snapshot_config_for_test(SnapshotSource::Sandbox {
        source_sandbox_id: source_id.to_string(),
        source_sandbox_metadata: None,
    });
    config.resources = SandboxResources {
        cpu_count: 1,
        memory_mib: 128,
        disk_size_mib: 0,
    };
    let record = manager
        .publish_snapshot(
            agentenv::types::DEFAULT_TEAM_ID,
            captured,
            SnapshotPlacement::Local,
            None,
            config,
        )
        .await?;
    let runnable = manager.resolve_runnable(record.clone()).await?;
    let launch = SandboxLaunchConfig {
        sandbox_id: SandboxId::new(),
        snapshot_id: record.id.to_string(),
        ..SandboxLaunchConfig::default()
    };
    let mut local_child = FirecrackerSandbox::from_snapshot(&runnable, &launch, None)?;
    drop(runnable);

    let promoted = manager
        .promote(agentenv::types::Scope::DEFAULT_TEAM, &record.id.to_string())
        .await?
        .context("promoted record")?;
    assert_eq!(promoted.id, record.id);
    source.stop().await?;
    drop(source);
    local_child.start().await?;
    assert_guest_file(&local_child, "/tmp/promoted.txt", "promoted").await?;
    local_child.stop().await?;
    drop(local_child);
    let other_owner_meta = manager.meta().clone();
    drop(manager);

    let (other_repo, other_resolver) =
        agentenv::snapshot::mock::test_posix_storage(store.path(), store.path().join("node-b"))?;
    let other_owner = agentenv::snapshot::SnapshotManager::from_parts(
        other_owner_meta,
        other_repo,
        other_resolver,
        None,
    )
    .with_node_id("node-b");
    let published = other_owner
        .load_runnable(agentenv::types::Scope::DEFAULT_TEAM, record.id.to_string())
        .await?
        .context("published snapshot")?;
    let mut restored = FirecrackerSandbox::from_snapshot(
        &published,
        &SandboxLaunchConfig {
            sandbox_id: SandboxId::new(),
            ..launch
        },
        None,
    )?;
    restored.start().await?;
    assert_guest_file(&restored, "/tmp/promoted.txt", "promoted").await?;
    restored.stop().await?;
    other_owner
        .delete(agentenv::types::Scope::DEFAULT_TEAM, record.id.to_string())
        .await?;
    Ok(())
}

#[tokio::test]
async fn randomized_snapshot_lifecycle_operations_preserve_artifact_ownership() -> Result<()> {
    common::setup().await;
    let store = tempdir()?;
    let (builder, snapshot_manager, _) = common::snapshot_test_parts(store.path()).await;
    let base_alias = unique_alias_for_test("random_lifecycle_base");
    let seed = 0xa6e5_2026_0505_0283;
    let mut rng = DeterministicRng::new(seed);
    let mut operation_log = Vec::new();

    let base_snapshot = builder
        .build_and_publish(
            &snapshot_manager,
            agentenv::types::DEFAULT_TEAM_ID,
            common::default_rootfs_template_build_spec()
                .alias(base_alias.clone())
                .resources(1, 128)
                .run(
                    "mkdir -p /tmp/agentenv-random && printf base > /tmp/agentenv-random/base.txt",
                ),
        )
        .await?;
    let mut expected_files = HashMap::new();
    expected_files.insert(
        "/tmp/agentenv-random/base.txt".to_string(),
        "base".to_string(),
    );
    let mut snapshots = vec![ScenarioSnapshot {
        alias: base_alias,
        record: base_snapshot,
        expected_files: expected_files.clone(),
        deleted: false,
        is_template: true,
        source_sandbox_id: None,
        child_starts: 0,
    }];
    let mut sandboxes = Vec::new();
    let mut coverage = LifecycleCoverage::default();
    operation_log.push(format!("seed={seed:#x}"));

    let step_count = 75;
    for step in 0..step_count {
        let mut operations = Vec::new();
        if !running_sandbox_indices(&sandboxes).is_empty() {
            push_weighted(&mut operations, RandomLifecycleOperation::WriteMarker, 3);
            push_weighted(
                &mut operations,
                RandomLifecycleOperation::CaptureSnapshot,
                8,
            );
            push_weighted(&mut operations, RandomLifecycleOperation::PauseSandbox, 5);
            push_weighted(&mut operations, RandomLifecycleOperation::DeleteSandbox, 1);
        }
        if !paused_sandbox_indices(&sandboxes).is_empty() {
            push_weighted(&mut operations, RandomLifecycleOperation::ResumeSandbox, 6);
            push_weighted(&mut operations, RandomLifecycleOperation::DeleteSandbox, 1);
        }
        if !live_snapshot_indices(&snapshots).is_empty() {
            push_weighted(&mut operations, RandomLifecycleOperation::StartSandbox, 8);
            if snapshots
                .iter()
                .filter(|snapshot| !snapshot.deleted)
                .count()
                > 1
            {
                push_weighted(
                    &mut operations,
                    RandomLifecycleOperation::DeleteSnapshotOrTemplate,
                    4,
                );
            }
        }
        let operation = operations[rng.index(operations.len())];
        operation_log.push(format!("step {step}: selected {operation:?}"));

        let step_result: Result<()> = async {
            match operation {
                RandomLifecycleOperation::WriteMarker => {
                    let candidates = running_sandbox_indices(&sandboxes);
                    let sandbox_index = candidates[rng.index(candidates.len())];
                    let sandbox_name = sandboxes[sandbox_index].name.clone();
                    let scenario = &mut sandboxes[sandbox_index];
                    let ScenarioSandboxRuntime::Running(sandbox) = &scenario.runtime else {
                        unreachable!("candidate must be running");
                    };
                    let path = format!("/tmp/agentenv-random/{sandbox_name}-step-{step}.txt");
                    let contents = format!("{sandbox_name}-step-{step}");
                    write_guest_file(sandbox, &path, &contents).await?;
                    scenario.expected_files.insert(path, contents);
                    assert_expected_files(sandbox, &scenario.expected_files).await?;
                    operation_log.push(format!(
                        "step {step}: completed write marker in {sandbox_name}"
                    ));
                    Ok(())
                }
                RandomLifecycleOperation::CaptureSnapshot => {
                    let candidates = running_sandbox_indices(&sandboxes);
                    let sandbox_index = candidates[rng.index(candidates.len())];
                    let alias = unique_alias_for_test(&format!("random_lifecycle_capture_{step}"));
                    let sandbox_name = sandboxes[sandbox_index].name.clone();
                    let source_sandbox_id = sandboxes[sandbox_index].sandbox_id;
                    let expected_files_at_capture = sandboxes[sandbox_index].expected_files.clone();
                    let ScenarioSandboxRuntime::Running(sandbox) =
                        &mut sandboxes[sandbox_index].runtime
                    else {
                        unreachable!("candidate must be running");
                    };
                    let captured = SandboxBackend::snapshot(
                        sandbox.as_mut(),
                        agentenv::snapshot::SnapshotId::generate(),
                        SnapshotPlacement::Distributed,
                    )
                    .await?;
                    assert_expected_files(sandbox, &expected_files_at_capture).await?;
                    let record = publish_captured_snapshot_for_test(
                        &snapshot_manager,
                        &alias,
                        source_sandbox_id,
                        captured,
                    )
                    .await?;
                    sandboxes[sandbox_index].captures += 1;
                    if sandboxes[sandbox_index].captures >= 2 {
                        coverage.repeated_capture_same_sandbox = true;
                    }
                    snapshots.push(ScenarioSnapshot {
                        alias,
                        record,
                        expected_files: expected_files_at_capture,
                        deleted: false,
                        is_template: false,
                        source_sandbox_id: Some(source_sandbox_id),
                        child_starts: 0,
                    });
                    operation_log.push(format!("step {step}: completed capture {sandbox_name}"));
                    Ok(())
                }
                RandomLifecycleOperation::StartSandbox => {
                    let candidates = live_snapshot_indices(&snapshots);
                    let snapshot_index = candidates[rng.index(candidates.len())];
                    let runnable = snapshot_manager
                        .resolve_runnable(snapshots[snapshot_index].record.clone())
                        .await?;
                    let sandbox_id = SandboxId::new();
                    let launch_config = SandboxLaunchConfig {
                        sandbox_id,
                        team_id: agentenv::types::DEFAULT_TEAM_ID,
                        snapshot_id: runnable.id.to_string(),
                        env_vars: None,
                        network: None,
                        extra_mmds: serde_json::Map::new(),
                        extra_drives: Vec::new(),
                        extra_drives_in_snapshot: false,
                        custom_extension_params: None,
                        user_metadata: None,
                        envd_access_token: None,
                    };
                    let mut sandbox =
                        FirecrackerSandbox::from_snapshot(&runnable, &launch_config, None)?;
                    sandbox.start().await?;
                    assert_expected_files(&sandbox, &snapshots[snapshot_index].expected_files)
                        .await?;
                    snapshots[snapshot_index].child_starts += 1;
                    if !snapshots[snapshot_index].is_template {
                        coverage.child_started_from_captured_snapshot = true;
                    }
                    let name = format!("sandbox-{step}");
                    sandboxes.push(ScenarioSandbox {
                        name: name.clone(),
                        sandbox_id,
                        runtime: ScenarioSandboxRuntime::Running(Box::new(sandbox)),
                        expected_files: snapshots[snapshot_index].expected_files.clone(),
                        captures: 0,
                        ever_paused_after_capture: false,
                        captured_snapshot_deleted_after_child_start: false,
                    });
                    operation_log.push(format!(
                        "step {step}: completed start {name} from snapshot {snapshot_index}"
                    ));
                    Ok(())
                }
                RandomLifecycleOperation::PauseSandbox => {
                    let candidates = running_sandbox_indices(&sandboxes);
                    let sandbox_index = candidates[rng.index(candidates.len())];
                    let mut scenario = sandboxes.swap_remove(sandbox_index);
                    let ScenarioSandboxRuntime::Running(mut sandbox) = scenario.runtime else {
                        unreachable!("candidate must be running");
                    };
                    let paused = sandbox
                        .capture_snapshot(
                            agentenv::snapshot::SnapshotId::generate(),
                            SnapshotPlacement::Distributed,
                        )
                        .await?;
                    sandbox.stop().await?;
                    wait_for_startup_recording(&paused).await?;
                    if scenario.captures > 0 {
                        scenario.ever_paused_after_capture = true;
                        coverage.captured_sandbox_paused = true;
                    }
                    let name = scenario.name.clone();
                    scenario.runtime = ScenarioSandboxRuntime::Paused(paused);
                    sandboxes.push(scenario);
                    operation_log.push(format!("step {step}: completed pause {name}"));
                    Ok(())
                }
                RandomLifecycleOperation::ResumeSandbox => {
                    let candidates = paused_sandbox_indices(&sandboxes);
                    let sandbox_index = candidates[rng.index(candidates.len())];
                    let mut scenario = sandboxes.swap_remove(sandbox_index);
                    let ScenarioSandboxRuntime::Paused(paused) = scenario.runtime else {
                        unreachable!("candidate must be paused");
                    };
                    let mut sandbox = FirecrackerSandbox::from_snapshot_files(
                        paused,
                        agentenv::sandbox::FirecrackerCommonConfig::from_global_config()?,
                        SandboxId::new(),
                        None,
                    )?;
                    sandbox.start().await?;
                    assert_expected_files(&sandbox, &scenario.expected_files).await?;
                    if scenario.ever_paused_after_capture
                        && scenario.captured_snapshot_deleted_after_child_start
                    {
                        coverage.captured_sandbox_resumed_after_snapshot_delete = true;
                    }
                    let name = scenario.name.clone();
                    scenario.runtime = ScenarioSandboxRuntime::Running(Box::new(sandbox));
                    sandboxes.push(scenario);
                    operation_log.push(format!("step {step}: completed resume {name}"));
                    Ok(())
                }
                RandomLifecycleOperation::DeleteSandbox => {
                    // Deleting a sandbox is valid from either running or paused state,
                    // so choose from the full tracked sandbox set.
                    let sandbox_index = rng.index(sandboxes.len());
                    let scenario = sandboxes.swap_remove(sandbox_index);
                    let name = scenario.name;
                    match scenario.runtime {
                        ScenarioSandboxRuntime::Running(mut sandbox) => sandbox.stop().await?,
                        ScenarioSandboxRuntime::Paused(_) => {}
                    }
                    operation_log.push(format!("step {step}: completed delete sandbox {name}"));
                    Ok(())
                }
                RandomLifecycleOperation::DeleteSnapshotOrTemplate => {
                    let candidates = live_snapshot_indices(&snapshots);
                    let snapshot_index = candidates[rng.index(candidates.len())];
                    snapshot_manager
                        .delete(
                            agentenv::types::Scope::DEFAULT_TEAM,
                            &snapshots[snapshot_index].alias,
                        )
                        .await?;
                    if !snapshots[snapshot_index].is_template
                        && snapshots[snapshot_index].child_starts > 0
                    {
                        coverage.captured_snapshot_deleted_after_child_start = true;
                        if let Some(source_sandbox_id) = snapshots[snapshot_index].source_sandbox_id
                        {
                            for sandbox in &mut sandboxes {
                                if sandbox.sandbox_id == source_sandbox_id {
                                    sandbox.captured_snapshot_deleted_after_child_start = true;
                                }
                            }
                        }
                    }
                    snapshots[snapshot_index].deleted = true;
                    operation_log.push(format!(
                        "step {step}: completed delete snapshot {snapshot_index}"
                    ));
                    Ok(())
                }
            }
        }
        .await;

        step_result.with_context(|| {
            format!(
                "random lifecycle operation failed with seed {seed:#x}; steps:\n{}",
                operation_log.join("\n")
            )
        })?;
    }

    for sandbox in sandboxes {
        match sandbox.runtime {
            ScenarioSandboxRuntime::Running(mut sandbox) => {
                sandbox.stop().await.with_context(|| {
                    format!(
                        "random lifecycle cleanup failed with seed {seed:#x}; steps:\n{}",
                        operation_log.join("\n")
                    )
                })?;
            }
            ScenarioSandboxRuntime::Paused(_) => {}
        }
    }
    for snapshot in snapshots {
        if snapshot.deleted {
            continue;
        }
        snapshot_manager
            .delete(agentenv::types::Scope::DEFAULT_TEAM, &snapshot.alias)
            .await
            .with_context(|| {
                format!(
                    "random lifecycle snapshot cleanup failed with seed {seed:#x}; steps:\n{}",
                    operation_log.join("\n")
                )
            })?;
    }

    assert!(
        coverage.repeated_capture_same_sandbox,
        "random lifecycle seed {seed:#x} did not capture the same sandbox twice; steps:\n{}",
        operation_log.join("\n")
    );
    assert!(
        coverage.child_started_from_captured_snapshot,
        "random lifecycle seed {seed:#x} did not start a child from a captured snapshot; steps:\n{}",
        operation_log.join("\n")
    );
    assert!(
        coverage.captured_snapshot_deleted_after_child_start,
        "random lifecycle seed {seed:#x} did not delete a captured snapshot after child start; steps:\n{}",
        operation_log.join("\n")
    );
    assert!(
        coverage.captured_sandbox_paused,
        "random lifecycle seed {seed:#x} did not pause a sandbox after capture; steps:\n{}",
        operation_log.join("\n")
    );
    assert!(
        coverage.captured_sandbox_resumed_after_snapshot_delete,
        "random lifecycle seed {seed:#x} did not resume a captured-then-paused sandbox after snapshot delete; steps:\n{}",
        operation_log.join("\n")
    );

    Ok(())
}

fn unique_alias_for_test(prefix: &str) -> String {
    format!(
        "{prefix}_{:x}{:x}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0)
    )
}
