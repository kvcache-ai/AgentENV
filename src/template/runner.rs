use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{anyhow, bail, Context, Result};
use overlaybd::config::UpperMode;
use tracing::{debug, info};

use super::build_spec::TemplateBuildStep;
use super::guest;
use super::logs::BuildLogger;
use crate::cfg::ConfigManager;
use crate::sandbox::{
    FirecrackerSandbox, FirecrackerSandboxConfig, SandboxBackend, SandboxExecutor,
    SandboxLaunchConfig,
};
use crate::snapshot::{
    CommandContext, SnapshotAlias, SnapshotHandle, SnapshotId, SnapshotPlacement, SnapshotRecord,
    SnapshotRuntimeVersions, StartupCommand,
};
use crate::types::{ImageConfigs, SandboxId, SandboxResources, TeamId};
use crate::virtualization::VirtualizationMode;

#[derive(Clone, Debug)]
pub(super) enum BuildBase {
    Rootfs {
        launch_rootfs_path: PathBuf,
        image_configs: ImageConfigs,
    },
    Snapshot {
        base_snapshot: Box<SnapshotRecord<Arc<SnapshotHandle>>>,
    },
}

#[derive(Debug)]
pub(super) struct BuildPlan {
    pub alias: Option<SnapshotAlias>,
    pub virtualization_mode: VirtualizationMode,
    pub logger: BuildLogger,
    pub build_snapshot_id: SnapshotId,
    pub initial_context: CommandContext,
    pub startup: Option<StartupCommand>,
    pub override_startup: bool,
    pub resources: SandboxResources,
    pub steps: Vec<TemplateBuildStep>,
    pub base: BuildBase,
    pub cpu_config_json: Option<String>,
}

pub(super) struct BuildOutput {
    pub runtime_versions: SnapshotRuntimeVersions,
    pub snapshot: Arc<SnapshotHandle>,
    pub build_context: CommandContext,
    pub startup: Option<StartupCommand>,
    pub image_configs: ImageConfigs,
}

impl std::fmt::Debug for BuildOutput {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BuildOutput")
            .field("runtime_versions", &self.runtime_versions)
            .field("snapshot", &self.snapshot)
            .field("startup", &self.startup)
            .finish_non_exhaustive()
    }
}

/// Runs the build in a sandbox that reports `owner` as its team.
pub(super) fn execute(plan: &BuildPlan, owner: TeamId) -> Result<BuildOutput> {
    match &plan.base {
        BuildBase::Rootfs {
            launch_rootfs_path,
            image_configs,
        } => build_from_rootfs(plan, owner, launch_rootfs_path, image_configs),
        BuildBase::Snapshot { base_snapshot } => build_from_snapshot(plan, owner, base_snapshot),
    }
}

#[tracing::instrument(skip(plan, launch_rootfs_path, image_configs))]
fn build_from_rootfs(
    plan: &BuildPlan,
    owner: TeamId,
    launch_rootfs_path: &Path,
    image_configs: &ImageConfigs,
) -> Result<BuildOutput> {
    if !launch_rootfs_path.exists() {
        bail!(
            "snapshot build base is missing: {}",
            launch_rootfs_path.display()
        );
    }

    let sandbox_id = SandboxId::new();
    let global = ConfigManager::global_config();
    let user_image_config = crate::sandbox::OverlaybdConfig {
        layers: None,
        image_config_path: launch_rootfs_path.to_path_buf(),
        read_only: false,
        runtime_upper_mode: UpperMode::LogStructured,
    };
    let mut config =
        FirecrackerSandboxConfig::from_global_config_with_user_image(user_image_config)
            .context("load sandbox config for snapshot build")?;
    config.vcpu_count = plan.resources.cpu_count;
    config.mem_size_mib = plan.resources.memory_mib;
    config.common.cpu_config_json = plan.cpu_config_json.clone();
    config.common.sandbox.env_vars = (!plan.initial_context.env_vars.is_empty())
        .then_some(plan.initial_context.env_vars.clone());
    config.common.sandbox.default_user = plan.initial_context.user.clone();
    config.common.sandbox.default_workdir = Some(plan.initial_context.workdir.clone());
    let image_configs = image_configs.clone();
    let launch_config = SandboxLaunchConfig::new(sandbox_id, plan.build_snapshot_id.to_string())
        .with_team(owner)
        .with_image_configs(&image_configs);
    config = config.apply_launch_config(&launch_config);

    let tools_drive_version = global.resolved_tools_version().to_string();
    run_in_sandbox(
        plan,
        sandbox_id,
        image_configs,
        tools_drive_version,
        move || FirecrackerSandbox::new(config, sandbox_id, None),
    )
}

#[tracing::instrument(skip(plan, base_snapshot), fields(base_snapshot_id = %base_snapshot.id))]
fn build_from_snapshot(
    plan: &BuildPlan,
    owner: TeamId,
    base_snapshot: &SnapshotRecord<Arc<SnapshotHandle>>,
) -> Result<BuildOutput> {
    let base_snapshot = base_snapshot.clone();
    let sandbox_id = SandboxId::new();
    let image_configs = base_snapshot.config.image_configs.clone();
    let launch_config = SandboxLaunchConfig::new(sandbox_id, plan.build_snapshot_id.to_string())
        .with_team(owner)
        .with_image_configs(&image_configs);
    let tools_drive_version = base_snapshot
        .config
        .runtime_versions
        .tools_drive_version
        .clone();
    run_in_sandbox(
        plan,
        sandbox_id,
        image_configs,
        tools_drive_version,
        move || FirecrackerSandbox::from_snapshot(&base_snapshot, &launch_config, None),
    )
}

fn run_in_sandbox<F, S>(
    plan: &BuildPlan,
    sandbox_id: SandboxId,
    image_configs: ImageConfigs,
    tools_drive_version: String,
    create_sandbox: F,
) -> Result<BuildOutput>
where
    F: FnOnce() -> Result<S> + Send + 'static,
    S: SandboxBackend + SandboxExecutor + 'static,
{
    let vmm_binary = ConfigManager::global_config().resolved_firecracker_binary_path();
    let resources = plan.resources;
    let worker_span = tracing::debug_span!("template_build_sandbox", sandbox_id = %sandbox_id);
    let _worker_guard = worker_span.enter();
    run_on_worker_runtime(async move {
        let mut sandbox = create_sandbox()?;
        let run_result = async {
            debug!(
                cpu_count = resources.cpu_count,
                memory_mib = resources.memory_mib,
                "starting template build sandbox"
            );
            sandbox.start().await?;
            info!("template build sandbox started");

            let build_context = guest::execute_steps(
                &sandbox,
                &plan.steps,
                plan.initial_context.clone(),
                &plan.logger,
            )
            .await?;
            guest::ensure_default_user(&sandbox, &build_context).await?;
            let startup =
                guest::prepare_startup(plan.startup.clone(), plan.override_startup, &build_context);
            guest::run_startup_commands(&sandbox, startup.as_ref(), &plan.logger).await?;
            let tools_drive_source = SandboxBackend::runtime_info(&sandbox).tools_drive_source;
            let runtime_versions = crate::sandbox::probe_runtime_versions(
                &sandbox,
                vmm_binary,
                tools_drive_version,
                tools_drive_source,
            )
            .await?;

            info!("capturing template snapshot");
            let snapshot = sandbox
                .snapshot(
                    plan.build_snapshot_id.clone(),
                    SnapshotPlacement::Distributed,
                )
                .await?;
            debug!("template snapshot captured");
            Ok(BuildOutput {
                runtime_versions,
                snapshot,
                build_context,
                startup,
                image_configs,
            })
        }
        .await;

        let stop_result = sandbox.stop().await;
        match (run_result, stop_result) {
            (Ok(result), Ok(())) => Ok(result),
            (Err(run_err), Ok(())) => Err(run_err),
            (Ok(_), Err(stop_err)) => Err(stop_err),
            (Err(run_err), Err(stop_err)) => Err(anyhow!(
                "{}; additionally failed to stop sandbox: {}",
                run_err,
                stop_err
            )),
        }
    })
}

/// Drives a `!Send` template build future on the caller's Tokio runtime when invoked
/// from a blocking worker, preserving background tasks (such as startup-pack recording)
/// beyond the build call without spawning a nested disposable runtime.
fn run_on_worker_runtime<F, T>(future: F) -> Result<T>
where
    F: std::future::Future<Output = Result<T>>,
{
    match tokio::runtime::Handle::try_current() {
        Ok(handle) => handle.block_on(future),
        Err(_) => tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .context("create tokio runtime")?
            .block_on(future),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn worker_runtime_drives_non_send_futures_and_preserves_spawned_tasks() {
        let (done_tx, done_rx) = tokio::sync::oneshot::channel();
        tokio::task::spawn_blocking(move || {
            let local_only = std::rc::Rc::new(42usize);
            run_on_worker_runtime(async move {
                tokio::task::yield_now().await;
                assert_eq!(*local_only, 42);
                tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_millis(40)).await;
                    let _ = done_tx.send("finished");
                });
                Ok(())
            })
        })
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), done_rx)
                .await
                .unwrap()
                .unwrap(),
            "finished"
        );
    }
}
