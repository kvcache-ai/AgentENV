use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};

use anyhow::{anyhow, bail, Context, Result};
use tracing::{debug, info};

use super::build_spec::TemplateBuildStep;
use super::guest;
use super::logs::BuildLogger;
use crate::cfg::ConfigManager;
use crate::sandbox::{
    configured_backend_factory, probe_guest_versions, probe_vmm_version_for, FreshSandboxBuildSpec,
    SandboxBackend, SandboxBackendFactory, SandboxBackendKind, SandboxLaunchConfig,
};
use crate::snapshot::{
    CommandContext, SnapshotAlias, SnapshotHandle, SnapshotId, SnapshotPlacement, SnapshotRecord,
    SnapshotRuntimeVersions, StartupCommand,
};
use crate::types::{ImageConfigs, SandboxId, SandboxResources};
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

pub(super) fn execute(plan: &BuildPlan) -> Result<BuildOutput> {
    match &plan.base {
        BuildBase::Rootfs {
            launch_rootfs_path,
            image_configs,
        } => build_from_rootfs(plan, launch_rootfs_path, image_configs),
        BuildBase::Snapshot { base_snapshot } => build_from_snapshot(plan, base_snapshot),
    }
}

#[tracing::instrument(skip(plan, launch_rootfs_path, image_configs))]
fn build_from_rootfs(
    plan: &BuildPlan,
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
    let build_spec = FreshSandboxBuildSpec {
        backend: SandboxBackendKind::Firecracker,
        layers: None,
        image_config_path: launch_rootfs_path.to_path_buf(),
        context: plan.initial_context.clone(),
        resources: plan.resources,
        extra_drives: Vec::new(),
        extra_boot_args: None,
    };
    let image_configs = image_configs.clone();
    let launch_config = SandboxLaunchConfig::new(sandbox_id, plan.build_snapshot_id.to_string())
        .with_image_configs(&image_configs);
    let cpu_config = Arc::new(RwLock::new(plan.cpu_config_json.clone()));
    let factory = configured_backend_factory(global, Some(cpu_config));

    let tools_drive_version = global.resolved_tools_version().to_string();
    run_in_sandbox(
        plan,
        sandbox_id,
        image_configs,
        tools_drive_version,
        SandboxBackendKind::Firecracker,
        move |runtime_dir| factory.build(build_spec, launch_config, runtime_dir),
    )
}

#[tracing::instrument(skip(plan, base_snapshot), fields(base_snapshot_id = %base_snapshot.id))]
fn build_from_snapshot(
    plan: &BuildPlan,
    base_snapshot: &SnapshotRecord<Arc<SnapshotHandle>>,
) -> Result<BuildOutput> {
    let base_snapshot = base_snapshot.clone();
    let sandbox_id = SandboxId::new();
    let image_configs = base_snapshot.config.image_configs.clone();
    let launch_config = SandboxLaunchConfig::new(sandbox_id, plan.build_snapshot_id.to_string())
        .with_image_configs(&image_configs);
    let tools_drive_version = base_snapshot
        .config
        .runtime_versions
        .tools_drive_version
        .clone();
    let cpu_config = Arc::new(RwLock::new(plan.cpu_config_json.clone()));
    let global = ConfigManager::global_config();
    let factory = configured_backend_factory(global, Some(cpu_config));
    let backend = base_snapshot
        .manifest
        .runtime_manifest()
        .backend
        .parse::<SandboxBackendKind>()
        .map_err(anyhow::Error::msg)?;
    run_in_sandbox(
        plan,
        sandbox_id,
        image_configs,
        tools_drive_version,
        backend,
        move |runtime_dir| factory.build_from_snapshot(&base_snapshot, launch_config, runtime_dir),
    )
}

/// Place template build runtime layers under the selected backend's work root
/// rather than the system temporary directory, which may be a small tmpfs.
fn template_build_work_root(
    global: &crate::cfg::AppConfig,
    backend: SandboxBackendKind,
) -> PathBuf {
    match backend {
        SandboxBackendKind::Firecracker => global.firecracker.work_dir.clone(),
        SandboxBackendKind::Lingcore => global.lingcore.work_dir.clone(),
    }
    .unwrap_or_else(|| global.home_path.clone())
}

fn run_in_sandbox<F>(
    plan: &BuildPlan,
    sandbox_id: SandboxId,
    image_configs: ImageConfigs,
    tools_drive_version: String,
    backend: SandboxBackendKind,
    create_sandbox: F,
) -> Result<BuildOutput>
where
    F: FnOnce(&Path) -> Result<Box<dyn SandboxBackend>> + Send + 'static,
{
    let global = ConfigManager::global_config();
    let vmm_version = probe_vmm_version_for(backend, global);
    let resources = plan.resources;
    let worker_span = tracing::debug_span!("template_build_sandbox", sandbox_id = %sandbox_id);
    let _worker_guard = worker_span.enter();
    let work_root = template_build_work_root(global, backend);
    run_on_worker_runtime(async move {
        std::fs::create_dir_all(&work_root).context("create template build work root")?;
        let runtime_dir =
            tempfile::tempdir_in(&work_root).context("create template build runtime dir")?;
        let mut sandbox = create_sandbox(runtime_dir.path())?;
        let run_result = async {
            debug!(
                cpu_count = resources.cpu_count,
                memory_mib = resources.memory_mib,
                "starting template build sandbox"
            );
            sandbox.start().await?;
            info!("template build sandbox started");

            let executor = sandbox.process_executor()?;
            let build_context = guest::execute_steps(
                &executor,
                &plan.steps,
                plan.initial_context.clone(),
                &plan.logger,
            )
            .await?;
            guest::ensure_default_user(&executor, &build_context).await?;
            let startup =
                guest::prepare_startup(plan.startup.clone(), plan.override_startup, &build_context);
            guest::run_startup_commands(&executor, startup.as_ref(), &plan.logger).await?;
            let runtime_versions =
                probe_guest_versions(&executor, vmm_version, tools_drive_version).await?;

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

    #[test]
    fn template_build_work_root_uses_backend_work_dir() {
        let temp = tempfile::tempdir().unwrap();
        let mut config = crate::cfg::AppConfig {
            home_path: temp.path().to_path_buf(),
            ..Default::default()
        };
        config.firecracker.work_dir = Some(temp.path().join("fc-work"));
        config.lingcore.work_dir = Some(temp.path().join("lc-work"));

        assert_eq!(
            template_build_work_root(&config, SandboxBackendKind::Firecracker),
            temp.path().join("fc-work")
        );
        assert_eq!(
            template_build_work_root(&config, SandboxBackendKind::Lingcore),
            temp.path().join("lc-work")
        );

        config.lingcore.work_dir = None;
        assert_eq!(
            template_build_work_root(&config, SandboxBackendKind::Lingcore),
            temp.path()
        );
    }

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
