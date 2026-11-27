use std::{collections::HashMap, net::SocketAddr, path::PathBuf, sync::Arc, time::Duration};

use anyhow::{ensure, Context, Result};
use sha2::{Digest, Sha256};
use tokio::time::Instant;
use tracing::{info, warn};

use super::{BuildJournal, BuildSession, ImageBuildService, SessionState, StartImageBuildRequest};
use crate::{
    cfg::ConfigManager,
    image::buildkit::{BuildkitHistory, BUILDKIT_PORT},
    orchestrator::{
        CreateSandboxRequest, ProxyLookupResult, SandboxLaunchSource, SandboxTimeoutAction,
    },
    repository::RepositoryError,
    sandbox::{normalize_mount_path, Executor, ExtraDrive, ProcessOpts, SandboxNetworkPolicy},
    snapshot::{CommandContext, SnapshotHandle, SnapshotId, SnapshotRecord},
    template::{logs::BuildLogger, TemplateBuildSpec},
    types::{ImageConfigs, SandboxId},
    volume::{VolumeMode, VolumeStatus},
};

const BUILDER_READY: &str =
    "command -v buildkitd && command -v buildctl && mkdir -p /var/lib/buildkit /run/aenv-buildkit";

impl ImageBuildService {
    /// Apply one solve deadline and cancellation boundary across all startup phases.
    pub(super) async fn wait_for_image_build(
        &self,
        build_id: &SnapshotId,
        request: &StartImageBuildRequest,
        session: &BuildSession,
        entry: &BuildJournal,
        deadline: Instant,
        logger: &BuildLogger,
    ) -> Result<(SocketAddr, String)> {
        let mut cancellation = session.state.subscribe();
        let solve = async {
            let snapshot = self.builder_template().await?;
            let id = build_id.to_string();
            // Finish attaching the cache even if the caller cancels. Cleanup waits
            // on the same lock before deleting the worker or releasing its volumes.
            let cleanup = session.cleanup.clone().lock_owned().await;
            let service = self.clone();
            let request = request.clone();
            let mut entry = entry.clone();
            let (address, executor) = tokio::spawn(async move {
                let _cleanup = cleanup;
                Box::pin(service.prepare_builder(&id, &request, &mut entry, snapshot)).await
            })
            .await??;
            worker_command(&executor, START_BUILDKIT, 90).await?;
            let history = BuildkitHistory::connect(address).await?;
            ensure!(session.ready(address), "build cancelled");
            let digest = history
                .wait_for_image(&build_id.to_string(), logger)
                .await?;
            session
                .publish()
                .map_err(|error| anyhow::anyhow!("{error}"))?;
            Ok((address, digest))
        };
        tokio::select! {
            biased;
            _ = cancellation.wait_for(|state| matches!(state, SessionState::Cancelled)) => {
                anyhow::bail!("build cancelled");
            }
            result = tokio::time::timeout_at(deadline, solve) => {
                result.context("Dockerfile build deadline exceeded")?
            }
        }
    }

    pub(super) async fn builder_template(&self) -> Result<SnapshotRecord<Arc<SnapshotHandle>>> {
        let service = self.clone();
        // A cancelled request must not cancel initialization shared by other builds.
        tokio::spawn(async move {
            service
                .sessions
                .builder_template
                .get_or_try_init(|| Box::pin(service.initialize_builder_template()))
                .await
                .cloned()
        })
        .await?
    }

    async fn initialize_builder_template(&self) -> Result<SnapshotRecord<Arc<SnapshotHandle>>> {
        let config = ConfigManager::global_config();
        let builder = &config.template_build;
        let inputs = serde_json::to_vec(&(
            1,
            &builder.builder_image,
            builder.builder_cpu_count,
            builder.builder_memory_mb,
            BUILDER_READY,
            config.virtualization_mode,
        ))?;
        let alias = format!("builder-{:x}", Sha256::digest(inputs));
        if let Some(snapshot) = self.snapshot_manager.load_runnable_internal(&alias).await? {
            info!(snapshot_id = %snapshot.id, "reusing prepared Dockerfile builder template");
            return Ok(snapshot);
        }

        info!("preparing Dockerfile builder template for the first build");
        let resolved = self
            .image_resolver
            .resolve_unpublished(&builder.builder_image)
            .await?;
        let mut image_configs = ImageConfigs::new();
        if let Some(config) = resolved.raw_config {
            image_configs.add(None::<String>, "/", config);
        }
        let context = CommandContext::from_env_and_workdir(
            resolved.base_context.env_vars,
            Some("/".to_owned()),
        )
        .with_user(Some("root".to_owned()));
        let spec = TemplateBuildSpec::new()
            .internal_builder()
            .alias(&alias)
            .resources(builder.builder_cpu_count, builder.builder_memory_mb)
            .with_startup_shell("/bin/sh")
            .with_resolved_overlaybd_image(resolved.overlaybd_config_path, image_configs)
            .with_base_context(context)
            .ready_cmd(BUILDER_READY);
        let result = self
            .template_builder
            .build_and_publish(self.snapshot_manager.as_ref(), spec)
            .await;
        // Two nodes may prepare the first builder simultaneously. If another
        // node published the alias first, reuse its committed snapshot.
        if let Err(error) = result {
            let error = anyhow::Error::new(error);
            if !error.chain().any(|cause| {
                matches!(
                    cause.downcast_ref::<RepositoryError>(),
                    Some(RepositoryError::AliasConflict { .. })
                )
            }) {
                return Err(error);
            }
        }
        self.snapshot_manager
            .load_runnable_internal(&alias)
            .await?
            .context("prepared builder template is missing")
    }

    async fn mount_build_cache_volume(
        &self,
        volume_id: &str,
        owner: &str,
    ) -> Result<(Vec<ExtraDrive>, HashMap<String, String>)> {
        let mount_path = normalize_mount_path(PathBuf::from("/var/lib/buildkit"))?;
        let limits = self.volume_manager.limits();
        let volume = self.volume_manager.get(volume_id).await?;
        ensure!(
            volume.size_mb <= limits.max_size_mb,
            "volume size exceeds volume.max_size_mb ({})",
            limits.max_size_mb
        );
        self.volume_manager.reserve(&volume.id, owner).await?;
        let drive_result = async {
            let image_config_path = self
                .volume_manager
                .materialize_backing(&volume.id)
                .await?
                .with_context(|| format!("volume {} has no backing image", volume.id))?;
            let virtual_size = volume
                .size_mb
                .checked_mul(1024 * 1024)
                .context("volume size is too large")?;
            let drive = ExtraDrive::try_new_overlaybd_with_mount_path(
                volume.id.clone(),
                image_config_path,
                volume.mode == VolumeMode::ReadOnly,
                mount_path.clone(),
                None::<PathBuf>,
            )?
            .try_with_virtual_size(virtual_size)?;
            let snapshot_output_dir = (volume.mode == VolumeMode::Exclusive)
                .then(|| self.volume_manager.data_dir(&volume.id));
            Ok::<_, anyhow::Error>(drive.with_volume_snapshot_output_dir(snapshot_output_dir))
        }
        .await;
        match drive_result {
            Ok(drive) => Ok((
                vec![drive],
                HashMap::from([(mount_path.to_string_lossy().into_owned(), volume.id)]),
            )),
            Err(error) => {
                if let Err(release_err) = self
                    .volume_manager
                    .replace_owner_for(owner, None, &[volume.id])
                    .await
                {
                    warn!(%owner, error = %release_err, "failed to clean up build cache reservation after mount resolution failed");
                }
                Err(error)
            }
        }
    }

    async fn prepare_builder(
        &self,
        id: &str,
        request: &StartImageBuildRequest,
        entry: &mut BuildJournal,
        snapshot: SnapshotRecord<Arc<SnapshotHandle>>,
    ) -> Result<(SocketAddr, Executor)> {
        let volume = self.fork_build_cache(id, entry).await?;
        let (drives, mounts) = self.mount_build_cache_volume(&volume.id, id).await?;
        let network_policy = SandboxNetworkPolicy {
            allow_public_traffic: false,
            ..Default::default()
        };
        let metadata = Box::pin(self.orchestrator.create_template_builder(
            SandboxId::parse_str(id)?,
            CreateSandboxRequest {
                source: SandboxLaunchSource::Snapshot(Box::new(snapshot)),
                extra_drives: drives,
                extra_drives_in_snapshot: false,
                timeout: Some(Duration::from_secs(
                    u64::from(request.timeout_secs.unwrap_or(3600)) + 3900,
                )),
                timeout_action: SandboxTimeoutAction::Delete,
                paused_retention: None,
                auto_resume: false,
                user_metadata: None,
                env_vars: None,
                network_policy,
                secure: true,
                custom_extension_params: None,
                volume_mounts: mounts,
            },
        ))
        .await?;
        let ProxyLookupResult::Ready(target) =
            self.orchestrator.proxy_lookup_for(&metadata.id).await?
        else {
            anyhow::bail!("builder has no route")
        };
        let executor = Executor::for_endpoint(
            format!(
                "http://{}:{}",
                target.ip,
                ConfigManager::global_config().tools.control_plane_port
            ),
            self.orchestrator.get_envd_access_token(&metadata),
        );
        Ok((SocketAddr::new(target.ip.into(), BUILDKIT_PORT), executor))
    }

    pub(super) async fn release_builder(&self, id: &str, cache: &str) -> Result<bool> {
        let sandbox_id = SandboxId::parse_str(id)?;
        let mut cache_ready = false;
        if let Some(metadata) = self.orchestrator.get_sandbox(&sandbox_id).await? {
            if let ProxyLookupResult::Ready(target) =
                self.orchestrator.proxy_lookup_for(&sandbox_id).await?
            {
                let executor = Executor::for_endpoint(
                    format!(
                        "http://{}:{}",
                        target.ip,
                        ConfigManager::global_config().tools.control_plane_port
                    ),
                    self.orchestrator.get_envd_access_token(&metadata),
                );
                let started = std::time::Instant::now();
                match worker_command(&executor, STOP_BUILDKIT, 40).await {
                    Ok(()) => {
                        cache_ready = true;
                        info!(build_id = %id, elapsed_ms = started.elapsed().as_millis() as u64, "BuildKit daemon stopped");
                    }
                    Err(error) => {
                        warn!(build_id = %id, %error, "BuildKit shutdown failed; keeping the previous cache seed");
                    }
                }
            }
            self.orchestrator.delete_sandbox(sandbox_id).await?;
            cache_ready &= self.volume_manager.get(cache).await?.status == VolumeStatus::Ready;
        }
        self.release_cache_lease(id, cache).await?;
        Ok(cache_ready)
    }
}

async fn worker_command(executor: &Executor, script: &str, seconds: u64) -> Result<()> {
    let timeout = Duration::from_secs(seconds);
    let output = tokio::time::timeout(
        timeout,
        executor.run_command_with_opts(
            "/bin/sh",
            &["-c", script],
            &ProcessOpts::default().with_timeout(timeout),
        ),
    )
    .await
    .context("builder command timed out")??;
    ensure!(
        output.exit_code == 0,
        "builder command failed: {}",
        output.stderr
    );
    Ok(())
}

const START_BUILDKIT: &str = r#"
set -eu
mkdir -p /run/aenv-buildkit
nohup buildkitd --root /var/lib/buildkit --addr tcp://0.0.0.0:1234 \
  --oci-worker=true --containerd-worker=false --oci-worker-net host \
  >/run/aenv-buildkit/log 2>&1 </dev/null &
echo $! >/run/aenv-buildkit/pid
for attempt in $(seq 1 60); do
  if buildctl --addr tcp://127.0.0.1:1234 debug workers >/dev/null 2>&1; then exit 0; fi
  kill -0 $(cat /run/aenv-buildkit/pid) 2>/dev/null || break
  sleep 1
done
cat /run/aenv-buildkit/log >&2
exit 1
"#;

// A zombie may be reaped between checks; a missing status file means stopped.
const STOP_BUILDKIT: &str = r#"
set -eu
running() { grep -s '^State:' "/proc/$1/status" | grep -qv 'Z'; }
if test -f /run/aenv-buildkit/pid; then
  pid=$(cat /run/aenv-buildkit/pid)
  kill -TERM "$pid" 2>/dev/null || true
  for attempt in $(seq 1 300); do
    running "$pid" || break
    sleep 0.1
  done
  if running "$pid"; then exit 1; fi
fi
"#;
