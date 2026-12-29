use std::path::Path;
use std::sync::{Arc, RwLock};

use tracing::info;

use super::build_spec::TemplateBuildSpec;
use super::errors::{TemplateBuildError, TemplateBuildResult};
use super::runner::{self, BuildBase, BuildPlan};
use crate::cfg::ConfigManager;
use crate::snapshot::{
    SnapshotConfig, SnapshotHandle, SnapshotId, SnapshotManager, SnapshotPlacement, SnapshotRecord,
    SnapshotSource,
};
use crate::types::{SandboxResources, TeamId};

/// Bakes template snapshots inside an ephemeral Firecracker VM and publishes them.
#[derive(Clone, Default)]
pub struct TemplateBuilder {
    cpu_config_arc: Option<Arc<RwLock<Option<String>>>>,
}

impl TemplateBuilder {
    pub fn new() -> Self {
        Self {
            cpu_config_arc: None,
        }
    }

    pub fn with_cpu_config(arc: Arc<RwLock<Option<String>>>) -> Self {
        Self {
            cpu_config_arc: Some(arc),
        }
    }

    fn current_cpu_config(&self) -> Option<String> {
        self.cpu_config_arc.as_ref()?.read().unwrap().clone()
    }

    /// Builds a template owned by `owner` and publishes it.
    pub async fn build_and_publish(
        &self,
        snapshot_manager: &SnapshotManager,
        owner: TeamId,
        spec: TemplateBuildSpec,
    ) -> TemplateBuildResult<SnapshotRecord> {
        self.build_and_publish_with_id(snapshot_manager, owner, SnapshotId::generate(), spec)
            .await
    }

    pub async fn build_and_publish_with_id(
        &self,
        snapshot_manager: &SnapshotManager,
        owner: TeamId,
        snapshot_id: SnapshotId,
        spec: TemplateBuildSpec,
    ) -> TemplateBuildResult<SnapshotRecord> {
        let max_disk_mib = spec.max_disk_mib;
        let plan = self.plan_fresh(&spec, snapshot_id)?;
        self.execute_and_publish(
            snapshot_manager,
            owner,
            plan,
            max_disk_mib,
            "build snapshot artifacts from requested base",
        )
        .await
    }

    pub async fn build_from_snapshot_and_publish(
        &self,
        snapshot_manager: &SnapshotManager,
        owner: TeamId,
        spec: TemplateBuildSpec,
        snapshot_id: SnapshotId,
        base_snapshot: &SnapshotRecord<Arc<SnapshotHandle>>,
    ) -> TemplateBuildResult<SnapshotRecord> {
        let max_disk_mib = spec.max_disk_mib;
        let plan = self.plan_from_snapshot(&spec, snapshot_id, base_snapshot)?;
        self.execute_and_publish(
            snapshot_manager,
            owner,
            plan,
            max_disk_mib,
            "build snapshot artifacts from committed snapshot",
        )
        .await
    }

    #[tracing::instrument(
        skip(self, snapshot_manager, owner, plan, max_disk_mib, operation),
        fields(build_id = %plan.build_snapshot_id)
    )]
    async fn execute_and_publish(
        &self,
        snapshot_manager: &SnapshotManager,
        owner: TeamId,
        plan: BuildPlan,
        max_disk_mib: Option<u64>,
        operation: &'static str,
    ) -> TemplateBuildResult<SnapshotRecord> {
        let alias = plan.alias.clone();
        let virtualization_mode = plan.virtualization_mode;
        let mut resources = plan.resources;
        info!("executing template build");
        let span = tracing::Span::current();
        let dispatcher = tracing::dispatcher::get_default(Clone::clone);
        // Run on Tokio's blocking pool so runtime shutdown waits for in-flight
        // build workers to finish `sandbox.stop()`, while `runner` drives its
        // `!Send` sandbox future via `Handle::try_current()`.
        let output = tokio::task::spawn_blocking(move || {
            tracing::dispatcher::with_default(&dispatcher, || {
                let _guard = span.enter();
                runner::execute(&plan, owner)
            })
        })
        .await
        .map_err(|error| {
            TemplateBuildError::Internal(
                anyhow::Error::new(error).context("join template build worker"),
            )
        })?
        .map_err(|error| TemplateBuildError::from_runner(error, operation))?;
        resources.disk_size_mib = output
            .snapshot
            .runtime_manifest()
            .rootfs
            .virtual_size
            .div_ceil(1 << 20)
            .try_into()
            .unwrap_or(u32::MAX);
        if let Some(max_disk) = max_disk_mib.filter(|max| u64::from(resources.disk_size_mib) > *max)
        {
            return Err(TemplateBuildError::invalid_input(format!(
                "diskSizeMB ({}) exceeds the team limit of {max_disk} MiB",
                resources.disk_size_mib
            )));
        }

        info!("publishing template snapshot");
        let record = snapshot_manager
            .publish_snapshot(
                owner,
                Arc::clone(&output.snapshot),
                SnapshotPlacement::Distributed,
                alias,
                SnapshotConfig {
                    source: SnapshotSource::Template,
                    context: output.build_context,
                    startup: output.startup,
                    resources,
                    runtime_versions: output.runtime_versions,
                    virtualization_mode,
                    image_configs: output.image_configs,
                    volume_snapshots: Vec::new(),
                    // Per-sandbox extension parameters are not part of baked template content.
                    custom_extension_params: None,
                },
            )
            .await?;

        info!("template snapshot published");
        Ok(record)
    }

    fn plan_fresh(
        &self,
        spec: &TemplateBuildSpec,
        snapshot_id: SnapshotId,
    ) -> TemplateBuildResult<BuildPlan> {
        let alias = spec.parsed_alias()?;
        let rootfs_base = spec.rootfs_base.as_ref().ok_or_else(|| {
            TemplateBuildError::invalid_input("rootfs base is required for build")
        })?;
        ensure_file_exists(&rootfs_base.image_config_path)?;
        let config = ConfigManager::global_config();
        let resources = spec.resources.unwrap_or(SandboxResources {
            cpu_count: config.machine.vcpu_count,
            memory_mib: config.machine.mem_size_mib,
            disk_size_mib: 0,
        });
        Ok(BuildPlan {
            alias,
            virtualization_mode: config.virtualization_mode,
            logger: spec.logger.clone(),
            build_snapshot_id: snapshot_id,
            initial_context: spec.base_context.clone().unwrap_or_default(),
            startup: spec.startup_command(),
            override_startup: spec.overrides_startup(),
            resources,
            steps: spec.steps.clone(),
            base: BuildBase::Rootfs {
                launch_rootfs_path: rootfs_base.image_config_path.clone(),
                image_configs: rootfs_base.image_configs.clone(),
            },
            cpu_config_json: self.current_cpu_config(),
        })
    }

    fn plan_from_snapshot(
        &self,
        spec: &TemplateBuildSpec,
        snapshot_id: SnapshotId,
        base_snapshot: &SnapshotRecord<Arc<SnapshotHandle>>,
    ) -> TemplateBuildResult<BuildPlan> {
        if snapshot_id == base_snapshot.id {
            return Err(TemplateBuildError::invalid_input(
                "snapshot build target id must differ from the base snapshot id",
            ));
        }
        if spec.rootfs_base.is_some() {
            return Err(TemplateBuildError::invalid_input(
                "snapshot-based build must not override the rootfs base",
            ));
        }
        let node_mode = ConfigManager::global_config().virtualization_mode;
        let base_mode = base_snapshot.config.virtualization_mode;
        if base_mode != node_mode {
            return Err(TemplateBuildError::invalid_input(format!(
                "base snapshot '{}' uses virtualization mode '{base_mode}', but this node runs in mode '{node_mode}'",
                base_snapshot.id
            )));
        }
        let resources = base_snapshot.config.resources;
        if let Some(max_disk) = spec
            .max_disk_mib
            .filter(|max| resources.disk_size_mib > 0 && u64::from(resources.disk_size_mib) > *max)
        {
            return Err(TemplateBuildError::invalid_input(format!(
                "diskSizeMB ({}) exceeds the team limit of {max_disk} MiB",
                resources.disk_size_mib
            )));
        }
        if let Some(requested) = spec.resources {
            if requested.cpu_count != resources.cpu_count
                || requested.memory_mib != resources.memory_mib
            {
                return Err(TemplateBuildError::invalid_input(
                    "snapshot-based build cannot change CPU or memory because it resumes from a committed snapshot",
                ));
            }
        }
        let alias = spec.parsed_alias()?;
        let override_startup = spec.overrides_startup();
        let startup = if override_startup {
            spec.startup_command().map(|mut startup| {
                if startup.shell.is_none() {
                    startup.shell = base_snapshot
                        .config
                        .startup
                        .as_ref()
                        .and_then(|base| base.shell.clone());
                }
                startup
            })
        } else {
            base_snapshot.config.startup.clone()
        };
        Ok(BuildPlan {
            alias,
            virtualization_mode: base_mode,
            logger: spec.logger.clone(),
            build_snapshot_id: snapshot_id,
            initial_context: base_snapshot.config.context.clone(),
            startup,
            override_startup,
            resources,
            steps: spec.steps.clone(),
            base: BuildBase::Snapshot {
                base_snapshot: Box::new(base_snapshot.clone()),
            },
            cpu_config_json: self.current_cpu_config(),
        })
    }
}

fn ensure_file_exists(path: &Path) -> TemplateBuildResult<()> {
    if !path.exists() {
        return Err(TemplateBuildError::invalid_input(format!(
            "OverlayBD image config does not exist: {}",
            path.display()
        )));
    }
    if !path.is_file() {
        return Err(TemplateBuildError::invalid_input(format!(
            "OverlayBD image config is not a regular file: {}",
            path.display()
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::snapshot::{CommandContext, SnapshotAlias, SnapshotManifest, StartupCommand};
    use crate::types::ImageConfigs;
    use crate::virtualization::VirtualizationMode;
    use std::collections::HashMap;
    use std::path::PathBuf;

    #[test]
    fn spec_trims_empty_startup_and_validates_snapshot_base_rules() {
        let empty = TemplateBuildSpec::new().start_cmd("  ").ready_cmd("");
        assert!(!empty.overrides_startup());

        let builder = TemplateBuilder::new();
        let base = SnapshotHandle::mock_record();
        assert!(matches!(
            builder.plan_fresh(&TemplateBuildSpec::new(), SnapshotId::generate()),
            Err(TemplateBuildError::InvalidInput(_))
        ));
        assert!(matches!(
            builder.plan_from_snapshot(&TemplateBuildSpec::new(), base.id.clone(), &base),
            Err(TemplateBuildError::InvalidInput(_))
        ));
        assert!(matches!(
            builder.plan_from_snapshot(
                &TemplateBuildSpec::new().from_overlaybd_config("/tmp/other.json"),
                SnapshotId::generate(),
                &base,
            ),
            Err(TemplateBuildError::InvalidInput(_))
        ));
        assert!(matches!(
            builder.plan_from_snapshot(
                &TemplateBuildSpec::new().resources(2, 256),
                SnapshotId::generate(),
                &base,
            ),
            Err(TemplateBuildError::InvalidInput(_))
        ));

        let other_mode = match ConfigManager::global_config().virtualization_mode {
            VirtualizationMode::Kvm => VirtualizationMode::Pvm,
            VirtualizationMode::Pvm => VirtualizationMode::Kvm,
        };
        let mut wrong_mode = SnapshotRecord::mock_ready(SnapshotManifest::mock());
        wrong_mode.config.virtualization_mode = other_mode;
        let wrong_runnable = SnapshotHandle::record_from_test_manifest(wrong_mode, &[]);
        assert!(matches!(
            builder.plan_from_snapshot(&TemplateBuildSpec::new(), SnapshotId::generate(), &wrong_runnable),
            Err(TemplateBuildError::InvalidInput(msg)) if msg.contains(&other_mode.to_string())
        ));
    }

    #[test]
    fn snapshot_base_inherits_metadata_drives_and_shell_overrides() {
        let mut image_configs = ImageConfigs::new();
        image_configs.add(
            None::<String>,
            "/",
            serde_json::json!({ "Env": ["BASE=1"] }),
        );
        let base_startup = StartupCommand {
            shell: Some("/bin/sh".into()),
            start_cmd: "echo base".into(),
            ready_cmd: "true".into(),
            context: CommandContext::new(HashMap::from([("BASE".into(), "1".into())]), "/base"),
        };
        let record = SnapshotRecord {
            alias: Some(SnapshotAlias::parse("base-alias").unwrap()),
            config: SnapshotConfig {
                context: CommandContext::new(HashMap::from([("K".into(), "V".into())]), "/work"),
                startup: Some(base_startup.clone()),
                image_configs: image_configs.clone(),
                ..SnapshotConfig::mock()
            },
            ..SnapshotRecord::mock_ready(SnapshotManifest::mock())
        };
        let runnable = SnapshotHandle::record_from_test_manifest(
            record,
            &[crate::sandbox::ExtraDrive::Overlaybd {
                drive_id: "data".into(),
                image_config_path: PathBuf::from("/tmp/drive.json"),
                layers: None,
                read_only: true,
                virtual_size: Some(4096),
                mount_path: crate::sandbox::ExtraDrive::default_mount_path("data"),
                sub_path: None,
                snapshot_output_dir: None,
                kind: crate::sandbox::ExtraDriveKind::Physical,
            }],
        );
        let builder = TemplateBuilder::new();

        let inherited = builder
            .plan_from_snapshot(&TemplateBuildSpec::new(), SnapshotId::generate(), &runnable)
            .unwrap();
        assert!(inherited.alias.is_none());
        assert_eq!(inherited.initial_context.workdir, "/work");
        assert_eq!(inherited.startup, Some(base_startup));
        assert!(!inherited.override_startup);
        match inherited.base {
            BuildBase::Snapshot { base_snapshot } => {
                assert_eq!(base_snapshot.config.image_configs, image_configs);
                assert_eq!(
                    base_snapshot
                        .manifest
                        .runtime_manifest()
                        .extra_drives()
                        .len(),
                    1
                );
            }
            BuildBase::Rootfs { .. } => panic!("expected snapshot base"),
        }

        let overridden = builder
            .plan_from_snapshot(
                &TemplateBuildSpec::new().start_cmd("echo derived"),
                SnapshotId::generate(),
                &runnable,
            )
            .unwrap();
        let startup = overridden.startup.unwrap();
        assert_eq!(startup.shell.as_deref(), Some("/bin/sh"));
        assert_eq!(startup.start_cmd, "echo derived");
        assert_eq!(startup.ready_cmd, "");

        let explicit_shell = builder
            .plan_from_snapshot(
                &TemplateBuildSpec::new()
                    .ready_cmd("test -f /ok")
                    .with_startup_shell("/bin/ash"),
                SnapshotId::generate(),
                &runnable,
            )
            .unwrap();
        assert_eq!(
            explicit_shell.startup.unwrap().shell.as_deref(),
            Some("/bin/ash")
        );
    }
}
