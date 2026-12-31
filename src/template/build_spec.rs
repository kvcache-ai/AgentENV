use std::path::PathBuf;

use super::errors::{TemplateBuildError, TemplateBuildResult};
use super::logs::BuildLogger;
use crate::snapshot::{CommandContext, SnapshotAlias, StartupCommand};
use crate::types::{ImageConfigs, SandboxResources};

#[derive(Clone, Debug)]
pub(super) struct TemplateBuildStep {
    pub(super) kind: TemplateBuildStepKind,
    /// 1-based client step number when one request step expands into multiple internal steps.
    pub(super) source_step: Option<usize>,
}

#[derive(Clone, Debug)]
pub(super) enum TemplateBuildStepKind {
    Run { cmd: String },
    Env { key: String, value: String },
    Workdir { path: PathBuf },
    User { value: String },
    ExposedPort { port: String },
    Volume { path: String },
    Label { key: String, value: String },
}

#[derive(Clone, Debug)]
pub(super) struct RootfsBase {
    pub(super) image_config_path: PathBuf,
    pub(super) image_configs: ImageConfigs,
}

/// Describes a desired template snapshot build independently from HTTP and control-plane state.
#[derive(Clone, Debug, Default)]
pub struct TemplateBuildSpec {
    pub(super) rootfs_base: Option<RootfsBase>,
    pub(super) steps: Vec<TemplateBuildStep>,
    alias: Option<String>,
    pub(super) resources: Option<SandboxResources>,
    pub(super) max_disk_mib: Option<u64>,
    start_cmd: Option<String>,
    ready_cmd: Option<String>,
    startup_shell: Option<String>,
    pub(super) base_context: Option<CommandContext>,
    pub(super) logger: BuildLogger,
}

impl TemplateBuildSpec {
    pub fn new() -> Self {
        Self::default()
    }

    pub(crate) fn with_logger(mut self, logger: BuildLogger) -> Self {
        self.logger = logger;
        self
    }

    /// Uses local OverlayBD image config as the rootfs base for a fresh build.
    pub fn from_overlaybd_config(self, image_config_path: impl Into<PathBuf>) -> Self {
        self.with_resolved_overlaybd_image(image_config_path, ImageConfigs::new())
    }

    pub(crate) fn with_resolved_overlaybd_image(
        mut self,
        image_config_path: impl Into<PathBuf>,
        image_configs: ImageConfigs,
    ) -> Self {
        self.rootfs_base = Some(RootfsBase {
            image_config_path: image_config_path.into(),
            image_configs,
        });
        self
    }

    pub(crate) fn with_resolved_root_image(
        self,
        image_config_path: impl Into<PathBuf>,
        raw_config: Option<serde_json::Value>,
    ) -> Self {
        let mut image_configs = ImageConfigs::new();
        if let Some(config) = raw_config {
            image_configs.add(None::<String>, "/", config);
        }
        self.with_resolved_overlaybd_image(image_config_path, image_configs)
    }

    fn push_step(mut self, kind: TemplateBuildStepKind) -> Self {
        self.steps.push(TemplateBuildStep {
            kind,
            source_step: None,
        });
        self
    }

    /// Appends steps inside `f` and tags them with the 1-based client `source_step`.
    pub(crate) fn with_source_step<E>(
        self,
        source_step: usize,
        f: impl FnOnce(Self) -> Result<Self, E>,
    ) -> Result<Self, E> {
        let from = self.steps.len();
        let mut spec = f(self)?;
        for step in &mut spec.steps[from..] {
            step.source_step = Some(source_step);
        }
        Ok(spec)
    }

    pub fn run(self, cmd: impl Into<String>) -> Self {
        self.push_step(TemplateBuildStepKind::Run { cmd: cmd.into() })
    }

    pub fn env(self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.push_step(TemplateBuildStepKind::Env {
            key: key.into(),
            value: value.into(),
        })
    }

    pub fn workdir(self, path: impl Into<PathBuf>) -> Self {
        self.push_step(TemplateBuildStepKind::Workdir { path: path.into() })
    }

    pub fn user(self, value: impl Into<String>) -> Self {
        self.push_step(TemplateBuildStepKind::User {
            value: value.into(),
        })
    }

    pub fn exposed_port(self, port: impl Into<String>) -> Self {
        self.push_step(TemplateBuildStepKind::ExposedPort { port: port.into() })
    }

    pub fn volume(self, path: impl Into<String>) -> Self {
        self.push_step(TemplateBuildStepKind::Volume { path: path.into() })
    }

    pub fn label(self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.push_step(TemplateBuildStepKind::Label {
            key: key.into(),
            value: value.into(),
        })
    }

    pub fn alias(mut self, alias: impl Into<String>) -> Self {
        self.alias = Some(alias.into());
        self
    }

    pub fn resources(mut self, cpu_count: u32, memory_mib: u32) -> Self {
        self.resources = Some(SandboxResources {
            cpu_count,
            memory_mib,
            disk_size_mib: 0,
        });
        self
    }

    pub(crate) fn with_max_disk_mib(mut self, max_disk_mib: Option<u64>) -> Self {
        self.max_disk_mib = max_disk_mib;
        self
    }

    pub fn start_cmd(mut self, cmd: impl Into<String>) -> Self {
        let cmd = cmd.into();
        self.start_cmd = (!cmd.trim().is_empty()).then_some(cmd);
        self
    }

    pub fn ready_cmd(mut self, cmd: impl Into<String>) -> Self {
        let cmd = cmd.into();
        self.ready_cmd = (!cmd.trim().is_empty()).then_some(cmd);
        self
    }

    pub(crate) fn with_startup_shell(mut self, shell: &str) -> Self {
        self.startup_shell = Some(shell.to_owned());
        self
    }

    pub(crate) fn with_base_context(mut self, context: CommandContext) -> Self {
        self.base_context = Some(context);
        self
    }

    pub(super) fn parsed_alias(&self) -> TemplateBuildResult<Option<SnapshotAlias>> {
        self.alias
            .as_deref()
            .map(|value| {
                SnapshotAlias::parse(value)
                    .map_err(|error| TemplateBuildError::invalid_input(error.to_string()))
            })
            .transpose()
    }

    pub(super) fn overrides_startup(&self) -> bool {
        self.start_cmd.is_some() || self.ready_cmd.is_some()
    }

    pub(super) fn startup_command(&self) -> Option<StartupCommand> {
        self.overrides_startup().then(|| StartupCommand {
            start_cmd: self.start_cmd.clone().unwrap_or_default(),
            ready_cmd: self.ready_cmd.clone().unwrap_or_default(),
            context: CommandContext::default(),
            shell: self.startup_shell.clone(),
        })
    }
}
