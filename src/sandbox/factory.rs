//! The node's sandbox factory: dispatches each request to its backend.

use std::path::Path;
use std::sync::Arc;

use anyhow::{Context, Result};
use serde::Deserialize;
use serde_json::Value;

use crate::sandbox::backend::{PausedSandboxState, SandboxBackend, SandboxBackendFactory};
use crate::sandbox::{
    EnvdAccessToken, FirecrackerSandboxFactory, FreshSandboxBuildSpec, LingcorePausedState,
    LingcoreSandboxFactory, QemuPausedState, QemuSandboxFactory, SandboxBackendKind,
    SandboxLaunchConfig,
};
use crate::snapshot::{SnapshotHandle, SnapshotRecord};
use crate::types::SandboxId;

/// Field of an encoded paused state naming its backend. Firecracker paused
/// states predate it and carry none.
pub(crate) const PAUSED_STATE_BACKEND_KEY: &str = "backend";

/// Dispatch cold starts, snapshot launches, and paused states to their VMM.
#[derive(Default)]
pub struct SandboxFactory {
    firecracker: FirecrackerSandboxFactory,
    qemu: QemuSandboxFactory,
    lingcore: LingcoreSandboxFactory,
}

impl SandboxFactory {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_firecracker(firecracker: FirecrackerSandboxFactory) -> Self {
        Self {
            firecracker,
            qemu: QemuSandboxFactory,
            lingcore: LingcoreSandboxFactory,
        }
    }

    fn backend(&self, kind: SandboxBackendKind) -> &dyn SandboxBackendFactory {
        match kind {
            SandboxBackendKind::Firecracker => &self.firecracker,
            SandboxBackendKind::Qemu => &self.qemu,
            SandboxBackendKind::Lingcore => &self.lingcore,
        }
    }
}

impl SandboxBackendFactory for SandboxFactory {
    fn build(
        &self,
        build_spec: FreshSandboxBuildSpec,
        launch_config: SandboxLaunchConfig,
        storage_root: &Path,
    ) -> Result<Box<dyn SandboxBackend>> {
        self.backend(build_spec.backend)
            .build(build_spec, launch_config, storage_root)
    }

    fn build_from_snapshot(
        &self,
        snapshot: &SnapshotRecord<Arc<SnapshotHandle>>,
        launch_config: SandboxLaunchConfig,
        storage_root: &Path,
    ) -> Result<Box<dyn SandboxBackend>> {
        let backend = SandboxBackendKind::of_snapshot(snapshot);
        self.backend(backend)
            .build_from_snapshot(snapshot, launch_config, storage_root)
    }

    fn decode_paused_state(&self, state: Value) -> Result<Arc<dyn PausedSandboxState>> {
        let backend = match state.get(PAUSED_STATE_BACKEND_KEY) {
            Some(backend) => {
                SandboxBackendKind::deserialize(backend).context("decode paused state backend")?
            }
            None => SandboxBackendKind::Firecracker,
        };
        self.backend(backend).decode_paused_state(state)
    }

    fn build_from_paused_state(
        &self,
        sandbox_id: SandboxId,
        state: &dyn PausedSandboxState,
        envd_access_token: Option<EnvdAccessToken>,
        storage_root: &Path,
    ) -> Result<Box<dyn SandboxBackend>> {
        let backend = if state.downcast_ref::<LingcorePausedState>().is_some() {
            SandboxBackendKind::Lingcore
        } else if state.downcast_ref::<QemuPausedState>().is_some() {
            SandboxBackendKind::Qemu
        } else {
            SandboxBackendKind::Firecracker
        };
        self.backend(backend).build_from_paused_state(
            sandbox_id,
            state,
            envd_access_token,
            storage_root,
        )
    }
}

/// Keep only the request's kernel arguments that the node allows.
pub(crate) fn filter_extra_boot_args(
    extra_boot_args: Option<&str>,
    allowed_prefixes: &[String],
) -> Option<String> {
    let extra_boot_args = extra_boot_args?.trim();
    if extra_boot_args.is_empty() {
        return None;
    }

    let filtered: Vec<&str> = extra_boot_args
        .split_whitespace()
        .filter(|arg| is_allowed_extra_boot_arg(arg, allowed_prefixes))
        .collect();

    (!filtered.is_empty()).then(|| filtered.join(" "))
}

fn is_allowed_extra_boot_arg(arg: &str, allowed_prefixes: &[String]) -> bool {
    let is_valid_char =
        |ch: char| ch.is_ascii_alphanumeric() || matches!(ch, '_' | '-' | '.' | '/' | '+' | '=');
    if arg.is_empty() || !arg.chars().all(is_valid_char) {
        return false;
    }

    allowed_prefixes
        .iter()
        .filter(|prefix| !prefix.is_empty())
        .any(|prefix| arg.starts_with(prefix))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sandbox::RuntimeArtifactSet;

    #[derive(Debug)]
    struct UnknownPausedState;

    impl PausedSandboxState for UnknownPausedState {
        fn encode(&self) -> Result<Value> {
            Ok(Value::Null)
        }

        fn runtime_artifacts(&self) -> RuntimeArtifactSet {
            RuntimeArtifactSet::empty()
        }
    }

    #[tokio::test]
    async fn builds_dispatch_on_the_requested_backend() {
        let root = tempfile::tempdir().unwrap();
        let factory = SandboxFactory::new();
        factory
            .build(
                FreshSandboxBuildSpec {
                    backend: SandboxBackendKind::Qemu,
                    guest_os: Default::default(),
                    layers: None,
                    image_config_path: root.path().join("image.json"),
                    context: Default::default(),
                    resources: Default::default(),
                    extra_drives: Vec::new(),
                    extra_boot_args: None,
                },
                SandboxLaunchConfig::new(SandboxId::new(), "unknown"),
                root.path(),
            )
            .unwrap();
        // The QEMU factory rejects a Firecracker snapshot.
        let mut snapshot = SnapshotHandle::mock_record();
        let error = factory
            .qemu
            .build_from_snapshot(
                &snapshot,
                SandboxLaunchConfig::new(SandboxId::new(), snapshot.id.to_string()),
                root.path(),
            )
            .err()
            .unwrap();
        assert!(error.to_string().contains("firecracker backend"), "{error}");

        // A QEMU snapshot must also reach that factory through the dispatcher.
        let (_, _, mut manifest) =
            crate::snapshot::mock::write_mock_built_artifacts(root.path()).unwrap();
        manifest.backend = crate::snapshot::QEMU_BACKEND.into();
        manifest.memory.virtual_size = 1 << 30;
        snapshot.manifest = Arc::new(SnapshotHandle::new(snapshot.id.clone(), manifest, ()));
        factory
            .build_from_snapshot(
                &snapshot,
                SandboxLaunchConfig::new(SandboxId::new(), snapshot.id.to_string()),
                root.path(),
            )
            .unwrap();

        // Lingcore paused states round-trip through decode_paused_state() and
        // dispatch to the lingcore backend in build_from_paused_state().
        let app = crate::cfg::AppConfig::default();
        let common = crate::sandbox::LingcoreCommonConfig::from_app_config(&app).unwrap();
        let paused = LingcorePausedState::new(crate::sandbox::LingcoreSnapshotConfig {
            backend: crate::snapshot::LINGCORE_BACKEND.to_string(),
            common,
            vm_state_path: root.path().join("state.json"),
            mem_overlaybd_config: crate::sandbox::OverlaybdConfig {
                layers: None,
                image_config_path: root.path().join("mem.json"),
                read_only: true,
                runtime_upper_mode: overlaybd::config::UpperMode::Sparse,
            },
            mem_virtual_size: 128 << 20,
            memory_startup_pack: None,
        });
        let decoded = factory
            .decode_paused_state(paused.encode().unwrap())
            .unwrap();
        assert!(decoded.downcast_ref::<LingcorePausedState>().is_some());
        factory
            .build_from_paused_state(SandboxId::new(), decoded.as_ref(), None, root.path())
            .unwrap();

        // States that are not QEMU's are Firecracker's.
        let error = factory
            .build_from_paused_state(SandboxId::new(), &UnknownPausedState, None, root.path())
            .err()
            .unwrap();
        assert!(error.to_string().contains("Firecracker"), "{error}");
    }

    #[test]
    fn paused_states_decode_by_their_backend_tag() {
        let factory = SandboxFactory::new();
        let error = |state: Value| {
            format!(
                "{:#}",
                factory
                    .decode_paused_state(state)
                    .expect_err("invalid state")
            )
        };
        // Untagged states predate QEMU and are Firecracker's.
        assert!(error(serde_json::json!({})).contains("Firecracker"));
        assert!(error(serde_json::json!({ PAUSED_STATE_BACKEND_KEY: "qemu" })).contains("QEMU"));
        assert!(
            error(serde_json::json!({ PAUSED_STATE_BACKEND_KEY: "bhyve" }))
                .contains("paused state backend")
        );
    }

    #[test]
    fn filter_extra_boot_args_keeps_only_allowed_prefixes() {
        let prefixes = vec!["agentenv-custom.".to_string(), "agentenv.safe=".to_string()];

        assert_eq!(
            filter_extra_boot_args(
                Some("agentenv-custom.foo=bar debug agentenv.safe=1 root=/dev/vda"),
                &prefixes,
            ),
            Some("agentenv-custom.foo=bar agentenv.safe=1".to_string())
        );
    }

    #[test]
    fn filter_extra_boot_args_drops_when_no_prefix_matches() {
        let prefixes = vec!["agentenv-custom.".to_string()];

        assert_eq!(
            filter_extra_boot_args(Some("debug panic=1"), &prefixes),
            None
        );
        assert_eq!(
            filter_extra_boot_args(Some("agentenv-custom.foo=bar"), &[]),
            None
        );
    }

    #[test]
    fn filter_extra_boot_args_drops_invalid_chars() {
        let prefixes = vec!["agentenv-custom.".to_string()];

        assert_eq!(
            filter_extra_boot_args(
                Some(
                    "agentenv-custom.flag agentenv-custom.bad_char=a:b agentenv-custom.good=azAZ09_-./+= agentenv-custom.base64=YWJjZA==/+",
                ),
                &prefixes,
            ),
            Some(
                "agentenv-custom.flag agentenv-custom.good=azAZ09_-./+= agentenv-custom.base64=YWJjZA==/+"
                    .to_string()
            )
        );
    }
}
