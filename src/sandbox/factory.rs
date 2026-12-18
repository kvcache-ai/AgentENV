//! Node-configured sandbox backend selection and snapshot/paused-state routing.

use std::path::Path;
use std::sync::{Arc, RwLock};

use anyhow::{bail, Result};
use serde_json::Value;

use crate::cfg::AppConfig;
use crate::sandbox::{
    EnvdAccessToken, FirecrackerPausedState, FirecrackerSandboxFactory, FreshSandboxBuildSpec,
    LingcorePausedState, LingcoreSandboxFactory, PausedSandboxState, SandboxBackend,
    SandboxBackendFactory, SandboxLaunchConfig, FIRECRACKER_BACKEND, LINGCORE_BACKEND,
};
use crate::snapshot::{SnapshotHandle, SnapshotRecord};
use crate::types::SandboxId;

pub use agentenv_domain::SandboxBackendKind;

/// Returns the node's backend factory. Fresh launches use
/// `FreshSandboxBuildSpec::backend`; restores use the backend that captured
/// the state.
pub fn configured_backend_factory(
    _config: &AppConfig,
    cpu_config: Option<Arc<RwLock<Option<String>>>>,
) -> ConfiguredSandboxFactory {
    let firecracker = match cpu_config {
        Some(cpu) => FirecrackerSandboxFactory::with_cpu_config(cpu),
        None => FirecrackerSandboxFactory::new(),
    };
    ConfiguredSandboxFactory {
        firecracker,
        lingcore: LingcoreSandboxFactory::new(),
    }
}

/// Human-readable VMM version recorded in sandbox runtime metadata.
pub async fn configured_vmm_version(config: &AppConfig, kind: SandboxBackendKind) -> String {
    match kind {
        SandboxBackendKind::Firecracker => config.resolved_firecracker_version().to_string(),
        SandboxBackendKind::Lingcore => probe_vmm_version_for(kind, config)
            .await
            .unwrap_or_else(|_| "unknown".to_string()),
    }
}

pub struct ConfiguredSandboxFactory {
    firecracker: FirecrackerSandboxFactory,
    lingcore: LingcoreSandboxFactory,
}

impl SandboxBackendFactory for ConfiguredSandboxFactory {
    fn build(
        &self,
        build_spec: FreshSandboxBuildSpec,
        launch_config: SandboxLaunchConfig,
        storage_root: &Path,
    ) -> Result<Box<dyn SandboxBackend>> {
        match build_spec.backend {
            SandboxBackendKind::Firecracker => {
                self.firecracker
                    .build(build_spec, launch_config, storage_root)
            }
            SandboxBackendKind::Lingcore => {
                self.lingcore.build(build_spec, launch_config, storage_root)
            }
        }
    }

    fn build_from_snapshot(
        &self,
        snapshot: &SnapshotRecord<Arc<SnapshotHandle>>,
        launch_config: SandboxLaunchConfig,
        storage_root: &Path,
    ) -> Result<Box<dyn SandboxBackend>> {
        match snapshot.manifest.runtime_manifest().backend.as_str() {
            FIRECRACKER_BACKEND => {
                self.firecracker
                    .build_from_snapshot(snapshot, launch_config, storage_root)
            }
            LINGCORE_BACKEND => {
                self.lingcore
                    .build_from_snapshot(snapshot, launch_config, storage_root)
            }
            backend => bail!("snapshot was captured by unsupported backend '{backend}'"),
        }
    }

    fn decode_paused_state(&self, state: Value) -> Result<Arc<dyn PausedSandboxState>> {
        let backend = state
            .as_object()
            .and_then(|object| object.get("backend"))
            .and_then(Value::as_str);
        match backend {
            None | Some(FIRECRACKER_BACKEND) => self.firecracker.decode_paused_state(state),
            Some(LINGCORE_BACKEND) => self.lingcore.decode_paused_state(state),
            Some(backend) => bail!("paused state belongs to unsupported backend '{backend}'"),
        }
    }

    fn build_from_paused_state(
        &self,
        sandbox_id: SandboxId,
        state: &dyn PausedSandboxState,
        envd_access_token: Option<EnvdAccessToken>,
        storage_root: &Path,
    ) -> Result<Box<dyn SandboxBackend>> {
        if state.downcast_ref::<FirecrackerPausedState>().is_some() {
            self.firecracker.build_from_paused_state(
                sandbox_id,
                state,
                envd_access_token,
                storage_root,
            )
        } else if state.downcast_ref::<LingcorePausedState>().is_some() {
            self.lingcore.build_from_paused_state(
                sandbox_id,
                state,
                envd_access_token,
                storage_root,
            )
        } else {
            Err(anyhow::anyhow!("unsupported paused sandbox state type"))
        }
    }
}

/// Probe the VMM version string of `kind` for template runtime metadata.
pub(crate) async fn probe_vmm_version_for(
    kind: SandboxBackendKind,
    config: &AppConfig,
) -> Result<String> {
    let binary = match kind {
        SandboxBackendKind::Firecracker => config.resolved_firecracker_binary_path(),
        SandboxBackendKind::Lingcore => config.resolved_lingcore_binary_path(),
    };
    crate::sandbox::runtime_versions::probe_vmm_version(binary).await
}

#[cfg(test)]
mod tests {
    use crate::sandbox::factory::*;
    use crate::sandbox::{LingcoreCommonConfig, LingcoreSnapshotConfig, OverlaybdConfig};

    #[test]
    fn backend_kind_parses_supported_names() {
        assert_eq!(
            SandboxBackendKind::default(),
            SandboxBackendKind::Firecracker
        );
        assert_eq!(
            "firecracker".parse::<SandboxBackendKind>().unwrap(),
            SandboxBackendKind::Firecracker
        );
        assert_eq!(
            "LINGCORE".parse::<SandboxBackendKind>().unwrap(),
            SandboxBackendKind::Lingcore
        );
        assert!("qemu".parse::<SandboxBackendKind>().is_err());
    }

    #[test]
    fn decode_paused_state_routes_by_backend_tag() -> Result<()> {
        let mut config = AppConfig::default();
        let temp = tempfile::tempdir()?;
        config.deps_path = temp.path().to_path_buf();
        let factory = configured_backend_factory(&config, None);

        let common = LingcoreCommonConfig::from_app_config(&config)?;
        let paused = LingcorePausedState::new(LingcoreSnapshotConfig {
            backend: LINGCORE_BACKEND.to_string(),
            common,
            vm_state_path: temp.path().join("vm_state.bin"),
            mem_overlaybd_config: OverlaybdConfig {
                layers: None,
                image_config_path: temp.path().join("mem_image.json"),
                read_only: true,
                runtime_upper_mode: overlaybd::config::UpperMode::Sparse,
            },
            mem_virtual_size: 128 << 20,
            memory_startup_pack: None,
        });
        let encoded = paused.encode()?;
        assert_eq!(encoded["backend"], LINGCORE_BACKEND);
        let decoded = factory.decode_paused_state(encoded)?;
        assert!(decoded.downcast_ref::<LingcorePausedState>().is_some());

        let err = factory
            .decode_paused_state(serde_json::json!({"backend": "qemu"}))
            .unwrap_err();
        assert!(err.to_string().contains("qemu"));
        Ok(())
    }

    #[tokio::test]
    async fn vmm_version_probes_requested_backend_and_recovers_from_failure() -> Result<()> {
        use std::os::unix::fs::PermissionsExt;

        let temp = tempfile::tempdir()?;
        let fc = temp.path().join("firecracker");
        let lc = temp.path().join("lingcore");
        std::fs::write(&fc, "#!/bin/sh\necho \"Firecracker v1.8.0\"\n")?;
        std::fs::write(&lc, "#!/bin/sh\necho \"lingcore v0.1.0\"\n")?;
        let mode = std::fs::Permissions::from_mode(0o755);
        std::fs::set_permissions(&fc, mode.clone())?;
        std::fs::set_permissions(&lc, mode)?;

        let mut config = AppConfig::default();
        config.firecracker.binary_path = Some(fc);
        config.lingcore.binary_path = Some(lc.clone());

        assert_eq!(
            configured_vmm_version(&config, SandboxBackendKind::Firecracker).await,
            config.resolved_firecracker_version()
        );
        assert_eq!(
            configured_vmm_version(&config, SandboxBackendKind::Lingcore).await,
            "0.1.0"
        );

        std::fs::remove_file(&lc)?;
        assert_eq!(
            configured_vmm_version(&config, SandboxBackendKind::Lingcore).await,
            "unknown"
        );
        std::fs::write(&lc, "#!/bin/sh\necho \"lingcore v0.2.0\"\n")?;
        std::fs::set_permissions(&lc, std::fs::Permissions::from_mode(0o755))?;
        assert_eq!(
            configured_vmm_version(&config, SandboxBackendKind::Lingcore).await,
            "0.2.0"
        );
        Ok(())
    }

    #[tokio::test]
    async fn fresh_build_routes_by_build_spec_backend() -> Result<()> {
        use crate::sandbox::FreshSandboxBuildSpec;

        let temp = tempfile::tempdir()?;
        let config = AppConfig::default();
        let factory = configured_backend_factory(&config, None);
        let make_spec = |backend| FreshSandboxBuildSpec {
            backend,
            layers: None,
            image_config_path: temp.path().join("rootfs.json"),
            context: Default::default(),
            resources: Default::default(),
            extra_drives: Vec::new(),
            extra_boot_args: None,
        };
        let launch = crate::sandbox::SandboxLaunchConfig::new(
            crate::types::SandboxId::new(),
            "test".to_string(),
        );

        let mut fc = factory.build(
            make_spec(SandboxBackendKind::Firecracker),
            launch.clone(),
            temp.path(),
        )?;
        let fc_err = crate::sandbox::SandboxBackend::pause(&mut *fc)
            .await
            .unwrap_err();
        assert!(
            fc_err.to_string().contains("Failed to pause microVM"),
            "{fc_err}"
        );

        let mut lc = factory.build(make_spec(SandboxBackendKind::Lingcore), launch, temp.path())?;
        let lc_err = crate::sandbox::SandboxBackend::pause(&mut *lc)
            .await
            .unwrap_err();
        assert!(
            lc_err
                .to_string()
                .contains("lingcore snapshot order failed"),
            "{lc_err}"
        );
        Ok(())
    }
}
