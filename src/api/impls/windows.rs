use std::collections::HashMap;

use agentenv_http_server::models::{self, WindowsTemplateRequirements};

use super::error::ApiError;
use super::{ApiImpl, Claims};
use crate::cfg::{ConfigManager, WindowsImageVersions};
use crate::orchestrator::{OrchestratorError, SandboxGuest};
use crate::sandbox::stratovirt::WindowsSandboxBuildSpec;
use crate::sandbox::STRATOVIRT_BACKEND;
use crate::snapshot::{
    SnapshotAlias, SnapshotConfig, SnapshotEntry, SnapshotId, SnapshotPlacement, SnapshotSource,
};
use crate::types::SandboxId;

pub(super) async fn import(
    api: &ApiImpl,
    claims: &Claims,
    request: &models::WindowsTemplateImportRequest,
) -> Result<models::WindowsTemplateImportResponse, ApiError> {
    let cfg = ConfigManager::global_config();
    if !cfg.windows_enabled() || !cfg.vmm_enabled(STRATOVIRT_BACKEND) {
        return Err(ApiError::bad_request(
            "this node does not have StratoVirt Windows enabled",
        ));
    }
    let template = cfg
        .stratovirt
        .templates
        .get(&request.source_template_id)
        .cloned()
        .ok_or_else(|| ApiError::not_found("unknown node-configured Windows template"))?;
    let binary = cfg
        .stratovirt_binary_path()
        .map(ToOwned::to_owned)
        .ok_or_else(|| ApiError::bad_request("this node has no StratoVirt binary configured"))?;
    let alias = request
        .alias
        .as_deref()
        .map(SnapshotAlias::parse)
        .transpose()
        .map_err(|err| ApiError::bad_request(err.to_string()))?;
    let spec = WindowsSandboxBuildSpec::new(binary, template)
        .map_err(|err| ApiError::bad_request(format!("invalid Windows template: {err:#}")))?;
    let (config, manifest) = spec
        .import_runtime_manifest()
        .await
        .map_err(|err| ApiError::internal(format!("build Windows template: {err:#}")))?;
    let record = api
        .snapshot_manager
        .publish(
            claims.team.id,
            SnapshotId::generate(),
            alias,
            config,
            manifest,
            None,
        )
        .await
        .map_err(|err| ApiError::internal(format!("publish Windows template: {err:#}")))?;
    Ok(models::WindowsTemplateImportResponse::new(
        record.id.to_string(),
    ))
}

pub(super) async fn disk_snapshot(
    api: &ApiImpl,
    claims: &Claims,
    id: &str,
    request: &models::SandboxSnapshotRequest,
) -> Result<models::SnapshotInfo, ApiError> {
    let not_found = || ApiError::not_found(format!("sandbox {id} was not found"));
    let sandbox_id = SandboxId::parse_str(id).map_err(|_| not_found())?;
    match api.orchestrator.get_sandbox(&sandbox_id).await {
        Ok(Some(metadata))
            if metadata.team_id == claims.team.id
                && !metadata.template_builder
                && metadata.guest == SandboxGuest::Windows => {}
        _ => return Err(not_found()),
    }
    if matches!(request.snapshot_type, Some(models::SnapshotType::Local)) {
        return Err(ApiError::bad_request(
            "Windows disk snapshots require distributed placement",
        ));
    }
    let alias = request
        .name
        .as_deref()
        .map(SnapshotAlias::parse)
        .transpose()
        .map_err(|err| ApiError::bad_request(err.to_string()))?;
    let capture = api
        .orchestrator
        .capture_disk_snapshot(sandbox_id, SnapshotId::generate())
        .await
        .map_err(|err| match err {
            OrchestratorError::SandboxNotFound(_) => not_found(),
            OrchestratorError::InvalidSandboxState { .. } => ApiError::conflict(err.to_string()),
            _ => ApiError::from(err),
        })?;
    let metadata = &capture.metadata;
    let volume_snapshots = super::sandbox::snapshot_sandbox_volumes(api, metadata).await?;
    let config = SnapshotConfig {
        source: SnapshotSource::Sandbox {
            source_sandbox_id: metadata.id.to_string(),
            source_sandbox_metadata: metadata.user_metadata.clone(),
        },
        context: metadata.context.clone(),
        startup: metadata.startup.clone(),
        resources: metadata.resources,
        runtime_versions: metadata.runtime_versions.clone(),
        virtualization_mode: metadata.virtualization_mode,
        image_configs: metadata.image_configs.clone(),
        volume_snapshots,
        custom_extension_params: None,
    };
    let published = api
        .snapshot_manager
        .publish_snapshot(
            claims.team.id,
            capture.captured_snapshot,
            SnapshotPlacement::Distributed,
            alias,
            config,
        )
        .await
        .map_err(|err| ApiError::from_reusable_repository(&err))?;
    Ok(super::snapshots::snapshot_info_from_entry(
        SnapshotEntry::from_record(&published, claims.team.clone()),
    ))
}

fn image_versions(versions: &WindowsImageVersions) -> HashMap<String, String> {
    [
        ("windowsBuild", &versions.windows_build),
        ("virtioDrivers", &versions.virtio_drivers),
        ("stratovirt", &versions.stratovirt),
    ]
    .into_iter()
    .filter_map(|(key, value)| value.clone().map(|v| (key.to_owned(), v)))
    .collect()
}

fn stratovirt_requirements(guest: &str, machine: &str) -> WindowsTemplateRequirements {
    WindowsTemplateRequirements {
        backend: Some(STRATOVIRT_BACKEND.to_owned()),
        guest: Some(guest.to_owned()),
        machine: Some(machine.to_owned()),
        architecture: Some("aarch64".to_owned()),
        virtualization_mode: Some("kvm".to_owned()),
        node_local: Some(false),
        ..WindowsTemplateRequirements::new()
    }
}

pub(super) async fn requirements(
    api: &ApiImpl,
    claims: &Claims,
    id: &str,
) -> Result<WindowsTemplateRequirements, ApiError> {
    let record = api
        .snapshot_manager
        .get(claims.scope(), id)
        .await
        .map_err(|err| ApiError::from_reusable_snapshot_manager(&err))?;
    if let Some(record) = record {
        let manifest = record.manifest.as_ref();
        if let Some(windows) = manifest.and_then(|manifest| manifest.windows.as_ref()) {
            let migration = windows.migration.as_ref();
            return Ok(WindowsTemplateRequirements {
                firmware_digest: Some(windows.firmware.sha256.clone()),
                vmm_digest: migration.map(|profile| profile.vmm_digest.clone()),
                cpu_profile: migration.map(|profile| profile.cpu_profile.clone()),
                format_version: Some(windows.format_version),
                requires_ublk: Some(!record.config.volume_snapshots.is_empty()),
                image_versions: windows.image_versions.as_ref().map(image_versions),
                ..stratovirt_requirements("windows", "virt")
            });
        }
        if let Some(linux) = manifest.and_then(|manifest| manifest.stratovirt.as_ref()) {
            return Ok(WindowsTemplateRequirements {
                vmm_digest: Some(linux.migration.vmm_digest.clone()),
                cpu_profile: Some(linux.migration.cpu_profile.clone()),
                format_version: Some(linux.migration.format_version),
                requires_ublk: Some(true),
                ..stratovirt_requirements("linux", "microvm")
            });
        }
        return Ok(WindowsTemplateRequirements {
            backend: Some("firecracker".to_owned()),
            ..WindowsTemplateRequirements::new()
        });
    }

    let cfg = ConfigManager::global_config();
    if !cfg.windows_enabled() || !cfg.vmm_enabled(STRATOVIRT_BACKEND) {
        return Err(ApiError::not_found("unknown template"));
    }
    let template = cfg
        .stratovirt
        .templates
        .get(id)
        .ok_or_else(|| ApiError::not_found("unknown template"))?;
    let firmware = crate::digest::FileDigest::describe(&template.firmware)
        .await
        .map_err(|_| ApiError::internal("cannot read template firmware"))?;
    let versions = image_versions(&template.image_versions);
    Ok(WindowsTemplateRequirements {
        firmware_digest: Some(firmware.sha256),
        requires_ublk: Some(false),
        node_local: Some(true),
        image_versions: (!versions.is_empty()).then_some(versions),
        ..stratovirt_requirements("windows", "virt")
    })
}
