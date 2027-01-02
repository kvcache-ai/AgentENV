use anyhow::Result;

use crate::cfg::AppConfig;
use crate::image::ImageResolver;
use crate::snapshot::ToolsDriveSource;

/// Return the prepared tools drive for `version`, installing it from the
/// recorded or configured tools OCI source when it is not on disk yet.
pub(crate) async fn resolve_tools_image(
    config: &AppConfig,
    version: &str,
    recorded_source: Option<&ToolsDriveSource>,
    mode: crate::deps::ToolsDriveMode,
) -> Result<crate::deps::PreparedToolsImage> {
    if let Some(source) = recorded_source {
        ImageResolver::new(config).validate_recorded_tools_source(source)?;
    }
    crate::deps::prepare_tools_image_with_mode(
        config,
        version,
        recorded_source,
        mode,
        |request| async move {
            let resolver = ImageResolver::new(config);
            let resolved = match request.recorded_source.as_ref() {
                Some(source) => resolver.resolve_recorded_tools(source).await?,
                None => resolver.resolve_tools(&request.image_ref).await?,
            };
            Ok(crate::deps::ResolvedToolsImage {
                overlaybd_config_path: resolved.image.map(|image| image.overlaybd_config_path),
                source: resolved.source,
            })
        },
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn recorded_tools_source_policy_applies_before_cache_reuse() {
        let temp = tempfile::tempdir().expect("tempdir");
        let mut config = AppConfig {
            deps_path: temp.path().join("deps"),
            ..AppConfig::default()
        };
        config.image.cache.root_dir = temp.path().join("image-cache");
        config.image.resolver.allowed_registries = Some(Vec::new());
        let image = config
            .resolved_tools_drive_path_for_version("0.1.0")
            .expect("tools path")
            .with_file_name("image.json");
        std::fs::create_dir_all(image.parent().expect("tools directory")).expect("create cache");
        std::fs::write(&image, b"{}").expect("cache tools image");
        let source = ToolsDriveSource {
            image_ref: "ghcr.io/example/tools@sha256:abc".to_string(),
            manifest_digest: Some("sha256:abc".to_string()),
        };

        let error = resolve_tools_image(
            &config,
            "0.1.0",
            Some(&source),
            crate::deps::ToolsDriveMode::Restore,
        )
        .await
        .expect_err("disallowed recorded source must fail before cache lookup");
        assert!(error.to_string().contains("allowed registr"), "{error:#}");
    }
}
