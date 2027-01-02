use std::ffi::OsStr;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, LazyLock};

use agentenv_domain::ToolsDriveSource;
use anyhow::{bail, Context, Result};
use object_store_operator::{
    credential_source_from_fields, CredentialFields, CredentialSource, CredentialSourceOptions,
};
use overlaybd::config::DownloadConfig;
use serde::{Deserialize, Serialize};
use tokio::io::AsyncWriteExt;
use tracing::{debug, info};

use crate::cfg::{
    AppConfig, OssAddressingStyle, OssBackendConfig, OverlaybdDependencyConfig,
    ResolvedImageCacheConfig, SnapshotRepositoryBackendKind,
};
use crate::digest::FileDigest;
use crate::virtualization::VirtualizationMode;

pub(crate) mod overlaybd_tools;

/// Refill size of the memory-blocks cache, which memory snapshot restores
/// read. `[image.cache.remote_blocks].refill_size` sets only the image cache,
/// so a larger value for images does not make every restore page fault fetch
/// more bytes.
const MEMORY_BLOCKS_REFILL_SIZE: u32 = 262144;

/// Longest wait for a dependency server to accept a connection.
const DOWNLOAD_CONNECT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);
/// Longest wait for the next bytes of a dependency download.
const DOWNLOAD_READ_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(60);

#[derive(Debug, Deserialize)]
struct SetupDependencyManifest {
    firecracker: ManifestVirtualizationDownloads,
    qemu: ManifestDownload,
    windows_envd: ManifestDownload,
    kernel: ManifestVirtualizationDownloads,
    tools: ManifestTools,
    overlaybd: OverlaybdDependencyConfig,
    #[serde(rename = "regclient")]
    regctl: ManifestDownload,
}

#[derive(Debug, Deserialize)]
struct ManifestDownload {
    version: String,
    url: String,
}

#[derive(Debug, Deserialize)]
struct ManifestVirtualizationDownloads {
    kvm: ManifestDownload,
    pvm: ManifestDownload,
    /// The q35 guest kernel; present only under `[kernel]`.
    qemu: Option<ManifestDownload>,
}

impl ManifestVirtualizationDownloads {
    fn for_mode(&self, mode: VirtualizationMode) -> &ManifestDownload {
        match mode {
            VirtualizationMode::Kvm => &self.kvm,
            VirtualizationMode::Pvm => &self.pvm,
        }
    }
}

#[derive(Debug, Deserialize)]
struct ManifestTools {
    url: String,
}

fn bundled_manifest() -> &'static SetupDependencyManifest {
    use std::sync::LazyLock;

    static MANIFEST: LazyLock<SetupDependencyManifest> = LazyLock::new(|| {
        toml::from_str(include_str!("../../config/deps_manifest.toml"))
            .expect("bundled setup dependency manifest is valid")
    });
    &MANIFEST
}

fn resolve_url(template: &str, vars: &[(&str, &str)]) -> String {
    let mut result = template.to_string();
    for (key, value) in vars {
        result = result.replace(&format!("{{{key}}}"), value);
    }
    result
}

pub(super) fn detect_arch() -> Result<String> {
    match std::env::consts::ARCH {
        "x86_64" => Ok("x86_64".into()),
        "aarch64" => Ok("aarch64".into()),
        other => bail!("unsupported architecture: {other}"),
    }
}

pub async fn ensure(config: &AppConfig, deps_path: &Path) -> Result<()> {
    let manifest = bundled_manifest();

    // Architecture is resolved once and reused across dependency URL/path derivation.
    let arch = detect_arch()?;
    if config.virtualization_mode == VirtualizationMode::Pvm && arch != "x86_64" {
        bail!("PVM virtualization mode is only supported on x86_64 hosts");
    }

    std::fs::create_dir_all(deps_path)?;

    ensure_firecracker(config, manifest, &arch).await?;
    ensure_kernel(config, manifest, &arch).await?;

    // regctl is a runtime dependency for all registry access, not just tools
    // drive extraction, so it remains provisioned for explicit tools drives.
    ensure_regctl(deps_path).await?;

    // Overlaybd runtime configs and CLI tools are required before request-time
    // image resolution, since OCI → overlaybd conversion shells out to
    // `overlaybd-create` / `overlaybd-apply` / `overlaybd-commit`.
    let overlaybd_dir = deps_path.join("overlaybd");
    std::fs::create_dir_all(&overlaybd_dir)?;
    let overlaybd_config = config.overlaybd.as_ref().unwrap_or(&manifest.overlaybd);
    overlaybd_tools::ensure_release_tools(overlaybd_config, &overlaybd_dir, &arch).await?;
    ensure_tools(config)?;

    info!(path = %deps_path.display(), "dependencies ready");
    Ok(())
}

/// Files a QEMU runtime needs, relative to its root: the emulator and the
/// BIOS, UEFI and direct-kernel boot firmware it loads from `share/qemu`.
const QEMU_RUNTIME_FILES: [(&str, bool); 5] = [
    ("bin/qemu-system-x86_64", true),
    ("share/qemu/bios-256k.bin", false),
    ("share/qemu/linuxboot_dma.bin", false),
    ("share/qemu/edk2-x86_64-code.fd", false),
    ("share/qemu/edk2-i386-vars.fd", false),
];

/// Provision the QEMU runtime on first use, so Firecracker-only nodes never
/// download it. An explicit `qemu.binary_path` is only validated.
pub(crate) async fn ensure_qemu(config: &AppConfig) -> Result<()> {
    static INSTALL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
    if let Some(binary) = config.qemu.binary_path.as_deref() {
        return validate_explicit_file("qemu.binary_path", binary, true);
    }
    let _guard = INSTALL.lock().await;
    let manifest = &bundled_manifest().qemu;
    let root = config.deps_path.join("qemu").join(&manifest.version);
    if root.exists() {
        return validate_qemu_runtime(&root);
    }
    let arch = detect_arch()?;
    anyhow::ensure!(arch == "x86_64", "the QEMU backend supports x86_64 only");
    let parent = root
        .parent()
        .context("QEMU runtime directory has no parent")?;
    std::fs::create_dir_all(parent)?;
    let staging = tempfile::Builder::new()
        .prefix(".qemu-")
        .tempdir_in(parent)
        .context("create QEMU staging directory")?;
    let archive = staging.path().join("qemu.tgz");
    let url = resolve_url(
        &manifest.url,
        &[("version", &manifest.version), ("arch", &arch)],
    );
    download_file(&url, &archive).await?;
    let unpacked = staging.path().join("runtime");
    let archive_path = archive.clone();
    let unpack_path = unpacked.clone();
    tokio::task::spawn_blocking(move || -> Result<()> {
        let archive = std::fs::File::open(&archive_path)?;
        tar::Archive::new(flate2::read::GzDecoder::new(archive))
            .unpack(&unpack_path)
            .with_context(|| format!("unpack {}", archive_path.display()))
    })
    .await??;
    validate_qemu_runtime(&unpacked).with_context(|| format!("validate QEMU from {url}"))?;
    std::fs::rename(&unpacked, &root)
        .with_context(|| format!("install QEMU runtime at {}", root.display()))?;
    info!(path = %root.display(), "QEMU runtime installed");
    Ok(())
}

fn validate_qemu_runtime(root: &Path) -> Result<()> {
    use std::os::unix::fs::PermissionsExt;

    for (file, executable) in QEMU_RUNTIME_FILES {
        let path = root.join(file);
        let usable = std::fs::metadata(&path).is_ok_and(|metadata| {
            metadata.is_file()
                && metadata.len() > 0
                && (!executable || metadata.permissions().mode() & 0o111 != 0)
        });
        anyhow::ensure!(
            usable,
            "QEMU runtime file is missing or unusable: {}",
            path.display()
        );
    }
    Ok(())
}

/// Provision the q35 guest kernel on first use. An explicit
/// `qemu.kernel_image_path` is only validated.
pub(crate) async fn ensure_qemu_kernel(config: &AppConfig) -> Result<()> {
    static INSTALL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
    if let Some(kernel) = config.qemu.kernel_image_path.as_deref() {
        return validate_explicit_file("qemu.kernel_image_path", kernel, false);
    }
    let _guard = INSTALL.lock().await;
    let path = config.resolved_qemu_kernel_image_path();
    if file_exists_nonempty(&path) {
        return Ok(());
    }
    let manifest = bundled_manifest()
        .kernel
        .qemu
        .as_ref()
        .context("bundled manifest has no [kernel.qemu]")?;
    let url = resolve_url(
        &manifest.url,
        &[("version", &manifest.version), ("arch", &detect_arch()?)],
    );
    download_file(&url, &path).await
}

/// Version of the windows-envd that QEMU bakes into Windows disks.
pub(crate) fn windows_envd_version() -> &'static str {
    &bundled_manifest().windows_envd.version
}

/// windows-envd and the offline tools that install it into a Windows disk.
pub(crate) struct WindowsEnvd {
    pub(crate) exe: PathBuf,
    /// Directory of `aenv-ntfs-install`, `aenv-reg-set`, `hivexsh`,
    /// `ntfscat` and `ntfsls`.
    pub(crate) tools: PathBuf,
}

const WINDOWS_ENVD_EXE: &str = "envd.exe";
const WINDOWS_BAKE_TOOLS_DIR: &str = "bake-tools";
const WINDOWS_BAKE_TOOLS: [&str; 5] = [
    "aenv-ntfs-install",
    "aenv-reg-set",
    "hivexsh",
    "ntfscat",
    "ntfsls",
];

/// Provision windows-envd and its bake tools on first use, at
/// `deps/windows-envd/<version>`.
pub(crate) async fn ensure_windows_envd(config: &AppConfig) -> Result<WindowsEnvd> {
    static INSTALL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
    let guard = INSTALL.lock().await;
    let manifest = &bundled_manifest().windows_envd;
    let root = config
        .deps_path
        .join("windows-envd")
        .join(&manifest.version);
    if validate_windows_envd(&root).is_err() {
        let parent = root
            .parent()
            .context("windows-envd directory has no parent")?;
        std::fs::create_dir_all(parent)?;
        let download = tempfile::Builder::new()
            .prefix(".windows-envd-")
            .tempdir_in(parent)
            .context("create windows-envd staging directory")?;
        let archive = download.path().join("windows-envd.tgz");
        let url = resolve_url(&manifest.url, &[("version", &manifest.version)]);
        download_file(&url, &archive).await?;
        let root = root.clone();
        let url = url.clone();
        // Keep the lock and the downloaded archive until the install finishes,
        // even if this future is cancelled, so another caller cannot race the
        // replacement of `root`.
        tokio::task::spawn_blocking(move || {
            let _guard = guard;
            install_windows_envd(&archive, &root)
                .with_context(|| format!("install windows-envd from {url}"))?;
            drop(download);
            Ok::<_, anyhow::Error>(())
        })
        .await??;
    }
    Ok(WindowsEnvd {
        exe: root.join(WINDOWS_ENVD_EXE),
        tools: root.join(WINDOWS_BAKE_TOOLS_DIR),
    })
}

/// Unpack `archive` beside `root`, then replace `root`, which may hold an
/// incomplete earlier install.
fn install_windows_envd(archive: &Path, root: &Path) -> Result<()> {
    let parent = root
        .parent()
        .context("windows-envd directory has no parent")?;
    std::fs::create_dir_all(parent)?;
    let staging = tempfile::Builder::new()
        .prefix(".windows-envd-")
        .tempdir_in(parent)?;
    let unpacked = staging.path().join("windows-envd");
    tar::Archive::new(flate2::read::GzDecoder::new(std::fs::File::open(archive)?))
        .unpack(&unpacked)
        .with_context(|| format!("unpack {}", archive.display()))?;
    validate_windows_envd(&unpacked)?;
    if root.exists() {
        std::fs::remove_dir_all(root)
            .with_context(|| format!("remove incomplete {}", root.display()))?;
    }
    std::fs::rename(&unpacked, root)
        .with_context(|| format!("install windows-envd at {}", root.display()))?;
    info!(path = %root.display(), "windows-envd installed");
    Ok(())
}

fn validate_windows_envd(root: &Path) -> Result<()> {
    use std::os::unix::fs::PermissionsExt;

    let exe = root.join(WINDOWS_ENVD_EXE);
    anyhow::ensure!(
        file_exists_nonempty(&exe),
        "windows-envd is missing: {}",
        exe.display()
    );
    for tool in WINDOWS_BAKE_TOOLS {
        let path = root.join(WINDOWS_BAKE_TOOLS_DIR).join(tool);
        let usable = std::fs::metadata(&path).is_ok_and(|metadata| {
            metadata.is_file() && metadata.len() > 0 && metadata.permissions().mode() & 0o111 != 0
        });
        anyhow::ensure!(
            usable,
            "Windows bake tool is missing or not executable: {}",
            path.display()
        );
    }
    Ok(())
}

async fn ensure_firecracker(
    config: &AppConfig,
    manifest: &SetupDependencyManifest,
    arch: &str,
) -> Result<()> {
    if let Some(fc_path) = config.firecracker.binary_path.as_deref() {
        return validate_explicit_file("firecracker.binary_path", fc_path, true);
    }

    let fc_path = config.resolved_firecracker_binary_path();
    if file_exists_nonempty(&fc_path) {
        debug!(path = %fc_path.display(), "firecracker binary already present");
        return Ok(());
    }

    let mode_manifest = manifest.firecracker.for_mode(config.virtualization_mode);
    let fc_version = config
        .firecracker
        .version
        .as_deref()
        .unwrap_or(&mode_manifest.version);
    let fc_url_template = config
        .firecracker
        .url
        .as_deref()
        .unwrap_or(&mode_manifest.url);
    let fc_dir = fc_path
        .parent()
        .context("resolved firecracker binary path has no parent")?;
    let fc_tgz_path = fc_dir.join(format!("firecracker-{fc_version}-{arch}.tgz"));
    let cth_path = fc_dir.join("cpu-template-helper");
    let fc_url = resolve_url(fc_url_template, &[("version", fc_version), ("arch", arch)]);
    download_file(&fc_url, &fc_tgz_path).await?;
    extract_firecracker(&fc_tgz_path, &fc_path, &cth_path)?;
    // The tarball is only needed during extraction; drop it so it does not
    // bloat container image layers built via `--setup-only`.
    let _ = std::fs::remove_file(&fc_tgz_path);
    Ok(())
}

async fn ensure_kernel(
    config: &AppConfig,
    manifest: &SetupDependencyManifest,
    arch: &str,
) -> Result<()> {
    if let Some(kernel_path) = config.kernel.image_path.as_deref() {
        return validate_explicit_file("kernel.image_path", kernel_path, false);
    }

    let kernel_path = config.resolved_kernel_image_path();
    if file_exists_nonempty(&kernel_path) {
        debug!(path = %kernel_path.display(), "kernel image already present");
        return Ok(());
    }

    let mode_manifest = manifest.kernel.for_mode(config.virtualization_mode);
    let kernel_version = config
        .kernel
        .version
        .as_deref()
        .unwrap_or(&mode_manifest.version);
    let kernel_url_template = config.kernel.url.as_deref().unwrap_or(&mode_manifest.url);
    let kernel_url = resolve_url(
        kernel_url_template,
        &[("version", kernel_version), ("arch", arch)],
    );
    download_file(&kernel_url, &kernel_path).await
}

fn ensure_tools(config: &AppConfig) -> Result<()> {
    if config.tools.version.is_none()
        && (config.tools.drive_path.is_some() || config.tools.url.is_some())
    {
        bail!("tools.version is required when tools.drive_path or tools.url is configured");
    }
    let tools_path = config.resolved_tools_drive_path()?;
    if let Some(source) = config.tools.drive_path.as_deref() {
        install_explicit_tools_drive(source, &tools_path, config.resolved_tools_version())?;
    }
    Ok(())
}

const TOOLS_DRIVE_SOURCE_FILE: &str = "tools_drive_source.json";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum ToolsDriveOrigin {
    Oci {
        image_ref: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        manifest_digest: Option<String>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        aliases: Vec<String>,
    },
    Local,
}

impl ToolsDriveOrigin {
    fn from_source(source: ToolsDriveSource) -> Self {
        Self::Oci {
            image_ref: source.image_ref,
            manifest_digest: source.manifest_digest,
            aliases: Vec::new(),
        }
    }

    fn into_source(self) -> Option<ToolsDriveSource> {
        match self {
            Self::Oci {
                image_ref,
                manifest_digest,
                ..
            } => Some(ToolsDriveSource {
                image_ref,
                manifest_digest,
            }),
            Self::Local => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ToolsDriveMode {
    Fresh,
    Restore,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct PreparedToolsImage {
    pub(crate) image_config_path: Option<PathBuf>,
    pub(crate) tools_drive_source: Option<ToolsDriveSource>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ToolsImageRequest {
    pub(crate) image_ref: String,
    pub(crate) recorded_source: Option<ToolsDriveSource>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ResolvedToolsImage {
    pub(crate) overlaybd_config_path: Option<PathBuf>,
    pub(crate) source: ToolsDriveSource,
}

/// Prepares the tools drive for `version`.
///
/// A source recorded in a snapshot or paused sandbox takes precedence over this
/// host's configured source template. Version directories written by older
/// builds have no source metadata and keep their legacy version-only reuse.
#[cfg(test)]
pub(crate) async fn prepare_tools_image<F, Fut>(
    config: &AppConfig,
    version: &str,
    recorded_source: Option<&ToolsDriveSource>,
    resolve: F,
) -> Result<PreparedToolsImage>
where
    F: FnOnce(ToolsImageRequest) -> Fut,
    Fut: std::future::Future<Output = Result<ResolvedToolsImage>>,
{
    prepare_tools_image_with_mode(
        config,
        version,
        recorded_source,
        ToolsDriveMode::Fresh,
        resolve,
    )
    .await
}

pub(crate) async fn prepare_tools_image_with_mode<F, Fut>(
    config: &AppConfig,
    version: &str,
    recorded_source: Option<&ToolsDriveSource>,
    mode: ToolsDriveMode,
    resolve: F,
) -> Result<PreparedToolsImage>
where
    F: FnOnce(ToolsImageRequest) -> Fut,
    Fut: std::future::Future<Output = Result<ResolvedToolsImage>>,
{
    static PREPARATIONS: LazyLock<dashmap::DashMap<PathBuf, Arc<tokio::sync::Mutex<()>>>> =
        LazyLock::new(dashmap::DashMap::new);

    let tools_path = config.resolved_tools_drive_path_for_version(version)?;
    let tools_dir = tools_path
        .parent()
        .context("resolved tools drive path has no parent")?;
    let lock = PREPARATIONS.entry(tools_path.clone()).or_default().clone();
    // Own the guard and move it into the blocking installation so cancelling
    // this future cannot release the lock while a download or publish runs.
    let guard = lock.lock_owned().await;
    let image_path = tools_path.with_file_name("image.json");
    let tools_dir_owned = tools_dir.to_path_buf();
    let tools_path_owned = tools_path.clone();
    let image_path_owned = image_path.clone();
    let (cached_origin, cached_ext4, cached_image) = tokio::task::spawn_blocking(move || {
        Ok::<_, anyhow::Error>((
            read_tools_drive_origin(&tools_dir_owned)?,
            file_exists_nonempty(&tools_path_owned),
            file_exists_nonempty(&image_path_owned),
        ))
    })
    .await
    .context("join tools cache inspection")??;

    let request = match recorded_source {
        Some(recorded) => ToolsImageRequest {
            image_ref: recorded.image_ref.clone(),
            recorded_source: Some(recorded.clone()),
        },
        None => {
            let template = config
                .tools
                .url
                .as_deref()
                .unwrap_or(&bundled_manifest().tools.url);
            ToolsImageRequest {
                image_ref: resolve_url(template, &[("version", version)]),
                recorded_source: None,
            }
        }
    };

    let restoring = mode == ToolsDriveMode::Restore;
    let fresh_mismatch = !restoring
        && recorded_source.is_none()
        && (cached_ext4 || cached_image)
        && match cached_origin.as_ref() {
            Some(ToolsDriveOrigin::Oci { image_ref, .. }) => image_ref != &request.image_ref,
            Some(ToolsDriveOrigin::Local) | None => false,
        };

    if let Some(recorded) = recorded_source {
        if cached_ext4 || cached_image {
            let cached_oci = match cached_origin.as_ref() {
                Some(ToolsDriveOrigin::Oci {
                    image_ref,
                    manifest_digest,
                    ..
                }) => Some(ToolsDriveSource {
                    image_ref: image_ref.clone(),
                    manifest_digest: manifest_digest.clone(),
                }),
                _ => None,
            };
            match cached_origin.as_ref() {
                Some(ToolsDriveOrigin::Oci { .. }) => {
                    verify_cached_tools_drive_source(version, cached_origin.as_ref(), recorded)?;
                }
                Some(ToolsDriveOrigin::Local) => bail!(
                    "cached tools drive version '{version}' was imported from local tools.drive_path, but the snapshot records OCI source '{}'; refusing to reuse the local drive",
                    recorded.image_ref
                ),
                None => {}
            }
            let source = if recorded.manifest_digest.is_none() {
                cached_oci
                    .map(|cached| ToolsDriveSource {
                        image_ref: recorded.image_ref.clone(),
                        manifest_digest: cached.manifest_digest,
                    })
                    .unwrap_or_else(|| recorded.clone())
            } else {
                recorded.clone()
            };
            return Ok(PreparedToolsImage {
                image_config_path: (!cached_ext4 && cached_image).then_some(image_path),
                tools_drive_source: Some(source),
            });
        }
    } else {
        if (!restoring || (!cached_ext4 && !cached_image))
            && version == config.resolved_tools_version()
            && config.tools.drive_path.is_some()
        {
            let config = config.clone();
            let version = version.to_string();
            tokio::task::spawn_blocking(move || {
                let _guard = guard;
                ensure_tools_version(&config, bundled_manifest(), &version)
            })
            .await
            .context("join tools ext4 download")??;
            return Ok(PreparedToolsImage {
                image_config_path: None,
                tools_drive_source: None,
            });
        }
        if !restoring
            && (cached_ext4 || cached_image)
            && matches!(cached_origin, Some(ToolsDriveOrigin::Local))
            && version == config.resolved_tools_version()
        {
            bail!(
                "cached tools drive version '{version}' was imported from local tools.drive_path, but this fresh launch is configured for OCI source '{}'; versions are immutable; use a different tools.version or remove the cached local drive",
                request.image_ref
            );
        }
        let cache_matches_configured = match cached_origin.as_ref() {
            Some(ToolsDriveOrigin::Oci { image_ref, .. }) => {
                restoring || image_ref == &request.image_ref
            }
            Some(ToolsDriveOrigin::Local) => {
                restoring || version != config.resolved_tools_version()
            }
            None => true,
        };
        if cache_matches_configured {
            if cached_ext4 {
                return Ok(PreparedToolsImage {
                    image_config_path: None,
                    tools_drive_source: cached_origin.and_then(ToolsDriveOrigin::into_source),
                });
            }
            if cached_image {
                return Ok(PreparedToolsImage {
                    image_config_path: Some(image_path),
                    tools_drive_source: cached_origin.and_then(ToolsDriveOrigin::into_source),
                });
            }
        }
    }

    let requested_ref = request.image_ref.clone();
    let resolved = resolve(request).await?;
    if let Some(recorded) = recorded_source {
        verify_resolved_tools_drive_source(version, recorded, &resolved.source)?;
    }
    let resolved_source = resolved.source;
    let source = ToolsDriveSource {
        image_ref: requested_ref.clone(),
        manifest_digest: resolved_source.manifest_digest.clone(),
    };
    if fresh_mismatch {
        match cached_origin.as_ref() {
            Some(ToolsDriveOrigin::Local) => {}
            Some(ToolsDriveOrigin::Oci {
                image_ref: cached_ref,
                manifest_digest,
                aliases,
            }) => {
                let Some(expected) = manifest_digest.as_deref() else {
                    bail!(
                        "cached tools drive version '{version}' from '{cached_ref}' has no manifest digest to compare with configured source '{requested_ref}'"
                    );
                };
                match resolved_source.manifest_digest.as_deref() {
                    Some(actual) if actual == expected => {
                        let mut next_aliases: Vec<String> = aliases
                            .iter()
                            .filter(|alias| *alias != &source.image_ref)
                            .cloned()
                            .collect();
                        if cached_ref != &source.image_ref && !next_aliases.contains(cached_ref) {
                            next_aliases.push(cached_ref.clone());
                        }
                        let origin = ToolsDriveOrigin::Oci {
                            image_ref: source.image_ref.clone(),
                            manifest_digest: source.manifest_digest.clone(),
                            aliases: next_aliases,
                        };
                        let tools_dir_owned = tools_dir.to_path_buf();
                        let _guard = tokio::task::spawn_blocking(
                            move || -> Result<tokio::sync::OwnedMutexGuard<()>> {
                                write_tools_drive_origin(&tools_dir_owned, &origin)?;
                                Ok(guard)
                            },
                        )
                        .await
                        .context("join tools origin update")??;
                        let image_config_path =
                            (!cached_ext4 && cached_image).then_some(image_path.clone());
                        return Ok(PreparedToolsImage {
                            image_config_path,
                            tools_drive_source: Some(source),
                        });
                    }
                    Some(actual) => bail!(
                        "cached tools drive version '{version}' was recorded from '{cached_ref}' at manifest digest {expected}, but configured source '{requested_ref}' resolves to digest {actual}; versions are immutable; refusing to replace the cached drive"
                    ),
                    None => bail!(
                        "configured tools drive source '{requested_ref}' resolved without a manifest digest; cannot compare with cached version '{version}' from '{cached_ref}'"
                    ),
                }
            }
            None => {}
        }
    }
    if let Some(resolved_image) = resolved.overlaybd_config_path {
        let destination = image_path.clone();
        let drive_source = source.clone();
        tokio::task::spawn_blocking(move || {
            let _guard = guard;
            install_tools_image_with_source(&resolved_image, &destination, &drive_source)
        })
        .await
        .context("join tools image installation")??;
        Ok(PreparedToolsImage {
            image_config_path: Some(image_path),
            tools_drive_source: Some(source),
        })
    } else {
        ensure_legacy_tools_drive_from_source(
            config,
            version,
            &resolved_source.image_ref,
            &source,
            guard,
        )
        .await?;
        Ok(PreparedToolsImage {
            image_config_path: None,
            tools_drive_source: Some(source),
        })
    }
}

fn tools_drive_source_path(tools_dir: &Path) -> PathBuf {
    tools_dir.join(TOOLS_DRIVE_SOURCE_FILE)
}

fn remove_file_if_exists(path: &Path) -> Result<()> {
    match std::fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error).with_context(|| format!("remove stale {}", path.display())),
    }
}

fn clear_tools_drive_source(tools_dir: &Path) -> Result<()> {
    remove_file_if_exists(&tools_drive_source_path(tools_dir))
}

fn read_tools_drive_origin(tools_dir: &Path) -> Result<Option<ToolsDriveOrigin>> {
    let path = tools_drive_source_path(tools_dir);
    let bytes = match std::fs::read(&path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => {
            return Err(error)
                .with_context(|| format!("read tools drive origin {}", path.display()))
        }
    };
    serde_json::from_slice(&bytes)
        .with_context(|| format!("parse tools drive origin {}", path.display()))
        .map(Some)
}

#[cfg(test)]
fn read_tools_drive_source(tools_dir: &Path) -> Result<Option<ToolsDriveSource>> {
    Ok(read_tools_drive_origin(tools_dir)?.and_then(ToolsDriveOrigin::into_source))
}

fn write_tools_drive_origin(tools_dir: &Path, origin: &ToolsDriveOrigin) -> Result<()> {
    std::fs::create_dir_all(tools_dir)
        .with_context(|| format!("create tools drive directory {}", tools_dir.display()))?;
    let path = tools_drive_source_path(tools_dir);
    let temp = tempfile::NamedTempFile::new_in(tools_dir).context("stage tools drive origin")?;
    serde_json::to_writer_pretty(temp.as_file(), origin)
        .with_context(|| format!("serialize tools drive origin for {}", path.display()))?;
    set_file_mode(temp.path(), 0o644)?;
    temp.persist(&path)
        .with_context(|| format!("publish tools drive origin {}", path.display()))?;
    Ok(())
}

fn write_tools_drive_source(tools_dir: &Path, source: &ToolsDriveSource) -> Result<()> {
    write_tools_drive_origin(tools_dir, &ToolsDriveOrigin::from_source(source.clone()))
}

fn verify_cached_tools_drive_source(
    version: &str,
    cached_origin: Option<&ToolsDriveOrigin>,
    recorded: &ToolsDriveSource,
) -> Result<()> {
    let Some(ToolsDriveOrigin::Oci {
        image_ref,
        manifest_digest,
        aliases,
    }) = cached_origin
    else {
        return Ok(());
    };
    if let Some(expected) = recorded.manifest_digest.as_deref() {
        match manifest_digest.as_deref() {
            Some(actual) if actual == expected => return Ok(()),
            Some(actual) => bail!(
                "cached tools drive version '{version}' has manifest digest {actual}, but the snapshot records {expected} from '{}'; refusing to reuse the cached drive",
                recorded.image_ref
            ),
            None => bail!(
                "cached tools drive version '{version}' has no manifest digest to verify against recorded digest {expected} from '{}'; refusing to reuse the cached drive",
                recorded.image_ref
            ),
        }
    }
    if image_ref == &recorded.image_ref || aliases.contains(&recorded.image_ref) {
        Ok(())
    } else {
        bail!(
            "cached tools drive version '{version}' was recorded from '{}', but the snapshot records '{}'; refusing to reuse the cached drive",
            image_ref,
            recorded.image_ref
        );
    }
}

fn verify_resolved_tools_drive_source(
    version: &str,
    recorded: &ToolsDriveSource,
    resolved: &ToolsDriveSource,
) -> Result<()> {
    if let Some(expected) = recorded.manifest_digest.as_deref() {
        match resolved.manifest_digest.as_deref() {
            Some(actual) if actual == expected => {}
            Some(actual) => bail!(
                "tools drive version '{version}' from '{}' resolved to manifest digest {actual}, but the snapshot records {expected}",
                recorded.image_ref
            ),
            None => bail!(
                "tools drive version '{version}' from '{}' resolved without a manifest digest; cannot verify recorded manifest digest {expected}",
                recorded.image_ref
            ),
        }
    }
    Ok(())
}

fn install_tools_image_with_source(
    source: &Path,
    destination: &Path,
    drive_source: &ToolsDriveSource,
) -> Result<()> {
    install_tools_image_with_optional_source(source, destination, Some(drive_source))
}

fn install_tools_image_with_optional_source(
    source: &Path,
    destination: &Path,
    drive_source: Option<&ToolsDriveSource>,
) -> Result<()> {
    let mut image = overlaybd::config::load_image_config(source)?;
    // Always prefetch tools independently of user disks and memory.
    image.download_override = Some(DownloadConfig {
        enable: true,
        delay: 0,
        delay_extra: 1,
        ..Default::default()
    });
    let parent = destination.parent().context("tools image directory")?;
    std::fs::create_dir_all(parent)?;
    // Like tools.ext4, installed releases outlive image-cache eviction.
    // Relative paths also keep dependency bundles relocatable.
    for layer in &mut image.lowers {
        if layer.file.is_empty() {
            continue;
        }
        let name = format!("{}.commit", layer.digest.replace(':', "-"));
        let installed = parent.join(&name);
        if !installed.exists() && std::fs::hard_link(&layer.file, &installed).is_err() {
            let copy = tempfile::NamedTempFile::new_in(parent)?;
            std::fs::copy(&layer.file, copy.path()).context("copy tools layer")?;
            set_file_mode(copy.path(), 0o644)?;
            copy.persist(&installed).context("install tools layer")?;
        }
        layer.file = name;
    }
    // Publish provenance before the artifact becomes a cache hit, so a failed
    // sidecar write cannot leave an untracked drive that a later retry accepts.
    if drive_source.is_some() {
        remove_file_if_exists(&destination.with_file_name("tools.ext4"))?;
    }
    match drive_source {
        Some(source) => write_tools_drive_source(parent, source)?,
        None => clear_tools_drive_source(parent)?,
    }
    let temp = tempfile::NamedTempFile::new_in(parent)?;
    serde_json::to_writer(temp.as_file(), &image)?;
    set_file_mode(temp.path(), 0o644)?;
    temp.persist(destination)
        .context("cache tools image config")?;
    Ok(())
}

fn ensure_tools_version(
    config: &AppConfig,
    manifest: &SetupDependencyManifest,
    version: &str,
) -> Result<()> {
    let tools_path = config.resolved_tools_drive_path_for_version(version)?;
    // A configured local file only identifies the release declared beside it.
    if version == config.resolved_tools_version() {
        if let Some(source) = config.tools.drive_path.as_deref() {
            return install_explicit_tools_drive(source, &tools_path, version);
        }
    }
    if file_exists_nonempty(&tools_path) {
        debug!(path = %tools_path.display(), "tools drive already present");
        return Ok(());
    }

    // The managed tools drive uses the single-ext4 wrapper convention; the
    // tools image is platform-built and has `/tools.ext4` baked in by design.
    let tools_url_template = config.tools.url.as_deref().unwrap_or(&manifest.tools.url);
    let ghcr_image = resolve_url(tools_url_template, &[("version", version)]);
    download_legacy_tools_drive(config, &tools_path, version, &ghcr_image, None)
}

fn download_legacy_tools_drive(
    config: &AppConfig,
    tools_path: &Path,
    version: &str,
    image_ref: &str,
    drive_source: Option<&ToolsDriveSource>,
) -> Result<()> {
    let tools_dir = tools_path
        .parent()
        .context("resolved tools drive path has no parent")?;
    std::fs::create_dir_all(tools_dir)?;
    let regctl_path = crate::cfg::regctl_path(&config.deps_path);
    let staging = tempfile::tempdir_in(tools_dir).context("stage legacy tools download")?;
    let staged_path = staging.path().join("tools.ext4");
    extract_ext4_from_ghcr(&regctl_path, image_ref, "tools.ext4", &staged_path)
        .with_context(|| format!("download legacy tools drive version '{version}'"))?;
    anyhow::ensure!(
        file_exists_nonempty(&staged_path),
        "tools drive version '{version}' is empty"
    );
    // Publish provenance before renaming the file into place so a failed
    // sidecar write leaves no cache hit behind.
    match drive_source {
        Some(source) => write_tools_drive_source(tools_dir, source)?,
        None => clear_tools_drive_source(tools_dir)?,
    }
    if drive_source.is_some() {
        remove_file_if_exists(&tools_path.with_file_name("image.json"))?;
    }
    std::fs::rename(&staged_path, tools_path).context("publish downloaded tools drive")?;
    Ok(())
}

#[cfg(test)]
async fn ensure_legacy_tools_drive(config: &AppConfig, version: &str) -> Result<()> {
    let config = config.clone();
    let version = version.to_string();
    tokio::task::spawn_blocking(move || ensure_tools_version(&config, bundled_manifest(), &version))
        .await
        .context("join tools ext4 download")?
}

async fn ensure_legacy_tools_drive_from_source(
    config: &AppConfig,
    version: &str,
    download_ref: &str,
    source: &ToolsDriveSource,
    guard: tokio::sync::OwnedMutexGuard<()>,
) -> Result<()> {
    let config = config.clone();
    let version = version.to_string();
    let download_ref = download_ref.to_string();
    let source = source.clone();
    tokio::task::spawn_blocking(move || {
        let _guard = guard;
        let tools_path = config.resolved_tools_drive_path_for_version(&version)?;
        download_legacy_tools_drive(&config, &tools_path, &version, &download_ref, Some(&source))
    })
    .await
    .context("join tools ext4 download")?
}

fn install_explicit_tools_drive(source: &Path, destination: &Path, version: &str) -> Result<()> {
    validate_explicit_file("tools.drive_path", source, false)?;
    let parent = destination
        .parent()
        .context("resolved tools drive path has no parent")?;
    if !destination.exists() && file_exists_nonempty(&destination.with_file_name("image.json")) {
        match read_tools_drive_origin(parent)? {
            Some(ToolsDriveOrigin::Oci { image_ref, .. }) => bail!(
                "cached tools drive version '{version}' is image-backed from OCI source '{image_ref}'; refusing to replace it with local tools.drive_path {}",
                source.display()
            ),
            Some(ToolsDriveOrigin::Local) => bail!(
                "cached tools drive version '{version}' has an existing image cache while its origin is local; refusing to replace it with local tools.drive_path {}",
                source.display()
            ),
            None => bail!(
                "cached tools drive version '{version}' has an existing legacy image.json; refusing to replace it with local tools.drive_path {}",
                source.display()
            ),
        }
    }
    if destination.exists() {
        verify_installed_tools_drive(source, destination, version)?;
        if read_tools_drive_origin(parent)?.is_none() {
            write_tools_drive_origin(parent, &ToolsDriveOrigin::Local)?;
        }
        return Ok(());
    }

    std::fs::create_dir_all(parent)?;
    let temp = tempfile::NamedTempFile::new_in(parent)
        .with_context(|| format!("create temporary tools drive in {}", parent.display()))?;
    std::fs::copy(source, temp.path()).with_context(|| {
        format!(
            "copy tools drive source {} to {}",
            source.display(),
            temp.path().display()
        )
    })?;
    set_file_mode(temp.path(), 0o644)?;
    write_tools_drive_origin(parent, &ToolsDriveOrigin::Local)?;
    match temp.persist_noclobber(destination) {
        Ok(_) => {
            info!(version, path = %destination.display(), "installed local tools drive");
            Ok(())
        }
        Err(error) if error.error.kind() == std::io::ErrorKind::AlreadyExists => {
            verify_installed_tools_drive(source, destination, version)
        }
        Err(error) => Err(error.error)
            .with_context(|| format!("install tools drive at {}", destination.display())),
    }
}

fn verify_installed_tools_drive(source: &Path, destination: &Path, version: &str) -> Result<()> {
    let source_digest = FileDigest::describe_blocking(source)
        .with_context(|| format!("hash tools drive source {}", source.display()))?;
    let installed_digest = FileDigest::describe_blocking(destination)
        .with_context(|| format!("hash installed tools drive {}", destination.display()))?;
    if source_digest != installed_digest {
        bail!(
            "tools drive version '{version}' from {} conflicts with the installed file at {}; publish a new version",
            source.display(),
            destination.display()
        );
    }
    Ok(())
}

/// True when `version` appears as a standalone token in `regctl version`
/// output, independent of the exact output format.
fn version_output_mentions_exact_token(output: &str, version: &str) -> bool {
    output
        .split(|c: char| c.is_ascii_whitespace() || matches!(c, ':' | '=' | ',' | '"' | '\''))
        .any(|token| token == version)
}

/// Ensure the version-pinned `regctl` binary is installed under `deps_path`.
async fn ensure_regctl(deps_path: &Path) -> Result<()> {
    let dest = crate::cfg::regctl_path(deps_path);
    let manifest = &bundled_manifest().regctl;
    let already_pinned = Command::new(&dest)
        .arg("version")
        .output()
        .is_ok_and(|out| {
            out.status.success()
                && version_output_mentions_exact_token(
                    &String::from_utf8_lossy(&out.stdout),
                    &manifest.version,
                )
        });
    if already_pinned {
        debug!(path = %dest.display(), version = %manifest.version, "regctl already installed, skipping");
        return Ok(());
    }

    let arch = match std::env::consts::ARCH {
        "x86_64" => "amd64",
        "aarch64" => "arm64",
        other => bail!("unsupported architecture for regctl: {other}"),
    };
    let url = resolve_url(
        &manifest.url,
        &[("version", &manifest.version), ("arch", arch)],
    );
    info!(url = %url, dest = %dest.display(), "downloading regctl");

    if dest.exists() {
        std::fs::remove_file(&dest)
            .with_context(|| format!("remove stale regctl binary {}", dest.display()))?;
    }
    download_executable_file(&url, &dest).await?;
    info!(path = %dest.display(), "regctl installed");
    Ok(())
}

pub(crate) fn write_generated_overlaybd_global_configs(
    config: &AppConfig,
    p2p_facade_address: Option<&str>,
) -> Result<()> {
    let rootfs_download = DownloadConfig {
        enable: config.ublk.overlaybd.download_enable,
        ..Default::default()
    };
    let memory_download = config
        .memory_snapshot
        .background_download
        .to_overlaybd_download_config();

    let image_cache = config.image_cache_layout();
    write_generated_overlaybd_global_config(
        &config.ublk.overlaybd.global_config_path,
        config,
        &image_cache,
        p2p_facade_address,
        &rootfs_download,
    )
    .with_context(|| {
        format!(
            "write overlaybd global config {}",
            config.ublk.overlaybd.global_config_path.display()
        )
    })?;

    let mut memory_cache = image_cache.clone();
    memory_cache.remote_blocks_dir = image_cache.root_dir.join("memory-blocks");
    memory_cache.remote_blocks_refill_size = MEMORY_BLOCKS_REFILL_SIZE;
    write_generated_overlaybd_global_config(
        &config.memory_snapshot.overlaybd_global_config_path,
        config,
        &memory_cache,
        p2p_facade_address,
        &memory_download,
    )
    .with_context(|| {
        format!(
            "write overlaybd global config {}",
            config
                .memory_snapshot
                .overlaybd_global_config_path
                .display()
        )
    })?;

    // The offline C++ conversion tools (`overlaybd-apply`) get a dedicated
    // global config with an isolated cacheDir: the C++ file cache treats every
    // file under cacheDir as a flat cache entry and evicts (truncate+unlink)
    // them, which destroys the Rust runtime cache's per-entry directories when
    // both share `remote-blocks`. Background download stays disabled because
    // conversion only ever opens local layers.
    let mut convert_cache = image_cache.clone();
    convert_cache.remote_blocks_dir = image_cache.root_dir.join("convert-blocks");
    let convert_path = config.resolved_overlaybd_convert_global_config_path();
    write_generated_overlaybd_global_config(
        &convert_path,
        config,
        &convert_cache,
        p2p_facade_address,
        &DownloadConfig::default(),
    )
    .with_context(|| format!("write overlaybd global config {}", convert_path.display()))?;

    // The offline C++ resize tool (`overlaybd-resize`) gets a dedicated global
    // config with an isolated cacheDir for the same reason as the conversion
    // tools above: the C++ file cache would otherwise evict live entries from
    // the shared Rust runtime cache. Background download stays disabled.
    let mut resize_cache = image_cache.clone();
    resize_cache.remote_blocks_dir = image_cache.root_dir.join("resize-blocks");
    let resize_path = config.resolved_overlaybd_resize_global_config_path();
    write_generated_overlaybd_global_config(
        &resize_path,
        config,
        &resize_cache,
        p2p_facade_address,
        &DownloadConfig::default(),
    )
    .with_context(|| format!("write overlaybd global config {}", resize_path.display()))?;
    Ok(())
}

pub(super) fn file_exists_nonempty(path: &Path) -> bool {
    path.metadata()
        .map(|metadata| metadata.is_file() && metadata.len() > 0)
        .unwrap_or(false)
}

fn validate_explicit_file(config_key: &str, path: &Path, executable: bool) -> Result<()> {
    let metadata = std::fs::metadata(path)
        .with_context(|| format!("validate {config_key} {}", path.display()))?;
    if !metadata.is_file() {
        bail!("{config_key} is not a regular file: {}", path.display());
    }
    if metadata.len() == 0 {
        bail!("{config_key} is an empty file: {}", path.display());
    }
    std::fs::File::open(path)
        .with_context(|| format!("{config_key} is not readable: {}", path.display()))?;

    #[cfg(unix)]
    if executable {
        use std::os::unix::fs::PermissionsExt;

        if metadata.permissions().mode() & 0o111 == 0 {
            bail!("{config_key} is not executable: {}", path.display());
        }
    }

    info!(config_key, path = %path.display(), "using local dependency");
    Ok(())
}

pub(super) async fn download_file(url: &str, dest: &Path) -> Result<()> {
    download_file_with_read_timeout(url, dest, DOWNLOAD_READ_TIMEOUT).await
}

async fn download_file_with_read_timeout(
    url: &str,
    dest: &Path,
    read_timeout: std::time::Duration,
) -> Result<()> {
    if file_exists_nonempty(dest) {
        debug!(path = %dest.display(), "already present, skipping download");
        return Ok(());
    }

    if let Some(parent) = dest.parent() {
        std::fs::create_dir_all(parent)?;
    }

    info!(url = url, dest = %dest.display(), "downloading");

    // Callers hold install locks; a stalled transfer must fail so a later
    // attempt can retry. The read timeout bounds idle gaps, not total time.
    let client = reqwest::Client::builder()
        .connect_timeout(DOWNLOAD_CONNECT_TIMEOUT)
        .read_timeout(read_timeout)
        .build()
        .context("build download client")?;
    let response = client.get(url).send().await.context(format!("GET {url}"))?;
    let status = response.status();
    if !status.is_success() {
        bail!("HTTP {} for {}", status, url);
    }

    let tmp_path = dest.with_extension("tmp");
    let mut file = tokio::fs::File::create(&tmp_path)
        .await
        .with_context(|| format!("create {}", tmp_path.display()))?;
    let mut response = response;
    while let Some(chunk) = response.chunk().await.context("reading response body")? {
        file.write_all(&chunk)
            .await
            .with_context(|| format!("write {}", tmp_path.display()))?;
    }
    file.flush()
        .await
        .with_context(|| format!("flush {}", tmp_path.display()))?;
    drop(file);
    tokio::fs::rename(&tmp_path, dest)
        .await
        .context("moving downloaded file to destination")?;
    Ok(())
}

async fn download_executable_file(url: &str, dest: &Path) -> Result<()> {
    download_file(url, dest).await?;
    set_executable(dest)
}

pub(super) fn copy_file(source: &Path, destination: &Path, executable: bool) -> Result<()> {
    if let Some(parent) = destination.parent() {
        std::fs::create_dir_all(parent)
            .with_context(|| format!("create target dir '{}'", parent.display()))?;
    }
    std::fs::copy(source, destination)
        .with_context(|| format!("copy '{}' to '{}'", source.display(), destination.display()))?;
    if executable {
        set_executable(destination)?;
    }
    Ok(())
}

#[cfg(unix)]
pub(super) fn set_file_mode(path: &Path, mode: u32) -> Result<()> {
    use std::os::unix::fs::PermissionsExt;

    std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode))
        .with_context(|| format!("set permissions on {}", path.display()))
}

#[cfg(not(unix))]
pub(super) fn set_file_mode(_path: &Path, _mode: u32) -> Result<()> {
    Ok(())
}

pub(super) fn set_executable(path: &Path) -> Result<()> {
    set_file_mode(path, 0o755)
}
fn extract_firecracker(tgz_path: &Path, fc_path: &Path, cth_path: &Path) -> Result<()> {
    let tmp_dir = tempfile::Builder::new()
        .prefix("agentenv-fc-")
        .tempdir()
        .context("create temporary directory for firecracker extraction")?;

    let file = std::fs::File::open(tgz_path)?;
    let gz = flate2::read::GzDecoder::new(file);
    let mut archive = tar::Archive::new(gz);
    archive.unpack(tmp_dir.path())?;

    let fc_candidate = find_firecracker_binary(tmp_dir.path())?;
    copy_file(&fc_candidate, fc_path, true)?;

    // cpu-template-helper is optional; skip silently if not in the tarball.
    if let Some(cth_candidate) = find_cpu_template_helper(tmp_dir.path()) {
        if copy_file(&cth_candidate, cth_path, true).is_ok() {
            info!(path = %cth_path.display(), "cpu-template-helper extracted");
        }
    }

    Ok(())
}

fn find_cpu_template_helper(dir: &Path) -> Option<PathBuf> {
    walkdir(dir).ok()?.into_iter().find_map(|entry| {
        let name = entry.file_name().to_string_lossy().into_owned();
        (name.contains("cpu-template-helper")
            && !name.ends_with(".debug")
            && entry.file_type().map(|ft| ft.is_file()).unwrap_or(false))
        .then(|| entry.path())
    })
}

fn find_firecracker_binary(dir: &Path) -> Result<PathBuf> {
    let direct = dir.join("firecracker");
    if direct.is_file() {
        return Ok(direct);
    }

    for entry in walkdir(dir)? {
        let file_name = entry.file_name();
        let name = file_name.to_string_lossy();
        if name.contains("firecracker")
            && !name.contains("jailer")
            && !name.contains("rebase-snap")
            && !name.ends_with(".debug")
            && !name.ends_with(".yaml")
            && entry.file_type().map(|ft| ft.is_file()).unwrap_or(false)
        {
            return Ok(entry.path());
        }
    }

    bail!("firecracker binary not found in {}", dir.display())
}

fn walkdir(dir: &Path) -> Result<Vec<std::fs::DirEntry>> {
    let mut results = Vec::new();
    walkdir_inner(dir, 3, &mut results)?;
    Ok(results)
}

fn walkdir_inner(dir: &Path, depth: u32, results: &mut Vec<std::fs::DirEntry>) -> Result<()> {
    if depth == 0 {
        return Ok(());
    }
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        let ft = entry.file_type()?;
        if ft.is_file() {
            results.push(entry);
        } else if ft.is_dir() {
            walkdir_inner(&entry.path(), depth - 1, results)?;
        }
    }
    Ok(())
}

fn run_cmd(program: impl AsRef<OsStr>, args: &[&str]) -> Result<std::process::Output> {
    let program = program.as_ref();
    let output = Command::new(program).args(args).output()?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        bail!(
            "{} {} failed: {}",
            program.to_string_lossy(),
            args.first().unwrap_or(&""),
            stderr.trim()
        );
    }
    Ok(output)
}

/// Pull a container image from a registry and extract a single file from it.
///
/// Uses `regctl` to copy the image into a local OCI layout and `umoci` to
/// unpack the rootfs, avoiding any dependency on a running Docker daemon.
fn extract_ext4_from_ghcr(
    regctl_path: &Path,
    image: &str,
    filename: &str,
    dest: &Path,
) -> Result<()> {
    if !file_exists_nonempty(regctl_path) {
        bail!(
            "regctl is required to download container images: {}",
            regctl_path.display()
        );
    }
    which::which("umoci").context("umoci is required to unpack container images")?;

    let tmp_dir = tempfile::tempdir().context("failed to create temporary directory")?;

    let oci_dir = tmp_dir.path().join("oci");
    let bundle_dir = tmp_dir.path().join("bundle");

    // regctl image copy --platform local image ocidir://local_dir:latest
    // (--platform local: umoci unpack needs a single-platform manifest)
    let dest_ref = format!("ocidir://{}:latest", oci_dir.display());
    info!(
        image = image,
        filename = filename,
        "pulling from container registry via regctl"
    );
    let regctl_args = [
        "image",
        "copy",
        "--platform",
        "local",
        image,
        dest_ref.as_str(),
    ];
    run_cmd(regctl_path.as_os_str(), &regctl_args)?;

    // umoci unpack --image oci_dir:latest bundle_dir
    let image_arg = format!("{}:latest", oci_dir.display());
    run_cmd(
        "umoci",
        &[
            "unpack",
            "--rootless",
            "--image",
            &image_arg,
            &bundle_dir.to_string_lossy(),
        ],
    )?;

    // Locate the file inside the unpacked rootfs.
    let rootfs_dir = bundle_dir.join("rootfs");
    let direct = rootfs_dir.join(filename);
    let src = if direct.is_file() {
        direct
    } else {
        walkdir(&rootfs_dir)?
            .into_iter()
            .find(|e| e.file_name().to_string_lossy() == filename)
            .map(|e| e.path().to_path_buf())
            .ok_or_else(|| anyhow::anyhow!("failed to find /{filename} in image {image}"))?
    };

    std::fs::rename(&src, dest).or_else(|_| std::fs::copy(&src, dest).map(|_| ()))?;
    set_file_mode(dest, 0o644)?;

    info!(path = %dest.display(), "extracted {filename}");
    Ok(())
}

fn write_generated_overlaybd_global_config(
    path: &Path,
    app_config: &AppConfig,
    image_cache: &ResolvedImageCacheConfig,
    p2p_facade_address: Option<&str>,
    download: &DownloadConfig,
) -> Result<()> {
    let config_dir = path.parent().unwrap_or_else(|| Path::new("."));
    let log_path = config_dir.join("overlaybd.log");
    let credential_path = detect_docker_credential_config();
    if credential_path.is_some() {
        info!(
            "found docker credential file; wiring overlaybd runtime to reuse it for registry auth"
        );
    }
    let (credential_file_path, credential_config) =
        overlaybd_credential_fields(credential_path.as_deref());
    let p2p_config = match p2p_facade_address {
        Some(address) => serde_json::json!({
            "enable": true,
            "address": address
        }),
        None => serde_json::json!({
            "enable": false,
            "address": "http://localhost:9731/accelerator"
        }),
    };

    let mut config = serde_json::json!({
        "logConfig": {
            "logLevel": 1,
            "logPath": log_path
        },
        "cacheConfig": {
            "cacheType": "file",
            "cacheDir": image_cache.remote_blocks_dir,
            "cacheSizeGB": image_cache.remote_blocks_size_gb,
            "openEvictIdleSecs": image_cache.open_evict_idle_secs,
            "refillSize": image_cache.remote_blocks_refill_size,
            "blockSize": 65536
        },
        "credentialFilePath": credential_file_path,
        "credentialConfig": credential_config,
        "ioEngine": 0,
        "download": download,
        "p2pConfig": p2p_config,
        "enableAudit": false,
        "registryFsVersion": "v2",
        "remoteIoWorkers": app_config.ublk.overlaybd.remote_io_workers,
        "upperDirectIo": app_config.ublk.overlaybd.upper_direct_io,
        "decompressWorkers": app_config.ublk.overlaybd.decompress_workers,
    });

    if app_config.snapshot.repository_backend == SnapshotRepositoryBackendKind::Oss {
        let oss_config = app_config
            .backend
            .oss
            .as_ref()
            .context("backend.oss config is required when snapshot.repository_backend = oss")?;
        config["ossConfig"] = overlaybd_runtime_oss_config(oss_config)?;
    }

    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)
            .with_context(|| format!("create config parent dir {}", parent.display()))?;
    }
    let mut raw = serde_json::to_string_pretty(&config)?;
    raw.push('\n');
    std::fs::write(path, raw)
        .with_context(|| format!("write overlaybd global config {}", path.display()))?;
    set_file_mode(path, 0o600)?;
    Ok(())
}

fn overlaybd_credential_fields(credential_path: Option<&Path>) -> (String, serde_json::Value) {
    match credential_path {
        Some(credential_path) => {
            let credential_path = credential_path.to_string_lossy().into_owned();
            (
                credential_path.clone(),
                serde_json::json!({
                    "mode": "file",
                    "path": credential_path,
                    "timeout": 5
                }),
            )
        }
        None => (
            String::new(),
            serde_json::json!({"mode": "", "path": "", "timeout": 1}),
        ),
    }
}

fn overlaybd_runtime_oss_config(oss: &OssBackendConfig) -> Result<serde_json::Value> {
    let credential_source = credential_source_from_fields(
        CredentialFields {
            access_key_id: oss.access_key_id.as_deref(),
            secret_access_key: oss.access_key_secret.as_deref(),
            security_token: oss.security_token.as_deref(),
            credential_process: oss.credential_process.as_deref(),
        },
        CredentialSourceOptions {
            scope: "backend.oss",
            allow_anonymous: false,
            required_access_key_id_label: "backend.oss.access_key_id",
            required_secret_access_key_label: "backend.oss.access_key_secret",
        },
    )?;
    let region = oss
        .region
        .as_deref()
        .map(str::trim)
        .filter(|region| !region.is_empty())
        .context("backend.oss.region must be set when generating overlaybd OSS config")?;
    let endpoint = oss.endpoint.trim();
    let addressing_style = match oss.addressing_style {
        Some(OssAddressingStyle::Path) => "path",
        Some(OssAddressingStyle::Virtual) => "virtual",
        None => "",
    };

    let mut config = serde_json::json!({
        "enable": true,
        "defaultRegion": region,
        "defaultEndpoint": endpoint,
        // Empty string means the overlaybd runtime auto-detects the style per
        // endpoint, matching the snapshot repository client's behavior.
        "defaultAddressingStyle": addressing_style,
    });

    match credential_source {
        CredentialSource::Static(credential) => {
            config["accessKeyId"] = credential.access_key_id.into();
            config["secretAccessKey"] = credential.secret_access_key.into();
            config["securityToken"] = credential.security_token.unwrap_or_default().into();
            config["credentialProcess"] = "".into();
        }
        CredentialSource::Process { command } => {
            config["accessKeyId"] = "".into();
            config["secretAccessKey"] = "".into();
            config["securityToken"] = "".into();
            config["credentialProcess"] = command.into();
        }
        CredentialSource::Anonymous => {
            bail!("backend.oss requires non-anonymous credentials");
        }
    }
    Ok(config)
}

/// Detect a docker-config-format credential file the overlaybd runtime can
/// reuse via `credentialConfig.mode=file`. Returns `None` when no obvious file
/// is present — registry auth then falls back to anonymous, which is fine for
/// public registries.
fn detect_docker_credential_config() -> Option<PathBuf> {
    let candidates = [
        std::env::var_os("DOCKER_CONFIG")
            .map(PathBuf::from)
            .map(|p| p.join("config.json")),
        std::env::var_os("HOME")
            .map(PathBuf::from)
            .map(|p| p.join(".docker/config.json")),
    ];
    candidates.into_iter().flatten().find(|p| p.is_file())
}

#[cfg(test)]
mod tests {
    use super::{
        bundled_manifest, ensure_firecracker, ensure_kernel, ensure_legacy_tools_drive,
        ensure_tools, file_exists_nonempty, install_windows_envd, overlaybd_credential_fields,
        overlaybd_runtime_oss_config, validate_explicit_file, validate_windows_envd,
        version_output_mentions_exact_token, write_generated_overlaybd_global_configs,
        WINDOWS_BAKE_TOOLS,
    };
    use overlaybd::config::{load_global_config, DownloadConfig};

    use crate::cfg::{
        AppConfig, MemorySnapshotConfig, OssBackendConfig, UblkOverlaybdTomlConfig, UblkTomlConfig,
    };

    fn windows_envd_archive(path: &std::path::Path, tools: &[&str]) -> anyhow::Result<()> {
        let mut builder = tar::Builder::new(flate2::write::GzEncoder::new(
            std::fs::File::create(path)?,
            flate2::Compression::fast(),
        ));
        let mut add = |name: &str, mode: u32| -> anyhow::Result<()> {
            let mut header = tar::Header::new_gnu();
            header.set_size(4);
            header.set_mode(mode);
            header.set_cksum();
            builder.append_data(&mut header, name, &b"data"[..])?;
            Ok(())
        };
        add("envd.exe", 0o644)?;
        for tool in tools {
            add(&format!("bake-tools/{tool}"), 0o755)?;
        }
        builder.into_inner()?.finish()?;
        Ok(())
    }

    #[test]
    fn windows_envd_archive_replaces_an_incomplete_install() -> anyhow::Result<()> {
        let temp = tempfile::tempdir()?;
        let root = temp.path().join("windows-envd/v1");
        // An earlier install that has only the agent.
        std::fs::create_dir_all(&root)?;
        std::fs::write(root.join("envd.exe"), b"old")?;
        assert!(validate_windows_envd(&root).is_err());

        let archive = temp.path().join("windows-envd.tgz");
        windows_envd_archive(&archive, &WINDOWS_BAKE_TOOLS)?;
        install_windows_envd(&archive, &root)?;
        validate_windows_envd(&root)?;
        assert_eq!(std::fs::read(root.join("envd.exe"))?, b"data");
        let tool = root.join("bake-tools/aenv-reg-set");
        assert!(tool.is_file());
        std::fs::write(&tool, b"")?;
        assert!(validate_windows_envd(&root)
            .unwrap_err()
            .to_string()
            .contains("aenv-reg-set"));
        Ok(())
    }

    #[test]
    fn windows_envd_archive_without_every_tool_is_rejected() -> anyhow::Result<()> {
        let temp = tempfile::tempdir()?;
        let root = temp.path().join("windows-envd/v1");
        let archive = temp.path().join("windows-envd.tgz");
        windows_envd_archive(&archive, &WINDOWS_BAKE_TOOLS[..4])?;
        let error = install_windows_envd(&archive, &root).unwrap_err();
        assert!(error.to_string().contains("ntfsls"), "{error:#}");
        assert!(!root.exists());
        Ok(())
    }

    fn sample_oss_config() -> OssBackendConfig {
        OssBackendConfig {
            endpoint: " https://oss-cn-hangzhou.aliyuncs.com ".to_string(),
            bucket: " demo-bucket ".to_string(),
            prefix: Some(" snapshots ".to_string()),
            credential_process: None,
            access_key_id: Some(" ak ".to_string()),
            access_key_secret: Some(" sk ".to_string()),
            security_token: Some(" token ".to_string()),
            region: Some(" cn-hangzhou ".to_string()),
            addressing_style: None,
            cache_max_size_gb: Some(4),
            upload_concurrency: None,
        }
    }

    fn app_config_with_overlaybd_global_configs(
        root: &std::path::Path,
        rootfs_global: std::path::PathBuf,
        mem_global: std::path::PathBuf,
    ) -> AppConfig {
        AppConfig {
            deps_path: root.to_path_buf(),
            ublk: UblkTomlConfig {
                daemon_binary_path: None,
                daemon_log_path: None,
                overlaybd: UblkOverlaybdTomlConfig {
                    global_config_path: rootfs_global,
                    ..Default::default()
                },
                ..UblkTomlConfig::default()
            },
            memory_snapshot: MemorySnapshotConfig {
                overlaybd_global_config_path: mem_global,
                ..Default::default()
            },
            ..AppConfig::default()
        }
    }

    fn write_minimal_global_config(path: &std::path::Path) {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).expect("create parent");
        }
        std::fs::write(
            path,
            r#"{"p2pConfig":{"enable":false,"address":"http://old"},"registryFsVersion":"v2"}"#,
        )
        .expect("write global config");
    }

    fn install_fake_qemu(root: &std::path::Path) {
        for (file, executable) in super::QEMU_RUNTIME_FILES {
            let path = root.join(file);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(&path, b"test").unwrap();
            if executable {
                super::set_executable(&path).unwrap();
            }
        }
    }

    #[tokio::test]
    async fn qemu_reuses_local_assets_without_download() {
        let dir = tempfile::tempdir().unwrap();
        let config = AppConfig {
            deps_path: dir.path().join("deps"),
            ..Default::default()
        };
        let binary = config.resolved_qemu_binary_path();
        install_fake_qemu(binary.parent().unwrap().parent().unwrap());
        let kernel = config.resolved_qemu_kernel_image_path();
        std::fs::create_dir_all(kernel.parent().unwrap()).unwrap();
        std::fs::write(&kernel, b"test kernel").unwrap();

        super::ensure_qemu(&config).await.unwrap();
        super::ensure_qemu_kernel(&config).await.unwrap();

        // An installed runtime missing its firmware is reported, not reused.
        std::fs::remove_file(
            binary
                .parent()
                .unwrap()
                .join("../share/qemu/edk2-x86_64-code.fd"),
        )
        .unwrap();
        let error = super::ensure_qemu(&config).await.unwrap_err();
        assert!(
            format!("{error:#}").contains("edk2-x86_64-code.fd"),
            "{error:#}"
        );
    }

    #[tokio::test]
    async fn stalled_download_fails_instead_of_hanging() {
        use tokio::io::AsyncWriteExt;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            socket
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 1024\r\n\r\npartial")
                .await
                .unwrap();
            std::future::pending::<()>().await;
        });
        let dir = tempfile::tempdir().unwrap();
        let dest = dir.path().join("asset");

        let result = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            super::download_file_with_read_timeout(
                &format!("http://{address}/asset"),
                &dest,
                std::time::Duration::from_millis(200),
            ),
        )
        .await
        .expect("a stalled body must not hang the download");
        assert!(result.is_err());
        assert!(!dest.exists());
        server.abort();
    }

    #[tokio::test]
    async fn qemu_overrides_are_validated_not_downloaded() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = AppConfig {
            deps_path: dir.path().join("deps"),
            ..Default::default()
        };
        config.qemu.binary_path = Some(dir.path().join("missing-qemu"));
        config.qemu.kernel_image_path = Some(dir.path().join("missing-kernel"));
        let error = super::ensure_qemu(&config).await.unwrap_err();
        assert!(error.to_string().contains("qemu.binary_path"), "{error}");
        let error = super::ensure_qemu_kernel(&config).await.unwrap_err();
        assert!(
            error.to_string().contains("qemu.kernel_image_path"),
            "{error}"
        );
        assert!(!config.deps_path.exists());
    }

    #[test]
    fn overlaybd_runtime_oss_config_uses_normalized_semantics() {
        let config = overlaybd_runtime_oss_config(&sample_oss_config())
            .expect("derive overlaybd oss config");

        assert_eq!(config["accessKeyId"], "ak");
        assert_eq!(config["secretAccessKey"], "sk");
        assert_eq!(config["securityToken"], "token");
        assert_eq!(config["credentialProcess"], "");
        assert_eq!(config["defaultRegion"], "cn-hangzhou");
        assert_eq!(
            config["defaultEndpoint"],
            "https://oss-cn-hangzhou.aliyuncs.com"
        );
        assert_eq!(config["defaultAddressingStyle"], "");
    }

    #[test]
    fn overlaybd_runtime_oss_config_propagates_addressing_style() {
        use crate::cfg::OssAddressingStyle;

        let mut oss = sample_oss_config();
        oss.addressing_style = Some(OssAddressingStyle::Virtual);

        let config = overlaybd_runtime_oss_config(&oss).expect("derive overlaybd oss config");
        assert_eq!(config["defaultAddressingStyle"], "virtual");
    }

    #[test]
    fn overlaybd_runtime_oss_config_uses_credential_process_when_configured() {
        let mut oss = sample_oss_config();
        oss.access_key_id = None;
        oss.access_key_secret = None;
        oss.security_token = None;
        oss.credential_process = Some("echo creds".to_string());

        let config = overlaybd_runtime_oss_config(&oss).expect("derive overlaybd oss config");
        assert_eq!(config["accessKeyId"], "");
        assert_eq!(config["credentialProcess"], "echo creds");
    }

    #[test]
    fn overlaybd_runtime_oss_config_rejects_blank_static_credentials() {
        let mut oss = sample_oss_config();
        oss.access_key_id = Some("   ".to_string());

        let err =
            overlaybd_runtime_oss_config(&oss).expect_err("blank static credential should fail");
        assert!(err.to_string().contains("backend.oss.access_key_id"));
    }

    use agentenv_domain::ToolsDriveSource;

    fn fake_tools_source(hex: char) -> ToolsDriveSource {
        let digest = format!("sha256:{}", hex.to_string().repeat(64));
        ToolsDriveSource {
            image_ref: format!("ghcr.io/original/tools@{digest}"),
            manifest_digest: Some(digest),
        }
    }

    fn write_tools_image_fixture(dir: &std::path::Path) -> std::path::PathBuf {
        let layer = dir.join("fake-tools-layer.commit");
        std::fs::write(&layer, b"tools layer").expect("write tools layer");
        let image = dir.join("fake-tools-image.json");
        std::fs::write(
            &image,
            serde_json::to_vec(&serde_json::json!({
                "lowers": [{
                    "file": layer.display().to_string(),
                    "digest": "sha256:layer",
                    "size": 11
                }],
                "download": {"enable": false}
            }))
            .expect("serialize tools image config"),
        )
        .expect("write tools image config");
        image
    }

    async fn fail_tools_resolution(
        request: super::ToolsImageRequest,
    ) -> anyhow::Result<super::ResolvedToolsImage> {
        anyhow::bail!("unexpected tools resolution for {}", request.image_ref)
    }

    #[tokio::test]
    async fn recorded_tools_source_overrides_host_default_registry() -> anyhow::Result<()> {
        let temp = tempfile::tempdir()?;
        let mut config = AppConfig {
            deps_path: temp.path().join("deps"),
            ..AppConfig::default()
        };
        config.tools.url = Some("ghcr.io/host-default/tools:{version}".to_string());
        let source = fake_tools_source('a');
        let recorded = source.clone();
        let fixture = write_tools_image_fixture(temp.path());
        let expected_ref = source.image_ref.clone();
        let prepared =
            super::prepare_tools_image(&config, "0.1.0", Some(&recorded), move |request| {
                let source = source.clone();
                let fixture = fixture.clone();
                async move {
                    assert_eq!(request.image_ref, expected_ref);
                    assert_eq!(request.recorded_source.as_ref(), Some(&source));
                    Ok::<_, anyhow::Error>(super::ResolvedToolsImage {
                        overlaybd_config_path: Some(fixture),
                        source,
                    })
                }
            })
            .await?;
        assert_eq!(prepared.tools_drive_source, Some(recorded.clone()));
        assert!(prepared.image_config_path.is_some());
        let tools_dir = config
            .resolved_tools_drive_path_for_version("0.1.0")?
            .parent()
            .expect("tools directory")
            .to_path_buf();
        assert_eq!(super::read_tools_drive_source(&tools_dir)?, Some(recorded));
        Ok(())
    }

    #[tokio::test]
    async fn legacy_snapshot_without_source_uses_configured_tools_template() -> anyhow::Result<()> {
        let temp = tempfile::tempdir()?;
        let mut config = AppConfig {
            deps_path: temp.path().join("deps"),
            ..AppConfig::default()
        };
        config.tools.url = Some("ghcr.io/legacy/tools:{version}".to_string());
        let fixture = write_tools_image_fixture(temp.path());
        let resolved_source = fake_tools_source('b');
        let fixture_for_closure = fixture.clone();
        let source_for_closure = resolved_source.clone();
        let prepared = super::prepare_tools_image(&config, "0.1.0", None, move |request| {
            let fixture = fixture_for_closure.clone();
            let source = source_for_closure.clone();
            async move {
                assert_eq!(request.image_ref, "ghcr.io/legacy/tools:0.1.0");
                assert!(request.recorded_source.is_none());
                Ok::<_, anyhow::Error>(super::ResolvedToolsImage {
                    overlaybd_config_path: Some(fixture),
                    source,
                })
            }
        })
        .await?;
        let expected_source = ToolsDriveSource {
            image_ref: "ghcr.io/legacy/tools:0.1.0".to_string(),
            manifest_digest: resolved_source.manifest_digest.clone(),
        };
        assert_eq!(prepared.tools_drive_source, Some(expected_source));
        assert!(prepared.image_config_path.is_some());
        Ok(())
    }

    #[tokio::test]
    async fn fresh_launch_does_not_reuse_another_registry_cache() -> anyhow::Result<()> {
        let temp = tempfile::tempdir()?;
        let mut config = AppConfig {
            deps_path: temp.path().join("deps"),
            ..AppConfig::default()
        };
        config.tools.url = Some("ghcr.io/registry-a/tools:{version}".to_string());
        let digest_a = format!("sha256:{}", "a".repeat(64));
        let recorded = ToolsDriveSource {
            image_ref: "ghcr.io/registry-a/tools:0.1.0".to_string(),
            manifest_digest: Some(digest_a.clone()),
        };
        let resolved_a = ToolsDriveSource {
            image_ref: format!("ghcr.io/registry-a/tools@{digest_a}"),
            manifest_digest: Some(digest_a.clone()),
        };
        let fixture_a = write_tools_image_fixture(temp.path());
        let prepared_a =
            super::prepare_tools_image(&config, "0.1.0", Some(&recorded), move |request| {
                let fixture = fixture_a.clone();
                let source = resolved_a.clone();
                async move {
                    assert_eq!(request.image_ref, "ghcr.io/registry-a/tools:0.1.0");
                    Ok::<_, anyhow::Error>(super::ResolvedToolsImage {
                        overlaybd_config_path: Some(fixture),
                        source,
                    })
                }
            })
            .await?;
        assert_eq!(prepared_a.tools_drive_source, Some(recorded.clone()));
        let image_path = prepared_a
            .image_config_path
            .clone()
            .expect("prepared image path");
        let image_bytes = std::fs::read(&image_path)?;
        let tools_dir = config
            .resolved_tools_drive_path_for_version("0.1.0")?
            .parent()
            .expect("tools directory")
            .to_path_buf();

        config.tools.url = Some("ghcr.io/registry-b/tools:{version}".to_string());
        let digest_b = format!("sha256:{}", "b".repeat(64));
        let resolved_b = ToolsDriveSource {
            image_ref: format!("ghcr.io/registry-b/tools@{digest_b}"),
            manifest_digest: Some(digest_b.clone()),
        };
        let fixture_b = write_tools_image_fixture(temp.path());
        let expected_ref = "ghcr.io/registry-b/tools:0.1.0".to_string();
        let expected_ref_for_closure = expected_ref.clone();
        let error = super::prepare_tools_image(&config, "0.1.0", None, move |request| {
            let fixture = fixture_b.clone();
            let source = resolved_b.clone();
            async move {
                assert_eq!(request.image_ref, expected_ref_for_closure);
                assert!(request.recorded_source.is_none());
                Ok::<_, anyhow::Error>(super::ResolvedToolsImage {
                    overlaybd_config_path: Some(fixture),
                    source,
                })
            }
        })
        .await
        .expect_err("conflicting content under the same version must not replace the cache");
        assert!(
            format!("{error:#}").contains("versions are immutable"),
            "{error:#}"
        );
        assert_eq!(std::fs::read(&image_path)?, image_bytes);
        assert_eq!(
            super::read_tools_drive_origin(&tools_dir)?,
            Some(super::ToolsDriveOrigin::Oci {
                image_ref: recorded.image_ref.clone(),
                manifest_digest: recorded.manifest_digest.clone(),
                aliases: Vec::new(),
            })
        );

        let resolved_same = ToolsDriveSource {
            image_ref: format!("ghcr.io/registry-b/tools@{digest_a}"),
            manifest_digest: Some(digest_a.clone()),
        };
        let fixture_same = write_tools_image_fixture(temp.path());
        let expected_ref_same = "ghcr.io/registry-b/tools:0.1.0".to_string();
        let expected_ref_same_for_closure = expected_ref_same.clone();
        let prepared_b = super::prepare_tools_image(&config, "0.1.0", None, move |request| {
            let fixture = fixture_same.clone();
            let source = resolved_same.clone();
            async move {
                assert_eq!(request.image_ref, expected_ref_same_for_closure);
                Ok::<_, anyhow::Error>(super::ResolvedToolsImage {
                    overlaybd_config_path: Some(fixture),
                    source,
                })
            }
        })
        .await?;
        let expected_source = ToolsDriveSource {
            image_ref: expected_ref_same.clone(),
            manifest_digest: Some(digest_a.clone()),
        };
        assert_eq!(prepared_b.tools_drive_source, Some(expected_source.clone()));
        assert_eq!(
            prepared_b.image_config_path.as_deref(),
            Some(image_path.as_path())
        );
        assert_eq!(std::fs::read(&image_path)?, image_bytes);
        assert_eq!(
            super::read_tools_drive_origin(&tools_dir)?,
            Some(super::ToolsDriveOrigin::Oci {
                image_ref: expected_ref_same,
                manifest_digest: Some(digest_a.clone()),
                aliases: vec![recorded.image_ref.clone()],
            })
        );
        let reused =
            super::prepare_tools_image(&config, "0.1.0", None, fail_tools_resolution).await?;
        assert_eq!(reused.tools_drive_source, Some(expected_source));
        assert_eq!(
            reused.image_config_path.as_deref(),
            Some(image_path.as_path())
        );
        let digestless_a = ToolsDriveSource {
            image_ref: recorded.image_ref.clone(),
            manifest_digest: None,
        };
        let restored_a = super::prepare_tools_image(
            &config,
            "0.1.0",
            Some(&digestless_a),
            fail_tools_resolution,
        )
        .await?;
        assert_eq!(
            restored_a.tools_drive_source,
            Some(ToolsDriveSource {
                image_ref: recorded.image_ref,
                manifest_digest: Some(digest_a),
            })
        );
        assert_eq!(
            restored_a.image_config_path.as_deref(),
            Some(image_path.as_path())
        );
        Ok(())
    }

    #[tokio::test]
    async fn fresh_launch_conflicting_tracked_ext4_cache_is_rejected_without_mutation(
    ) -> anyhow::Result<()> {
        let temp = tempfile::tempdir()?;
        let mut config = AppConfig {
            deps_path: temp.path().join("deps"),
            ..AppConfig::default()
        };
        let tools_path = config.resolved_tools_drive_path_for_version("0.1.0")?;
        let tools_dir = tools_path.parent().expect("tools directory").to_path_buf();
        std::fs::create_dir_all(&tools_dir)?;
        std::fs::write(&tools_path, b"registry a ext4")?;
        let digest_a = format!("sha256:{}", "a".repeat(64));
        super::write_tools_drive_origin(
            &tools_dir,
            &super::ToolsDriveOrigin::Oci {
                image_ref: "ghcr.io/registry-a/tools:0.1.0".to_string(),
                manifest_digest: Some(digest_a.clone()),
                aliases: Vec::new(),
            },
        )?;
        config.tools.url = Some("ghcr.io/registry-b/tools:{version}".to_string());
        let digest_b = format!("sha256:{}", "b".repeat(64));
        let resolved_b = ToolsDriveSource {
            image_ref: format!("ghcr.io/registry-b/tools@{digest_b}"),
            manifest_digest: Some(digest_b.clone()),
        };
        let fixture_b = write_tools_image_fixture(temp.path());
        let expected_ref = "ghcr.io/registry-b/tools:0.1.0".to_string();
        let expected_ref_for_closure = expected_ref.clone();
        let error = super::prepare_tools_image(&config, "0.1.0", None, move |request| {
            let fixture = fixture_b.clone();
            let source = resolved_b.clone();
            async move {
                assert_eq!(request.image_ref, expected_ref_for_closure);
                Ok::<_, anyhow::Error>(super::ResolvedToolsImage {
                    overlaybd_config_path: Some(fixture),
                    source,
                })
            }
        })
        .await
        .expect_err("conflicting tracked ext4 cache must not be replaced");
        assert!(
            format!("{error:#}").contains("versions are immutable"),
            "{error:#}"
        );
        assert_eq!(std::fs::read(&tools_path)?, b"registry a ext4");
        assert!(!tools_path.with_file_name("image.json").exists());
        assert_eq!(
            super::read_tools_drive_origin(&tools_dir)?,
            Some(super::ToolsDriveOrigin::Oci {
                image_ref: "ghcr.io/registry-a/tools:0.1.0".to_string(),
                manifest_digest: Some(digest_a),
                aliases: Vec::new(),
            })
        );
        Ok(())
    }

    #[tokio::test]
    async fn fresh_launch_rejects_conflicting_oci_source_after_local_drive_override_is_removed(
    ) -> anyhow::Result<()> {
        let temp = tempfile::tempdir()?;
        let local_tools = temp.path().join("local-tools.ext4");
        std::fs::write(&local_tools, b"local tools")?;
        let mut config = AppConfig {
            deps_path: temp.path().join("deps"),
            ..AppConfig::default()
        };
        config.tools.drive_path = Some(local_tools);
        config.tools.version = Some("0.1.0".to_string());
        let prepared =
            super::prepare_tools_image(&config, "0.1.0", None, fail_tools_resolution).await?;
        assert!(prepared.tools_drive_source.is_none());
        let tools_path = config.resolved_tools_drive_path_for_version("0.1.0")?;
        let tools_dir = tools_path.parent().expect("tools directory").to_path_buf();
        assert!(tools_path.is_file());

        config.tools.drive_path = None;
        config.tools.url = Some("ghcr.io/registry-b/tools:{version}".to_string());
        let error = super::prepare_tools_image(&config, "0.1.0", None, fail_tools_resolution)
            .await
            .expect_err("switching an existing local drive cache to OCI must conflict");
        assert!(
            format!("{error:#}").contains("versions are immutable"),
            "{error:#}"
        );
        assert!(
            format!("{error:#}").contains("local tools.drive_path"),
            "{error:#}"
        );
        assert_eq!(std::fs::read(&tools_path)?, b"local tools");
        assert!(!tools_path.with_file_name("image.json").exists());
        assert_eq!(
            super::read_tools_drive_origin(&tools_dir)?,
            Some(super::ToolsDriveOrigin::Local)
        );

        let restored = super::prepare_tools_image_with_mode(
            &config,
            "0.1.0",
            None,
            super::ToolsDriveMode::Restore,
            fail_tools_resolution,
        )
        .await?;
        assert!(restored.tools_drive_source.is_none());
        assert!(restored.image_config_path.is_none());
        assert_eq!(std::fs::read(&tools_path)?, b"local tools");
        Ok(())
    }

    #[tokio::test]
    async fn source_less_restore_installs_configured_local_drive_on_empty_cache(
    ) -> anyhow::Result<()> {
        let temp = tempfile::tempdir()?;
        let local_tools = temp.path().join("local-tools.ext4");
        std::fs::write(&local_tools, b"local tools")?;
        let mut config = AppConfig {
            deps_path: temp.path().join("deps"),
            ..AppConfig::default()
        };
        config.tools.drive_path = Some(local_tools);
        config.tools.version = Some("0.1.0".to_string());
        let tools_path = config.resolved_tools_drive_path_for_version("0.1.0")?;
        let tools_dir = tools_path.parent().expect("tools directory").to_path_buf();
        assert!(!tools_path.exists());

        let restored = super::prepare_tools_image_with_mode(
            &config,
            "0.1.0",
            None,
            super::ToolsDriveMode::Restore,
            fail_tools_resolution,
        )
        .await?;
        assert!(restored.tools_drive_source.is_none());
        assert!(restored.image_config_path.is_none());
        assert_eq!(std::fs::read(&tools_path)?, b"local tools");
        assert_eq!(
            super::read_tools_drive_origin(&tools_dir)?,
            Some(super::ToolsDriveOrigin::Local)
        );
        Ok(())
    }

    #[tokio::test]
    async fn legacy_local_drive_restore_keeps_cache_when_host_default_version_changes(
    ) -> anyhow::Result<()> {
        let temp = tempfile::tempdir()?;
        let local_tools = temp.path().join("local-tools.ext4");
        std::fs::write(&local_tools, b"local tools")?;
        let mut config = AppConfig {
            deps_path: temp.path().join("deps"),
            ..AppConfig::default()
        };
        config.tools.drive_path = Some(local_tools);
        config.tools.version = Some("0.1.0".to_string());
        let prepared =
            super::prepare_tools_image(&config, "0.1.0", None, fail_tools_resolution).await?;
        assert!(prepared.tools_drive_source.is_none());
        let tools_path = config.resolved_tools_drive_path_for_version("0.1.0")?;
        let tools_dir = tools_path.parent().expect("tools directory").to_path_buf();
        assert!(tools_path.is_file());

        config.tools.version = Some("0.2.0".to_string());
        config.tools.drive_path = None;
        config.tools.url = Some("ghcr.io/registry-v2/tools:{version}".to_string());
        let restored = super::prepare_tools_image_with_mode(
            &config,
            "0.1.0",
            None,
            super::ToolsDriveMode::Restore,
            fail_tools_resolution,
        )
        .await?;
        assert!(restored.tools_drive_source.is_none());
        assert!(restored.image_config_path.is_none());
        assert_eq!(std::fs::read(&tools_path)?, b"local tools");
        assert_eq!(
            super::read_tools_drive_origin(&tools_dir)?,
            Some(super::ToolsDriveOrigin::Local)
        );
        Ok(())
    }

    #[tokio::test]
    async fn source_less_restore_keeps_local_drive_when_override_is_removed() -> anyhow::Result<()>
    {
        let temp = tempfile::tempdir()?;
        let local_tools = temp.path().join("local-tools.ext4");
        std::fs::write(&local_tools, b"local tools")?;
        let mut config = AppConfig {
            deps_path: temp.path().join("deps"),
            ..AppConfig::default()
        };
        config.tools.drive_path = Some(local_tools);
        config.tools.version = Some("0.1.0".to_string());
        let prepared =
            super::prepare_tools_image(&config, "0.1.0", None, fail_tools_resolution).await?;
        assert!(prepared.tools_drive_source.is_none());
        let tools_path = config.resolved_tools_drive_path_for_version("0.1.0")?;
        let tools_dir = tools_path.parent().expect("tools directory").to_path_buf();
        assert!(tools_path.is_file());

        config.tools.drive_path = None;
        config.tools.url = Some("ghcr.io/registry-b/tools:{version}".to_string());
        let restored = super::prepare_tools_image_with_mode(
            &config,
            "0.1.0",
            None,
            super::ToolsDriveMode::Restore,
            fail_tools_resolution,
        )
        .await?;
        assert!(restored.tools_drive_source.is_none());
        assert!(restored.image_config_path.is_none());
        assert_eq!(std::fs::read(&tools_path)?, b"local tools");
        assert_eq!(
            super::read_tools_drive_origin(&tools_dir)?,
            Some(super::ToolsDriveOrigin::Local)
        );
        Ok(())
    }

    #[tokio::test]
    async fn local_drive_path_rejects_tracked_oci_image_cache_before_mutation() -> anyhow::Result<()>
    {
        let temp = tempfile::tempdir()?;
        let local_tools = temp.path().join("local-tools.ext4");
        std::fs::write(&local_tools, b"local tools")?;
        let mut config = AppConfig {
            deps_path: temp.path().join("deps"),
            ..AppConfig::default()
        };
        config.tools.drive_path = Some(local_tools);
        config.tools.version = Some("0.1.0".to_string());
        let tools_path = config.resolved_tools_drive_path_for_version("0.1.0")?;
        let tools_dir = tools_path.parent().expect("tools directory").to_path_buf();
        let image_path = tools_path.with_file_name("image.json");
        std::fs::create_dir_all(&tools_dir)?;
        std::fs::write(&image_path, b"oci image")?;
        let digest_a = format!("sha256:{}", "a".repeat(64));
        super::write_tools_drive_origin(
            &tools_dir,
            &super::ToolsDriveOrigin::Oci {
                image_ref: "ghcr.io/registry-a/tools:0.1.0".to_string(),
                manifest_digest: Some(digest_a.clone()),
                aliases: Vec::new(),
            },
        )?;

        let error = super::prepare_tools_image(&config, "0.1.0", None, fail_tools_resolution)
            .await
            .expect_err("tracked OCI image cache must not be overwritten by local drive");
        assert!(format!("{error:#}").contains("image-backed"), "{error:#}");
        assert_eq!(std::fs::read(&image_path)?, b"oci image");
        assert!(!tools_path.exists());
        assert_eq!(
            super::read_tools_drive_origin(&tools_dir)?,
            Some(super::ToolsDriveOrigin::Oci {
                image_ref: "ghcr.io/registry-a/tools:0.1.0".to_string(),
                manifest_digest: Some(digest_a),
                aliases: Vec::new(),
            })
        );
        Ok(())
    }

    #[tokio::test]
    async fn local_drive_path_rejects_legacy_image_cache_before_mutation() -> anyhow::Result<()> {
        let temp = tempfile::tempdir()?;
        let local_tools = temp.path().join("local-tools.ext4");
        std::fs::write(&local_tools, b"local tools")?;
        let mut config = AppConfig {
            deps_path: temp.path().join("deps"),
            ..AppConfig::default()
        };
        config.tools.drive_path = Some(local_tools);
        config.tools.version = Some("0.1.0".to_string());
        let tools_path = config.resolved_tools_drive_path_for_version("0.1.0")?;
        let tools_dir = tools_path.parent().expect("tools directory").to_path_buf();
        let image_path = tools_path.with_file_name("image.json");
        std::fs::create_dir_all(&tools_dir)?;
        std::fs::write(&image_path, b"legacy image")?;

        let error = super::prepare_tools_image(&config, "0.1.0", None, fail_tools_resolution)
            .await
            .expect_err("legacy image cache must not be overwritten by local drive");
        assert!(
            format!("{error:#}").contains("legacy image.json"),
            "{error:#}"
        );
        assert_eq!(std::fs::read(&image_path)?, b"legacy image");
        assert!(!tools_path.exists());
        assert_eq!(super::read_tools_drive_origin(&tools_dir)?, None);
        Ok(())
    }

    #[tokio::test]
    async fn recorded_tools_source_reuses_verified_cache_without_resolving() -> anyhow::Result<()> {
        let temp = tempfile::tempdir()?;
        let config = AppConfig {
            deps_path: temp.path().join("deps"),
            ..AppConfig::default()
        };
        let tools_path = config.resolved_tools_drive_path_for_version("0.1.0")?;
        let tools_dir = tools_path.parent().expect("tools directory");
        std::fs::create_dir_all(tools_dir)?;
        let image_path = tools_path.with_file_name("image.json");
        std::fs::write(&image_path, b"{}")?;
        let cached = fake_tools_source('c');
        let recorded = ToolsDriveSource {
            image_ref: format!(
                "ghcr.io/mirror/tools@{}",
                cached.manifest_digest.as_deref().expect("digest")
            ),
            manifest_digest: cached.manifest_digest.clone(),
        };
        assert_ne!(cached.image_ref, recorded.image_ref);
        super::write_tools_drive_source(tools_dir, &cached)?;

        let prepared =
            super::prepare_tools_image(&config, "0.1.0", Some(&recorded), fail_tools_resolution)
                .await?;

        assert_eq!(prepared.tools_drive_source, Some(recorded));
        assert_eq!(
            prepared.image_config_path.as_deref(),
            Some(image_path.as_path())
        );
        Ok(())
    }

    #[tokio::test]
    async fn digestless_recorded_tag_reuses_cache_with_pinned_reference() -> anyhow::Result<()> {
        let temp = tempfile::tempdir()?;
        let config = AppConfig {
            deps_path: temp.path().join("deps"),
            ..AppConfig::default()
        };
        let recorded = ToolsDriveSource {
            image_ref: "ghcr.io/example/tools:0.1.0".to_string(),
            manifest_digest: None,
        };
        let digest = format!("sha256:{}", "c".repeat(64));
        let resolved_source = ToolsDriveSource {
            image_ref: format!("ghcr.io/example/tools@{digest}"),
            manifest_digest: Some(digest.clone()),
        };
        let expected_source = ToolsDriveSource {
            image_ref: recorded.image_ref.clone(),
            manifest_digest: Some(digest),
        };
        let fixture = write_tools_image_fixture(temp.path());
        let resolved_for_closure = resolved_source.clone();
        let prepared =
            super::prepare_tools_image(&config, "0.1.0", Some(&recorded), move |_request| {
                let fixture = fixture.clone();
                let source = resolved_for_closure.clone();
                async move {
                    Ok::<_, anyhow::Error>(super::ResolvedToolsImage {
                        overlaybd_config_path: Some(fixture),
                        source,
                    })
                }
            })
            .await?;
        assert_eq!(prepared.tools_drive_source, Some(expected_source.clone()));

        let prepared_again =
            super::prepare_tools_image(&config, "0.1.0", Some(&recorded), fail_tools_resolution)
                .await?;
        assert_eq!(prepared_again.tools_drive_source, Some(expected_source));
        assert!(prepared_again.image_config_path.is_some());
        Ok(())
    }

    #[tokio::test]
    async fn failed_source_publish_leaves_no_reusable_tools_cache() -> anyhow::Result<()> {
        let temp = tempfile::tempdir()?;
        let config = AppConfig {
            deps_path: temp.path().join("deps"),
            ..AppConfig::default()
        };
        let tools_path = config.resolved_tools_drive_path_for_version("0.1.0")?;
        let tools_dir = tools_path.parent().expect("tools directory").to_path_buf();
        let source_path = tools_dir.join("tools_drive_source.json");
        let source_a = fake_tools_source('a');
        let source_a_closure = source_a.clone();
        let fixture_a = write_tools_image_fixture(temp.path());
        let source_path_for_closure = source_path.clone();
        let error =
            super::prepare_tools_image(&config, "0.1.0", Some(&source_a), move |_request| {
                let fixture = fixture_a.clone();
                let source = source_a_closure.clone();
                let source_path = source_path_for_closure.clone();
                async move {
                    std::fs::create_dir_all(source_path.parent().expect("tools directory"))
                        .expect("create tools directory");
                    std::fs::create_dir(&source_path).expect("block sidecar publication");
                    Ok::<_, anyhow::Error>(super::ResolvedToolsImage {
                        overlaybd_config_path: Some(fixture),
                        source,
                    })
                }
            })
            .await
            .expect_err("sidecar publish failure must fail");
        assert!(
            format!("{error:#}").contains("publish tools drive origin"),
            "{error:#}"
        );
        let image_path = tools_path.with_file_name("image.json");
        assert!(
            !image_path.exists(),
            "image must not be published before provenance"
        );

        std::fs::remove_dir(&source_path)?;
        let source_b = fake_tools_source('b');
        let source_b_closure = source_b.clone();
        let fixture_b = write_tools_image_fixture(temp.path());
        let prepared =
            super::prepare_tools_image(&config, "0.1.0", Some(&source_b), move |_request| {
                let fixture = fixture_b.clone();
                let source = source_b_closure.clone();
                async move {
                    Ok::<_, anyhow::Error>(super::ResolvedToolsImage {
                        overlaybd_config_path: Some(fixture),
                        source,
                    })
                }
            })
            .await?;
        assert_eq!(prepared.tools_drive_source, Some(source_b.clone()));
        assert!(image_path.is_file());
        assert_eq!(super::read_tools_drive_source(&tools_dir)?, Some(source_b));
        Ok(())
    }

    #[tokio::test]
    async fn local_drive_path_verifies_existing_cached_ext4_and_preserves_matching_provenance(
    ) -> anyhow::Result<()> {
        let temp = tempfile::tempdir()?;
        let local_tools = temp.path().join("local-tools.ext4");
        std::fs::write(&local_tools, b"local tools")?;
        let mut config = AppConfig {
            deps_path: temp.path().join("deps"),
            ..AppConfig::default()
        };
        config.tools.drive_path = Some(local_tools.clone());
        config.tools.version = Some("0.1.0".to_string());
        let tools_path = config.resolved_tools_drive_path_for_version("0.1.0")?;
        let tools_dir = tools_path.parent().expect("tools directory").to_path_buf();
        std::fs::create_dir_all(&tools_dir)?;
        std::fs::write(&tools_path, b"registry tools")?;
        let cached_source = fake_tools_source('f');
        super::write_tools_drive_source(&tools_dir, &cached_source)?;

        let error = super::prepare_tools_image(&config, "0.1.0", None, fail_tools_resolution)
            .await
            .expect_err("mismatched local source must not reuse cached ext4");
        assert!(format!("{error:#}").contains("conflicts"), "{error:#}");
        assert_eq!(
            super::read_tools_drive_source(&tools_dir)?,
            Some(cached_source.clone())
        );

        std::fs::write(&local_tools, b"registry tools")?;
        let prepared =
            super::prepare_tools_image(&config, "0.1.0", None, fail_tools_resolution).await?;
        assert!(prepared.tools_drive_source.is_none());
        assert!(prepared.image_config_path.is_none());
        assert_eq!(
            super::read_tools_drive_source(&tools_dir)?,
            Some(cached_source.clone())
        );
        let restored = super::prepare_tools_image_with_mode(
            &config,
            "0.1.0",
            Some(&cached_source),
            super::ToolsDriveMode::Restore,
            fail_tools_resolution,
        )
        .await?;
        assert_eq!(restored.tools_drive_source, Some(cached_source));
        assert!(restored.image_config_path.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn recorded_oci_request_rejects_local_origin_cache() -> anyhow::Result<()> {
        let temp = tempfile::tempdir()?;
        let local_tools = temp.path().join("local-tools.ext4");
        std::fs::write(&local_tools, b"local tools")?;
        let mut config = AppConfig {
            deps_path: temp.path().join("deps"),
            ..AppConfig::default()
        };
        config.tools.drive_path = Some(local_tools);
        config.tools.version = Some("0.1.0".to_string());
        let prepared =
            super::prepare_tools_image(&config, "0.1.0", None, fail_tools_resolution).await?;
        assert!(prepared.tools_drive_source.is_none());
        let tools_dir = config
            .resolved_tools_drive_path_for_version("0.1.0")?
            .parent()
            .expect("tools directory")
            .to_path_buf();
        assert_eq!(
            super::read_tools_drive_origin(&tools_dir)?,
            Some(super::ToolsDriveOrigin::Local)
        );

        config.tools.drive_path = None;
        let recorded = fake_tools_source('a');
        let error =
            super::prepare_tools_image(&config, "0.1.0", Some(&recorded), fail_tools_resolution)
                .await
                .expect_err("recorded OCI source must not accept a local tools drive cache");
        assert!(
            format!("{error:#}").contains("local tools.drive_path"),
            "{error:#}"
        );
        assert_eq!(
            super::read_tools_drive_origin(&tools_dir)?,
            Some(super::ToolsDriveOrigin::Local)
        );
        Ok(())
    }

    #[tokio::test]
    async fn cached_tools_source_digest_mismatch_is_rejected() -> anyhow::Result<()> {
        let temp = tempfile::tempdir()?;
        let config = AppConfig {
            deps_path: temp.path().join("deps"),
            ..AppConfig::default()
        };
        let tools_path = config.resolved_tools_drive_path_for_version("0.1.0")?;
        let tools_dir = tools_path.parent().expect("tools directory");
        std::fs::create_dir_all(tools_dir)?;
        std::fs::write(tools_path.with_file_name("image.json"), b"{}")?;
        super::write_tools_drive_source(tools_dir, &fake_tools_source('c'))?;
        let recorded = fake_tools_source('d');

        let error =
            super::prepare_tools_image(&config, "0.1.0", Some(&recorded), fail_tools_resolution)
                .await
                .expect_err("digest mismatch on cached tools drive must fail");
        assert!(
            format!("{error:#}").contains("manifest digest"),
            "{error:#}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn legacy_cached_tools_drive_without_source_metadata_stays_reusable() -> anyhow::Result<()>
    {
        let temp = tempfile::tempdir()?;
        let config = AppConfig {
            deps_path: temp.path().join("deps"),
            ..AppConfig::default()
        };
        let tools_path = config.resolved_tools_drive_path_for_version("0.1.0")?;
        let tools_dir = tools_path.parent().expect("tools directory");
        std::fs::create_dir_all(tools_dir)?;
        let image_path = tools_path.with_file_name("image.json");
        std::fs::write(&image_path, b"{}")?;
        let recorded = fake_tools_source('e');

        let prepared =
            super::prepare_tools_image(&config, "0.1.0", Some(&recorded), fail_tools_resolution)
                .await?;
        assert_eq!(prepared.tools_drive_source, Some(recorded));
        assert_eq!(
            prepared.image_config_path.as_deref(),
            Some(image_path.as_path())
        );
        Ok(())
    }

    #[tokio::test]
    async fn resolved_tools_source_must_match_recorded_manifest_digest() -> anyhow::Result<()> {
        let temp = tempfile::tempdir()?;
        let config = AppConfig {
            deps_path: temp.path().join("deps"),
            ..AppConfig::default()
        };
        let recorded = fake_tools_source('a');
        let resolved_source = fake_tools_source('b');
        let fixture = write_tools_image_fixture(temp.path());
        let error =
            super::prepare_tools_image(&config, "0.1.0", Some(&recorded), move |_request| {
                let fixture = fixture.clone();
                let source = resolved_source.clone();
                async move {
                    Ok::<_, anyhow::Error>(super::ResolvedToolsImage {
                        overlaybd_config_path: Some(fixture),
                        source,
                    })
                }
            })
            .await
            .expect_err("resolved digest mismatch must fail");
        assert!(
            format!("{error:#}").contains("manifest digest"),
            "{error:#}"
        );
        assert!(!config
            .resolved_tools_drive_path_for_version("0.1.0")?
            .with_file_name("image.json")
            .exists());
        Ok(())
    }

    #[tokio::test]
    async fn explicit_local_tools_drive_does_not_record_an_oci_source() -> anyhow::Result<()> {
        let temp = tempfile::tempdir()?;
        let local_tools = temp.path().join("local-tools.ext4");
        std::fs::write(&local_tools, b"local tools")?;
        let mut config = AppConfig {
            deps_path: temp.path().join("deps"),
            ..AppConfig::default()
        };
        config.tools.drive_path = Some(local_tools);
        config.tools.version = Some("0.1.0".to_string());
        let tools_dir = config
            .resolved_tools_drive_path_for_version("0.1.0")?
            .parent()
            .expect("tools directory")
            .to_path_buf();
        std::fs::create_dir_all(&tools_dir)?;
        super::write_tools_drive_source(&tools_dir, &fake_tools_source('f'))?;

        let prepared =
            super::prepare_tools_image(&config, "0.1.0", None, fail_tools_resolution).await?;

        assert!(prepared.tools_drive_source.is_none());
        assert!(prepared.image_config_path.is_none());
        assert_eq!(
            super::read_tools_drive_origin(&tools_dir)?,
            Some(super::ToolsDriveOrigin::Local)
        );
        assert_eq!(
            std::fs::read(config.resolved_tools_drive_path()?)?,
            b"local tools"
        );
        Ok(())
    }

    #[test]
    fn regctl_version_match_uses_exact_token() {
        assert!(version_output_mentions_exact_token(
            "VCSTag:     v0.11.5\n",
            "v0.11.5"
        ));
        assert!(!version_output_mentions_exact_token(
            "VCSTag:     v0.11.55\n",
            "v0.11.5"
        ));
    }

    #[tokio::test]
    async fn explicit_tools_drive_is_imported_into_its_version_directory() {
        use std::os::unix::fs::PermissionsExt;

        let temp = tempfile::tempdir().expect("tempdir");
        let deps_path = temp.path().join("deps");
        let firecracker = temp.path().join("local-firecracker");
        let kernel = temp.path().join("local-vmlinux");
        let tools = temp.path().join("local-tools.ext4");
        std::fs::write(&firecracker, b"firecracker").expect("write firecracker");
        std::fs::set_permissions(&firecracker, std::fs::Permissions::from_mode(0o755))
            .expect("make firecracker executable");
        std::fs::write(&kernel, b"kernel").expect("write kernel");
        std::fs::write(&tools, b"tools").expect("write tools");

        let mut config = AppConfig {
            deps_path: deps_path.clone(),
            ..AppConfig::default()
        };
        config.firecracker.binary_path = Some(firecracker);
        config.kernel.image_path = Some(kernel);
        config.tools.drive_path = Some(tools);
        config.tools.version = Some("0.1.0".to_string());

        ensure_firecracker(&config, bundled_manifest(), "x86_64")
            .await
            .expect("accept explicit firecracker");
        ensure_kernel(&config, bundled_manifest(), "x86_64")
            .await
            .expect("accept explicit kernel");
        tokio::try_join!(
            ensure_legacy_tools_drive(&config, "0.1.0"),
            ensure_legacy_tools_drive(&config, "0.1.0"),
        )
        .expect("concurrent imports of the same tools release");
        ensure_tools(&config).expect("reuse imported tools");

        assert!(!deps_path.join("firecracker").exists());
        assert!(!deps_path.join("kernel").exists());
        assert_eq!(
            std::fs::read(deps_path.join("tools/0.1.0/tools.ext4")).expect("read imported tools"),
            b"tools"
        );
    }

    #[test]
    fn explicit_tools_drive_version_cannot_be_reused_for_different_content() {
        let temp = tempfile::tempdir().expect("tempdir");
        let source = temp.path().join("local-tools.ext4");
        std::fs::write(&source, b"first").expect("write tools source");
        let mut config = AppConfig {
            deps_path: temp.path().join("deps"),
            ..AppConfig::default()
        };
        config.tools.drive_path = Some(source.clone());
        config.tools.version = Some("0.1.0".to_string());

        ensure_tools(&config).expect("install tools drive");
        std::fs::write(&source, b"second").expect("replace tools source");

        let error =
            ensure_tools(&config).expect_err("reusing a version for different content must fail");
        assert!(error.to_string().contains("publish a new version"));
    }

    #[test]
    fn tools_url_requires_a_version_but_defers_download_until_launch() {
        let temp = tempfile::tempdir().expect("tempdir");
        let mut config = AppConfig {
            deps_path: temp.path().join("deps"),
            ..AppConfig::default()
        };
        let tools_path = config
            .resolved_tools_drive_path()
            .expect("resolve manifest tools version");
        std::fs::create_dir_all(tools_path.parent().expect("tools directory"))
            .expect("create tools directory");
        std::fs::write(&tools_path, b"cached tools").expect("write cached tools");
        config.tools.url = Some("registry.unavailable.example/tools:{version}".to_string());

        let error =
            ensure_tools(&config).expect_err("custom tools URL must declare its release version");

        assert!(error.to_string().contains(
            "tools.version is required when tools.drive_path or tools.url is configured"
        ));
        config.tools.version = Some("0.2.0".into());
        ensure_tools(&config).expect("tools are resolved when starting a fresh sandbox");
        assert!(!config.resolved_tools_drive_path().unwrap().exists());
    }

    #[test]
    fn installed_tools_layers_survive_cache_removal_and_bundle_relocation() -> anyhow::Result<()> {
        let temp = tempfile::tempdir()?;
        let cache = temp.path().join("image-cache");
        std::fs::create_dir_all(&cache)?;
        let layer = cache.join("layer.commit");
        std::fs::write(&layer, b"immutable tools layer")?;
        let source = cache.join("image.json");
        std::fs::write(
            &source,
            serde_json::to_vec(&serde_json::json!({
                "lowers": [{"file": layer, "digest": "sha256:tools"}],
                "download": {"enable": false}
            }))?,
        )?;
        let installed = temp.path().join("tools/1.0.0/image.json");
        super::install_tools_image_with_optional_source(&source, &installed, None)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                std::fs::metadata(&installed)?.permissions().mode() & 0o777,
                0o644
            );
        }
        assert!(
            !overlaybd::config::load_image_config(&source)?
                .download_override
                .unwrap()
                .enable
        );
        std::fs::remove_dir_all(cache)?;
        let relocated = temp.path().join("relocated-tools");
        std::fs::rename(installed.parent().unwrap(), &relocated)?;
        let image = overlaybd::config::load_image_config(relocated.join("image.json"))?;
        assert_eq!(
            std::fs::read(&image.lowers[0].file)?,
            b"immutable tools layer"
        );
        assert!(image.download_override.unwrap().enable);
        Ok(())
    }

    #[tokio::test]
    async fn legacy_restore_never_substitutes_the_current_local_tools_version() {
        let temp = tempfile::tempdir().unwrap();
        let source = temp.path().join("current.ext4");
        std::fs::write(&source, b"current tools").unwrap();
        let mut config = AppConfig {
            deps_path: temp.path().join("deps"),
            ..AppConfig::default()
        };
        config.tools.version = Some("0.2.0".into());
        config.tools.drive_path = Some(source);

        let error = ensure_legacy_tools_drive(&config, "0.1.0")
            .await
            .unwrap_err();
        assert!(format!("{error:#}").contains("download legacy tools drive version '0.1.0'"));
        let old_path = config
            .resolved_tools_drive_path_for_version("0.1.0")
            .unwrap();
        assert!(!old_path.exists());

        std::fs::write(&old_path, b"old tools").unwrap();
        ensure_legacy_tools_drive(&config, "0.1.0").await.unwrap();
        assert_eq!(std::fs::read(old_path).unwrap(), b"old tools");
    }

    #[test]
    fn explicit_dependency_validation_rejects_invalid_files() {
        use std::os::unix::fs::PermissionsExt;

        let temp = tempfile::tempdir().expect("tempdir");
        let missing = temp.path().join("missing");
        let err = validate_explicit_file("kernel.image_path", &missing, false)
            .expect_err("missing file must fail");
        assert!(err.to_string().contains("kernel.image_path"));
        assert!(err.to_string().contains(&missing.display().to_string()));

        let directory = temp.path().join("directory");
        std::fs::create_dir(&directory).expect("create directory");
        let err = validate_explicit_file("tools.drive_path", &directory, false)
            .expect_err("directory must fail");
        assert!(err.to_string().contains("not a regular file"));

        let empty = temp.path().join("empty");
        std::fs::write(&empty, []).expect("write empty file");
        let err = validate_explicit_file("kernel.image_path", &empty, false)
            .expect_err("empty file must fail");
        assert!(err.to_string().contains("is an empty file"));

        let non_executable = temp.path().join("firecracker");
        std::fs::write(&non_executable, b"firecracker").expect("write firecracker");
        std::fs::set_permissions(&non_executable, std::fs::Permissions::from_mode(0o644))
            .expect("remove executable bit");
        let err = validate_explicit_file("firecracker.binary_path", &non_executable, true)
            .expect_err("non-executable firecracker must fail");
        assert!(err.to_string().contains("is not executable"));
    }

    #[test]
    fn nonempty_file_check_rejects_directories_and_empty_files() {
        let temp = tempfile::tempdir().expect("tempdir");
        let directory = temp.path().join("directory");
        let empty = temp.path().join("empty");
        let file = temp.path().join("file");
        std::fs::create_dir(&directory).expect("create directory");
        std::fs::write(&empty, []).expect("write empty");
        std::fs::write(&file, b"data").expect("write file");

        assert!(!file_exists_nonempty(&directory));
        assert!(!file_exists_nonempty(&empty));
        assert!(file_exists_nonempty(&file));
    }

    fn read_global_config_value(path: &std::path::Path) -> serde_json::Value {
        serde_json::from_slice(&std::fs::read(path).expect("read generated global config"))
            .expect("parse generated global config")
    }

    #[test]
    fn overlaybd_credential_fields_keep_legacy_and_modern_modes_aligned() {
        let (legacy_path, modern) = overlaybd_credential_fields(None);
        assert!(legacy_path.is_empty());
        assert_eq!(modern["mode"], "");
        assert_eq!(modern["path"], legacy_path);
        assert_eq!(modern["timeout"], 1);

        let path = std::path::Path::new("/tmp/docker-config.json");
        let (legacy_path, modern) = overlaybd_credential_fields(Some(path));
        assert_eq!(legacy_path, path.to_string_lossy());
        assert_eq!(modern["mode"], "file");
        assert_eq!(modern["path"], legacy_path);
        assert_eq!(modern["timeout"], 5);
    }

    #[test]
    fn generated_overlaybd_global_configs_preserve_effective_credentials() {
        let temp = tempfile::tempdir().expect("tempdir");
        let rootfs = temp.path().join("overlaybd-global.json");
        let memory = temp.path().join("mem-overlaybd-global.json");
        let config =
            app_config_with_overlaybd_global_configs(temp.path(), rootfs.clone(), memory.clone());
        let convert = config.resolved_overlaybd_convert_global_config_path();
        let resize = config.resolved_overlaybd_resize_global_config_path();

        write_generated_overlaybd_global_configs(&config, None).expect("write global configs");

        for path in [&rootfs, &memory, &convert, &resize] {
            let value = read_global_config_value(path);
            assert_eq!(
                value["credentialFilePath"],
                value["credentialConfig"]["path"],
                "legacy and modern credential paths differ in {}",
                path.display()
            );

            let loaded = load_global_config(path).expect("reload generated global config");
            assert_eq!(
                loaded.credential_config.mode,
                value["credentialConfig"]["mode"]
                    .as_str()
                    .expect("credential mode is a string"),
                "effective credential mode changed while loading {}",
                path.display()
            );
            assert_eq!(
                loaded.credential_config.path,
                loaded.credential_file_path,
                "effective credential paths differ after loading {}",
                path.display()
            );
        }
    }

    fn assert_download_json(value: &serde_json::Value, expected: &DownloadConfig) {
        let download = &value["download"];
        assert_eq!(download["enable"], expected.enable);
        assert_eq!(download["delay"], expected.delay);
        assert_eq!(download["delayExtra"], expected.delay_extra);
        assert_eq!(download["maxMBps"], expected.max_mbps);
        assert_eq!(download["tryCnt"], expected.try_cnt);
        assert_eq!(download["blockSize"], expected.block_size);
        assert_eq!(download["concurrency"], expected.concurrency);
        assert_eq!(download["maxInflightBlocks"], expected.max_inflight_blocks);
        assert_eq!(
            download["maxConcurrentFiles"],
            expected.max_concurrent_files
        );
    }

    #[test]
    fn generated_overlaybd_global_configs_use_distinct_download_defaults() {
        let temp = tempfile::tempdir().expect("tempdir");
        let rootfs = temp.path().join("overlaybd-global.json");
        let mem = temp.path().join("mem-overlaybd-global.json");
        let config =
            app_config_with_overlaybd_global_configs(temp.path(), rootfs.clone(), mem.clone());

        write_generated_overlaybd_global_configs(&config, None).expect("write global configs");

        let rootfs_value = read_global_config_value(&rootfs);
        assert_eq!(rootfs_value["download"]["enable"], false);
        assert_eq!(rootfs_value["download"]["concurrency"], 1);
        let expected_memory = MemorySnapshotConfig::default()
            .background_download
            .to_overlaybd_download_config();
        let memory_value = read_global_config_value(&mem);
        assert_download_json(&memory_value, &expected_memory);
    }

    #[test]
    fn generated_convert_overlaybd_global_config_uses_isolated_cache_dir() {
        let temp = tempfile::tempdir().expect("tempdir");
        let rootfs = temp.path().join("overlaybd-global.json");
        let mem = temp.path().join("mem-overlaybd-global.json");
        let mut config =
            app_config_with_overlaybd_global_configs(temp.path(), rootfs.clone(), mem.clone());
        config.image.cache.root_dir = temp.path().join("image-cache");

        write_generated_overlaybd_global_configs(&config, None).expect("write global configs");

        let convert = temp.path().join("convert-overlaybd-global.json");
        let convert_value = read_global_config_value(&convert);
        let rootfs_value = read_global_config_value(&rootfs);
        let expected_cache_dir = temp.path().join("image-cache").join("convert-blocks");
        assert_eq!(
            convert_value["cacheConfig"]["cacheDir"].as_str(),
            expected_cache_dir.to_str(),
            "convert tools must use an isolated cacheDir"
        );
        assert_ne!(
            convert_value["cacheConfig"]["cacheDir"], rootfs_value["cacheConfig"]["cacheDir"],
            "convert tools must not share the runtime remote-blocks cacheDir"
        );
        assert_eq!(convert_value["download"]["enable"], false);
    }

    #[test]
    fn resolved_overlaybd_resize_global_config_path_is_sibling_of_runtime_config() {
        let temp = tempfile::tempdir().expect("tempdir");
        let rootfs = temp.path().join("overlaybd-global.json");
        let mem = temp.path().join("mem-overlaybd-global.json");
        let config = app_config_with_overlaybd_global_configs(temp.path(), rootfs, mem);

        assert_eq!(
            config.resolved_overlaybd_resize_global_config_path(),
            temp.path().join("resize-overlaybd-global.json")
        );
    }

    #[test]
    fn generated_resize_overlaybd_global_config_uses_isolated_cache_dir() {
        let temp = tempfile::tempdir().expect("tempdir");
        let rootfs = temp.path().join("overlaybd-global.json");
        let mem = temp.path().join("mem-overlaybd-global.json");
        let mut config =
            app_config_with_overlaybd_global_configs(temp.path(), rootfs.clone(), mem.clone());
        config.image.cache.root_dir = temp.path().join("image-cache");

        write_generated_overlaybd_global_configs(&config, None).expect("write global configs");

        let resize = temp.path().join("resize-overlaybd-global.json");
        let resize_value = read_global_config_value(&resize);
        let rootfs_value = read_global_config_value(&rootfs);
        let convert_value =
            read_global_config_value(&temp.path().join("convert-overlaybd-global.json"));
        let expected_resize_cache_dir = temp.path().join("image-cache").join("resize-blocks");
        assert_eq!(
            resize_value["cacheConfig"]["cacheDir"].as_str(),
            expected_resize_cache_dir.to_str(),
            "resize tool must use an isolated cacheDir"
        );
        assert_ne!(
            resize_value["cacheConfig"]["cacheDir"], rootfs_value["cacheConfig"]["cacheDir"],
            "resize tool must not share the runtime remote-blocks cacheDir"
        );
        assert_ne!(
            resize_value["cacheConfig"]["cacheDir"], convert_value["cacheConfig"]["cacheDir"],
            "resize tool must not share the conversion convert-blocks cacheDir"
        );
        assert_eq!(resize_value["download"]["enable"], false);

        // Isolation only changes cache/download ownership: registry, credential
        // and P2P fields stay identical to the runtime rootfs config.
        assert_eq!(
            resize_value["registryFsVersion"],
            rootfs_value["registryFsVersion"]
        );
        assert_eq!(
            resize_value["credentialConfig"],
            rootfs_value["credentialConfig"]
        );
        assert_eq!(resize_value["p2pConfig"], rootfs_value["p2pConfig"]);
        assert_eq!(resize_value["ioEngine"], rootfs_value["ioEngine"]);
        assert_eq!(
            resize_value["cacheConfig"]["cacheType"],
            rootfs_value["cacheConfig"]["cacheType"]
        );
        assert_eq!(
            resize_value["cacheConfig"]["cacheSizeGB"],
            rootfs_value["cacheConfig"]["cacheSizeGB"]
        );
    }

    #[test]
    fn generated_memory_overlaybd_global_config_uses_explicit_download_overrides() {
        let temp = tempfile::tempdir().expect("tempdir");
        let rootfs = temp.path().join("overlaybd-global.json");
        let mem = temp.path().join("mem-overlaybd-global.json");
        let mut config =
            app_config_with_overlaybd_global_configs(temp.path(), rootfs.clone(), mem.clone());
        config.memory_snapshot.background_download.enable = false;
        config.memory_snapshot.background_download.block_size = 2 * 1024 * 1024;
        config.memory_snapshot.background_download.concurrency = 7;

        write_generated_overlaybd_global_configs(&config, None).expect("write global configs");

        let expected_memory = DownloadConfig {
            enable: false,
            block_size: 2 * 1024 * 1024,
            concurrency: 7,
            ..MemorySnapshotConfig::default()
                .background_download
                .to_overlaybd_download_config()
        };
        assert_download_json(&read_global_config_value(&mem), &expected_memory);
    }

    #[test]
    fn generated_memory_overlaybd_global_config_uses_independent_cache_dir() {
        let temp = tempfile::tempdir().expect("tempdir");
        let rootfs = temp.path().join("overlaybd-global.json");
        let mem = temp.path().join("mem-overlaybd-global.json");
        let mut config =
            app_config_with_overlaybd_global_configs(temp.path(), rootfs.clone(), mem.clone());
        config.image.cache.root_dir = temp.path().join("image-cache");

        write_generated_overlaybd_global_configs(&config, None).expect("write global configs");

        let rootfs_value = read_global_config_value(&rootfs);
        let memory_value = read_global_config_value(&mem);
        let convert_value =
            read_global_config_value(&temp.path().join("convert-overlaybd-global.json"));
        let resize_value =
            read_global_config_value(&temp.path().join("resize-overlaybd-global.json"));
        let expected_memory_cache_dir = config.image.cache.root_dir.join("memory-blocks");
        assert_eq!(
            memory_value["cacheConfig"]["cacheDir"].as_str(),
            expected_memory_cache_dir.to_str(),
            "memory snapshots must use an independent Rust cacheDir"
        );
        for other in [&rootfs_value, &convert_value, &resize_value] {
            assert_ne!(
                memory_value["cacheConfig"]["cacheDir"], other["cacheConfig"]["cacheDir"],
                "memory cacheDir must be distinct from every other cacheDir"
            );
        }
    }

    #[test]
    fn generated_overlaybd_p2p_config_enables_both_global_configs() {
        let temp = tempfile::tempdir().expect("tempdir");
        let rootfs = temp.path().join("overlaybd-global.json");
        let mem = temp.path().join("mem-overlaybd-global.json");
        write_minimal_global_config(&rootfs);
        write_minimal_global_config(&mem);
        let config =
            app_config_with_overlaybd_global_configs(temp.path(), rootfs.clone(), mem.clone());

        write_generated_overlaybd_global_configs(&config, Some("http://127.0.0.1:12345/p2p-http"))
            .expect("write p2p config");

        for path in [&rootfs, &mem] {
            let value: serde_json::Value =
                serde_json::from_slice(&std::fs::read(path).expect("read generated")).unwrap();
            assert_eq!(value["p2pConfig"]["enable"], true);
            assert_eq!(
                value["p2pConfig"]["address"],
                "http://127.0.0.1:12345/p2p-http"
            );
            assert_eq!(value["registryFsVersion"], "v2");
            assert_eq!(value["remoteIoWorkers"], 4);
        }
    }

    #[test]
    fn generated_overlaybd_p2p_config_can_disable_facade() {
        let temp = tempfile::tempdir().expect("tempdir");
        let rootfs = temp.path().join("overlaybd-global.json");
        let mem = temp.path().join("mem-overlaybd-global.json");
        write_minimal_global_config(&rootfs);
        write_minimal_global_config(&mem);
        let config =
            app_config_with_overlaybd_global_configs(temp.path(), rootfs.clone(), mem.clone());

        write_generated_overlaybd_global_configs(&config, None).expect("write p2p config");

        for path in [&rootfs, &mem] {
            let value: serde_json::Value =
                serde_json::from_slice(&std::fs::read(path).expect("read generated")).unwrap();
            assert_eq!(value["p2pConfig"]["enable"], false);
            assert_eq!(
                value["p2pConfig"]["address"],
                "http://localhost:9731/accelerator"
            );
            assert_ne!(value["p2pConfig"]["address"], "http://old");
        }
    }

    #[test]
    fn generated_overlaybd_cache_config_sets_open_evict_idle() {
        let temp = tempfile::tempdir().expect("tempdir");
        let rootfs = temp.path().join("overlaybd-global.json");
        let mem = temp.path().join("mem-overlaybd-global.json");
        let mut config =
            app_config_with_overlaybd_global_configs(temp.path(), rootfs.clone(), mem.clone());
        config.image.cache.remote_blocks.open_evict_idle_secs = 120;

        write_generated_overlaybd_global_configs(&config, None).expect("write global configs");

        for path in [&rootfs, &mem] {
            let value = read_global_config_value(path);
            assert_eq!(
                value["cacheConfig"]["openEvictIdleSecs"].as_u64(),
                Some(120),
                "generated cacheConfig must carry the open-entry idle threshold"
            );
        }
    }

    #[test]
    fn generated_overlaybd_cache_config_sets_refill_size_for_images_only() {
        let temp = tempfile::tempdir().expect("tempdir");
        let rootfs = temp.path().join("overlaybd-global.json");
        let mem = temp.path().join("mem-overlaybd-global.json");
        let mut config =
            app_config_with_overlaybd_global_configs(temp.path(), rootfs.clone(), mem.clone());
        config.image.cache.remote_blocks.refill_size = 1024 * 1024;

        write_generated_overlaybd_global_configs(&config, None).expect("write global configs");

        assert_eq!(
            read_global_config_value(&rootfs)["cacheConfig"]["refillSize"].as_u64(),
            Some(1024 * 1024),
            "the image cache must fetch the configured refill size"
        );
        assert_eq!(
            read_global_config_value(&mem)["cacheConfig"]["refillSize"].as_u64(),
            Some(262144),
            "the memory-blocks cache must keep 256 KiB"
        );
    }
}
