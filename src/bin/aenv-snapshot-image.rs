//! Standalone tool publishing a committed AgentENV snapshot disk (rootfs by
//! default, or an attached drive via `--image-idx`) as a plain OCI image.
//! stdout carries exactly one line — the image reference — so the tool composes
//! in scripts; logs go to stderr and errors exit non-zero with a
//! credential-free context chain. It never starts node-runtime machinery (KVM,
//! ublk, network); registry authentication stays with the Docker config that
//! `regctl` reads itself.

use std::path::PathBuf;

use agentenv::cfg::ConfigManager;
use agentenv::snapshot::open_metadata;
use agentenv::snapshot::tool::image_export::SnapshotImageService;
use anyhow::Context as _;
use clap::Parser;

#[derive(Debug, Parser)]
#[command(
    name = "aenv-snapshot-image",
    about = "Publish a committed AgentENV snapshot disk as a standalone OCI image \
             and print the image reference on stdout"
)]
struct Cli {
    /// Snapshot ID or alias to export.
    snapshot: String,

    /// Disk image to export: 0 for rootfs, 1..=N for attached drives in committed order.
    #[arg(long, default_value_t = 0)]
    image_idx: usize,

    /// Target OCI repository including the registry host, for example
    /// "registry.example.com/team/app". When omitted, use the snapshot's
    /// recorded publication repository or unique external source.
    #[arg(long)]
    target_repository: Option<String>,

    /// OCI image tag. Defaults to latest for an explicit target, or
    /// snapshot-<snapshot-id> when the target repository is inferred.
    #[arg(long)]
    tag: Option<String>,

    /// Path to config file (same as AENV_CONFIG_PATH).
    #[arg(long)]
    config: Option<PathBuf>,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let _ = tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .try_init();

    let cli = Cli::parse();
    let config =
        ConfigManager::load_unvalidated(cli.config.as_deref()).context("load AgentENV config")?;
    config.database.validate()?;
    let meta = open_metadata(&config).await?;
    let service = SnapshotImageService::from_config(&config, meta.clone())
        .context("initialize the snapshot repository export backend")?;
    let result = service
        .export_image(
            &cli.snapshot,
            cli.image_idx,
            cli.target_repository.as_deref(),
            cli.tag.as_deref(),
        )
        .await
        .with_context(|| {
            format!(
                "export snapshot '{}' disk {} as an OCI image",
                cli.snapshot, cli.image_idx
            )
        });
    drop(service);
    meta.close().await;
    println!("{}", result?.image_ref);
    Ok(())
}

#[cfg(test)]
mod tests {
    use clap::{CommandFactory, Parser};

    use super::Cli;

    #[test]
    fn cli_parses_options_and_requires_snapshot() {
        assert_eq!(Cli::command().get_name(), "aenv-snapshot-image");
        let cli = Cli::try_parse_from([
            "aenv-snapshot-image",
            "snap-1",
            "--image-idx",
            "2",
            "--target-repository",
            "registry.example.com/team/app",
            "--tag",
            "release-1",
            "--config",
            "/etc/aenv/config.toml",
        ])
        .unwrap();
        assert_eq!(cli.snapshot, "snap-1");
        assert_eq!(cli.image_idx, 2);
        assert_eq!(
            cli.target_repository.as_deref(),
            Some("registry.example.com/team/app")
        );
        assert_eq!(cli.tag.as_deref(), Some("release-1"));
        assert_eq!(
            cli.config.as_deref(),
            Some(std::path::Path::new("/etc/aenv/config.toml"))
        );

        let minimal = Cli::try_parse_from(["aenv-snapshot-image", "snap-1"]).unwrap();
        assert_eq!(minimal.image_idx, 0);
        assert!(
            minimal.target_repository.is_none()
                && minimal.tag.is_none()
                && minimal.config.is_none()
        );
        assert!(Cli::try_parse_from(["aenv-snapshot-image"]).is_err());
    }
}
