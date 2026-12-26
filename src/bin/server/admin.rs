use std::io::{self, IsTerminal, Read};
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use agentenv::cfg::{AppConfig, ConfigManager, MetadataStoreConfig};
use agentenv::migration::{
    import_from_config, parse_snapshot_ids, ImportOptions, DEFAULT_IMPORT_CONCURRENCY,
};
use agentenv::sandbox::stratovirt::WindowsVmConfig;
use agentenv::snapshot::{open_metadata, open_metadata_read_only, SnapshotId};
use agentenv_metadata::{transport, DatabaseConfig, MetaServer};
use anyhow::{bail, Context, Result};
use clap::Subcommand;
use serde_json::{json, Value};

#[derive(Debug, Subcommand)]
pub(super) enum Command {
    /// Inspect or migrate the metadata database without starting other services.
    Db {
        /// Database URL override (`sqlite://<path>` or `postgres://...`).
        #[arg(long, global = true)]
        database_url: Option<String>,
        #[command(subcommand)]
        command: DatabaseCommand,
    },
    /// Run the standalone metadata RPC service.
    Metadata {
        /// Database URL override (`sqlite://<path>` or `postgres://...`).
        #[arg(long, global = true)]
        database_url: Option<String>,
        #[command(subcommand)]
        command: MetadataCommand,
    },
    /// Run an ARM64 Windows VM with StratoVirt on this host.
    Windows(Box<WindowsVmConfig>),
    /// Reclaim or import stored snapshots.
    Snapshot {
        /// Database URL override (`sqlite://<path>`, `postgres://...`, or `http://...`).
        #[arg(long, global = true)]
        database_url: Option<String>,
        #[command(subcommand)]
        command: SnapshotCommand,
    },
}

#[derive(Debug, Clone, Copy, Subcommand)]
pub(super) enum DatabaseCommand {
    /// Apply bundled forward migrations.
    Migrate,
    /// Print migration history as JSON without creating a database or history table.
    Status,
    /// Check that no migrations are pending and history matches this binary.
    Check,
}

#[derive(Debug, Subcommand)]
pub(super) enum MetadataCommand {
    /// Serve the metadata service over HTTP JSON without applying database migrations.
    Serve {
        #[arg(long, default_value = "127.0.0.1:9230")]
        listen: String,
    },
}

#[derive(Debug, Subcommand)]
pub(super) enum SnapshotCommand {
    /// Reclaim retired snapshots and unreferenced managed layers.
    Gc {
        #[arg(long, default_value_t = 64)]
        limit: u32,
    },
    /// Import legacy POSIX or OSS catalog resources into SQL metadata.
    ///
    /// Pass `--all` to discover and import snapshots, ready templates, volumes,
    /// published images, image tags, and `imageOnly` build jobs, or pass
    /// explicit snapshot IDs (positional arguments or one per line on stdin).
    Import {
        /// Discover and import all legacy snapshots, templates, volumes,
        /// published images, image tags, and image build jobs.
        #[arg(long)]
        all: bool,
        /// Validate legacy records, blobs, and SQL state without writing anything.
        #[arg(long)]
        dry_run: bool,
        /// Skip Local snapshots instead of failing when importing with `--all`.
        #[arg(long)]
        skip_local: bool,
        /// Resources processed at once in each import stage.
        #[arg(long, default_value_t = DEFAULT_IMPORT_CONCURRENCY)]
        concurrency: NonZeroUsize,
        /// Snapshot IDs to import (bare UUID or `aenv-snapshot-<uuid>`).
        snapshots: Vec<String>,
    },
}

pub(super) async fn run(config_path: Option<&Path>, command: Command) -> ExitCode {
    let _ = tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .try_init();
    match command {
        Command::Db {
            database_url,
            command,
        } => match run_db_command(config_path, database_url.as_deref(), command).await {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => {
                eprintln!("Error: {error:#}");
                ExitCode::FAILURE
            }
        },
        Command::Metadata {
            database_url,
            command,
        } => match run_metadata_command(config_path, database_url.as_deref(), command).await {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => {
                eprintln!("Error: {error:#}");
                ExitCode::FAILURE
            }
        },
        Command::Windows(vm) => match shutdown_signal() {
            Ok(shutdown) => match vm
                .run(async move {
                    let _ = shutdown.await;
                })
                .await
            {
                Ok(()) => ExitCode::SUCCESS,
                Err(error) => {
                    eprintln!("Error: {error:#}");
                    ExitCode::FAILURE
                }
            },
            Err(error) => {
                eprintln!("Error: {error}");
                ExitCode::FAILURE
            }
        },
        Command::Snapshot {
            database_url,
            command,
        } => match run_snapshot_command(config_path, database_url.as_deref(), command).await {
            Ok((result, code)) => {
                println!("{result:#}");
                code
            }
            Err(error) => {
                println!("{}", json!({ "error": format!("{error:#}") }));
                ExitCode::FAILURE
            }
        },
    }
}

fn load_config(config_path: Option<&Path>, database_url: Option<&str>) -> Result<AppConfig> {
    let mut config = ConfigManager::load_unvalidated(config_path)?;
    if let Some(url) = database_url {
        let base_dir = PathBuf::from(".");
        config
            .database
            .apply_override(url, &config.home_path, &base_dir)?;
    }
    config.database.validate()?;
    Ok(config)
}

fn embedded_database(config: &AppConfig) -> Result<DatabaseConfig> {
    match config.database.store_config()? {
        MetadataStoreConfig::Embedded(database) => Ok(database),
        MetadataStoreConfig::Remote { address } => bail!(
            "configuration targets remote metadata service ({address}); pass --database-url or AENV_DATABASE_URL pointing to the backing SQLite or PostgreSQL database directly"
        ),
    }
}

async fn run_db_command(
    config_path: Option<&Path>,
    database_url: Option<&str>,
    command: DatabaseCommand,
) -> Result<()> {
    let config = load_config(config_path, database_url)?;
    let database = embedded_database(&config)?;
    if matches!(command, DatabaseCommand::Migrate) {
        database.migrate().await?;
        println!("database migrations complete");
        return Ok(());
    }
    let status = database.status().await?;
    if matches!(command, DatabaseCommand::Check) {
        status.ensure_ready()?;
    }
    println!("{}", serde_json::to_string(&status)?);
    Ok(())
}

async fn run_metadata_command(
    config_path: Option<&Path>,
    database_url: Option<&str>,
    command: MetadataCommand,
) -> Result<()> {
    let config = load_config(config_path, database_url)?;
    let database = embedded_database(&config)?;
    match command {
        MetadataCommand::Serve { listen } => serve(&config, &database, &listen).await,
    }
}

async fn serve(config: &AppConfig, database: &DatabaseConfig, listen: &str) -> Result<()> {
    config.snapshot.gc.validate()?;
    // Clients authenticate with the deployment's admin key.
    let api_key = agentenv::api_key::ApiKey::resolve(config)?;
    let shutdown = shutdown_signal().context("register metadata service shutdown signals")?;
    let storage = agentenv::snapshot::SnapshotGcStorage::open(config)?;
    let server = MetaServer::open(database).await?.with_gc_storage(storage);
    let result = async {
        let listener = tokio::net::TcpListener::bind(listen)
            .await
            .context("bind metadata service listener")?;
        tracing::info!(address = %listener.local_addr()?, "metadata service listening");
        let (gc_stop_tx, gc_stop_rx) = tokio::sync::watch::channel(false);
        let gc_task = config.snapshot.gc.enabled.then(|| {
            server.spawn_background_gc(
                std::time::Duration::from_secs(config.snapshot.gc.interval_secs),
                config.snapshot.gc.batch_limit,
                gc_stop_rx,
            )
        });
        let serve_result =
            transport::serve_tcp(listener, server.clone(), api_key.expose(), shutdown)
                .await
                .context("serve metadata service");
        let _ = gc_stop_tx.send(true);
        if let Some(gc_task) = gc_task {
            let _ = gc_task.await;
        }
        serve_result
    }
    .await;
    server.close().await;
    result
}

async fn run_snapshot_command(
    config_path: Option<&Path>,
    database_url: Option<&str>,
    command: SnapshotCommand,
) -> Result<(Value, ExitCode)> {
    let config = load_config(config_path, database_url)?;
    let meta = if matches!(&command, SnapshotCommand::Import { dry_run: true, .. }) {
        open_metadata_read_only(&config).await?
    } else {
        open_metadata(&config).await?
    };
    let result = async {
        match command {
            SnapshotCommand::Gc { limit } => Ok((
                serde_json::to_value(meta.collect_garbage(limit).await?)?,
                ExitCode::SUCCESS,
            )),
            SnapshotCommand::Import {
                all,
                dry_run,
                skip_local,
                concurrency,
                snapshots,
            } => {
                let ids = if all {
                    anyhow::ensure!(
                        snapshots.is_empty(),
                        "--all cannot be combined with explicit snapshot IDs"
                    );
                    Vec::new()
                } else {
                    anyhow::ensure!(!skip_local, "--skip-local requires --all");
                    read_snapshot_ids(&snapshots)?
                };
                let report = import_from_config(
                    &config,
                    &meta,
                    &ids,
                    ImportOptions {
                        all,
                        dry_run,
                        skip_local,
                        concurrency,
                        show_progress: true,
                    },
                )
                .await?;
                let code = if report.has_failures() {
                    ExitCode::FAILURE
                } else {
                    ExitCode::SUCCESS
                };
                Ok((serde_json::to_value(report)?, code))
            }
        }
    }
    .await;
    meta.close().await;
    result
}

/// Parses deduplicated snapshot IDs (bare UUID or `aenv-snapshot-<uuid>`) from
/// positional arguments, or from piped stdin when no arguments are given.
fn read_snapshot_ids(args: &[String]) -> Result<Vec<SnapshotId>> {
    if !args.is_empty() {
        return parse_snapshot_ids(args.iter().map(String::as_str));
    }
    anyhow::ensure!(
        !io::stdin().is_terminal(),
        "provide snapshot IDs as arguments or pipe them via stdin"
    );
    let mut input = String::new();
    io::stdin()
        .read_to_string(&mut input)
        .context("read snapshot IDs from stdin")?;
    parse_snapshot_ids(
        input
            .lines()
            .map(|line| line.split('#').next().unwrap_or("").trim())
            .filter(|token| !token.is_empty()),
    )
}

fn shutdown_signal() -> io::Result<impl std::future::Future<Output = io::Result<()>>> {
    #[cfg(unix)]
    {
        let mut terminate =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
        let mut interrupt =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())?;
        Ok(async move {
            tokio::select! {
                _ = interrupt.recv() => Ok(()),
                _ = terminate.recv() => Ok(()),
            }
        })
    }
    #[cfg(not(unix))]
    Ok(tokio::signal::ctrl_c())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ServerCli;
    use clap::Parser;

    #[test]
    fn cli_parses_admin_subcommands() {
        let db = ServerCli::try_parse_from([
            "server",
            "db",
            "migrate",
            "--database-url",
            "sqlite:///tmp/meta.sqlite3",
        ])
        .unwrap();
        assert!(matches!(
            db.command,
            Some(Command::Db {
                database_url: Some(ref url),
                command: DatabaseCommand::Migrate,
            }) if url == "sqlite:///tmp/meta.sqlite3"
        ));

        let meta = ServerCli::try_parse_from([
            "server",
            "metadata",
            "serve",
            "--listen",
            "0.0.0.0:9230",
            "--config",
            "/etc/aenv/config.toml",
        ])
        .unwrap();
        assert_eq!(
            meta.config.as_deref(),
            Some(Path::new("/etc/aenv/config.toml"))
        );
        assert!(matches!(
            meta.command,
            Some(Command::Metadata {
                database_url: None,
                command: MetadataCommand::Serve { ref listen },
            }) if listen == "0.0.0.0:9230"
        ));

        let import = ServerCli::try_parse_from([
            "server",
            "snapshot",
            "import",
            "--all",
            "--dry-run",
            "--skip-local",
            "--concurrency",
            "64",
        ])
        .unwrap();
        assert!(matches!(
            import.command,
            Some(Command::Snapshot {
                database_url: None,
                command: SnapshotCommand::Import {
                    all: true,
                    dry_run: true,
                    skip_local: true,
                    concurrency,
                    snapshots,
                },
            }) if snapshots.is_empty() && concurrency.get() == 64
        ));
        assert!(ServerCli::try_parse_from([
            "server",
            "snapshot",
            "import",
            "--all",
            "--concurrency",
            "0",
        ])
        .is_err());

        let ids =
            ServerCli::try_parse_from(["server", "snapshot", "import", "aenv-snapshot-1", "2"])
                .unwrap();
        assert!(matches!(
            ids.command,
            Some(Command::Snapshot {
                command: SnapshotCommand::Import {
                    all: false,
                    dry_run: false,
                    skip_local: false,
                    concurrency,
                    snapshots,
                },
                ..
            }) if snapshots.len() == 2 && concurrency == DEFAULT_IMPORT_CONCURRENCY
        ));

        let gc = ServerCli::try_parse_from(["server", "snapshot", "gc", "--limit", "16"]).unwrap();
        assert!(matches!(
            gc.command,
            Some(Command::Snapshot {
                command: SnapshotCommand::Gc { limit: 16 },
                ..
            })
        ));
    }
}
