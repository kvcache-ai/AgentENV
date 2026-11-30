use agentenv::cfg::{AppConfig, ConfigManager, DatabaseBackend, MetadataStoreConfig};
use agentenv_metadata::{transport, DatabaseConfig, MetaServer};
use anyhow::{bail, Context, Result};
use clap::{Parser, Subcommand, ValueEnum};
use std::path::{Path, PathBuf};

#[derive(Parser)]
#[command(
    name = "aenv-metadata",
    about = "AgentENV metadata service and database administration"
)]
struct Options {
    #[arg(long, env = "AENV_CONFIG_PATH", global = true)]
    config: Option<PathBuf>,
    /// Database backend override (defaults to AENV_DATABASE_BACKEND / config `[database].backend`).
    #[arg(long, value_enum, global = true)]
    backend: Option<Backend>,
    /// SQLite path override (defaults to AENV_DATABASE_SQLITE_PATH / config `[database].sqlite_path`).
    #[arg(long, global = true)]
    sqlite_path: Option<PathBuf>,
    /// PostgreSQL URL override (defaults to AENV_DATABASE_POSTGRES_URL / config `[database].postgres_url`).
    #[arg(long, global = true)]
    postgres_url: Option<String>,
    #[command(subcommand)]
    command: Command,
}

#[derive(Clone, Copy, ValueEnum)]
enum Backend {
    Sqlite,
    Postgres,
}

#[derive(Subcommand)]
enum Command {
    /// Serve the metadata service without applying database migrations.
    Serve {
        #[arg(long, default_value = "127.0.0.1:9230")]
        listen: String,
    },
    /// Inspect or migrate the metadata database without starting other services.
    Db {
        #[command(subcommand)]
        command: DatabaseCommand,
    },
}

#[derive(Clone, Copy, Subcommand)]
enum DatabaseCommand {
    /// Apply bundled forward migrations.
    Migrate,
    /// Print migration history as JSON without creating a database or history table.
    Status,
    /// Check that no migrations are pending and history matches this binary.
    Check,
}

#[tokio::main]
async fn main() -> Result<()> {
    let options = Options::parse();
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .init();
    let mut config = ConfigManager::load_unvalidated(options.config.as_deref())?;
    let database = database_config(&options, &mut config)?;
    match &options.command {
        Command::Db { command } => run_database(&database, *command).await,
        Command::Serve { listen } => serve(&config, &database, listen).await,
    }
}

fn database_config(options: &Options, config: &mut AppConfig) -> Result<DatabaseConfig> {
    const DEFAULT_SQLITE_PATH: &str = "$AENV_HOME/metadata.sqlite3";
    let db = &mut config.database;
    let cli_pg = options
        .postgres_url
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    if options.backend.is_some() || options.sqlite_path.is_some() || cli_pg.is_some() {
        // Explicit CLI flags override a shared node config's remote `meta_address`.
        db.meta_address = None;
    }
    if let Some(backend) = options.backend {
        db.backend = match backend {
            Backend::Sqlite => DatabaseBackend::Sqlite,
            Backend::Postgres => DatabaseBackend::Postgres,
        };
        if db.backend == DatabaseBackend::Sqlite && cli_pg.is_none() {
            db.postgres_url = None;
        }
        if db.backend == DatabaseBackend::Postgres && options.sqlite_path.is_none() {
            db.sqlite_path = PathBuf::from(DEFAULT_SQLITE_PATH);
        }
    }
    if let Some(path) = options.sqlite_path.clone() {
        db.sqlite_path = path;
    }
    if let Some(url) = cli_pg {
        db.postgres_url = Some(url.to_owned());
    }
    if db.meta_address.is_none()
        && db.backend == DatabaseBackend::Sqlite
        && db.sqlite_path == Path::new(DEFAULT_SQLITE_PATH)
    {
        db.sqlite_path = config.home_path.join("metadata.sqlite3");
    }
    db.validate()?;
    match db.store_config()? {
        MetadataStoreConfig::Embedded(database) => Ok(database),
        MetadataStoreConfig::Remote { address } => bail!(
            "configuration sets database.meta_address ({address}); pass --backend/--postgres-url or --sqlite-path to target the backing database directly"
        ),
    }
}

async fn run_database(database: &DatabaseConfig, command: DatabaseCommand) -> Result<()> {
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

async fn serve(config: &AppConfig, database: &DatabaseConfig, listen: &str) -> Result<()> {
    config.snapshot.gc.validate()?;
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
        let serve_result = transport::serve_tcp(listener, server.clone(), shutdown)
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

fn shutdown_signal() -> std::io::Result<impl std::future::Future<Output = std::io::Result<()>>> {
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
