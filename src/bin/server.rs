use std::process::ExitCode;
use std::sync::{Arc, RwLock};

use agentenv::api::{server, ApiImpl};
use agentenv::api_key::ApiKey;
use agentenv::cfg::AppConfig;
use agentenv::identity::NodeIdentity;
use agentenv::image::ImageResolver;
use agentenv::observability::{ObservabilityReporter, ObservabilityService};
use agentenv::orchestrator::Orchestrator;
use agentenv::overlaybd::OverlaybdP2pRuntime;
use agentenv::sandbox::{FirecrackerPool, FirecrackerSandboxFactory, UblkDeviceManager};
use agentenv::snapshot::SnapshotManager;
use agentenv::template::TemplateBuilder;
use agentenv::volume::{VolumeLimits, VolumeManager};
use axum::serve::ListenerExt;
use clap::Parser;
use tokio::sync::{oneshot, watch};
use tracing::{info, warn};

#[path = "server/admin.rs"]
mod admin;
#[path = "server/recovery.rs"]
mod recovery;

#[global_allocator]
static ALLOC: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

// jemalloc tuning: purge dirty/muzzy pages after 1s instead of the default
// 10s, and do the purging on a background thread (the `background_threads`
// cargo feature is already enabled). Burst allocations (RocksDB opens, image
// resolution, template builds) otherwise linger as retained RSS long after
// the burst is over.
#[used]
#[allow(non_upper_case_globals)]
#[export_name = "malloc_conf"]
pub static malloc_conf: &[u8] = b"dirty_decay_ms:1000,muzzy_decay_ms:1000,background_thread:true\0";

#[derive(Debug, Parser)]
#[command(name = "agentenv server")]
struct ServerCli {
    /// Run setup/provisioning only, then exit.
    #[arg(long)]
    setup_only: bool,

    /// Provision machine-wide KVM, ublk, and networking prerequisites.
    #[arg(long, conflicts_with = "setup_only")]
    setup_host: bool,

    /// Account that will run AENV after host provisioning.
    #[arg(long, default_value = "aenv", requires = "setup_host")]
    runtime_user: String,

    /// Runtime service group; owns AENV state and receives ublk device access.
    #[arg(long, default_value = "aenv", requires = "setup_host")]
    runtime_group: String,

    /// Path to config file (same as AENV_CONFIG_PATH).
    #[arg(long, global = true)]
    config: Option<std::path::PathBuf>,

    #[command(subcommand)]
    command: Option<admin::Command>,
}

#[tokio::main]
async fn main() -> ExitCode {
    let cli = ServerCli::parse();
    if let Some(command) = cli.command {
        if cli.setup_only || cli.setup_host {
            eprintln!("Error: --setup-only and --setup-host cannot be combined with subcommands");
            return ExitCode::FAILURE;
        }
        return admin::run(cli.config.as_deref(), command).await;
    }

    match run_server(cli).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("Error: {error:?}");
            ExitCode::FAILURE
        }
    }
}

async fn run_server(cli: ServerCli) -> anyhow::Result<()> {
    agentenv::logging::init();
    agentenv_observability::init_prometheus_recorder()?;

    let config_manager = if let Some(config_path) = cli.config.as_deref() {
        agentenv::cfg::ConfigManager::init_global_from_path(config_path)?
    } else {
        agentenv::cfg::ConfigManager::init_global()?
    };
    let config = config_manager.config();

    if cli.setup_only {
        agentenv::setup::ensure_provisioning(config).await?;
        info!(target: "agentenv", "dependency setup complete (setup-only mode)");
        return Ok(());
    }

    if cli.setup_host {
        agentenv::setup::ensure_host(config, &cli.runtime_user, &cli.runtime_group)?;
        info!(target: "agentenv", "host setup complete");
        return Ok(());
    }

    agentenv::privileges::require_runtime_capabilities()?;
    agentenv::privileges::clear_ambient_capabilities()?;
    overlaybd::zfile::set_qpl_job_pool_size(config.qpl.server_job_pool_size)?;
    overlaybd::zfile::set_qpl_direct_decompress(config.qpl.direct_decompress);

    let meta = agentenv::snapshot::open_node_metadata(config).await?;
    let result = Box::pin(run_node(config, meta.clone())).await;
    meta.close().await;
    result
}

async fn run_node(config: &AppConfig, meta: agentenv_metadata::MetaClient) -> anyhow::Result<()> {
    let identity = NodeIdentity::from_config(&config.node_identity);
    recovery::cleanup_previous_runtime(config, &identity.id, Some(&meta)).await?;

    let api_key = ApiKey::resolve(config)?;

    let addr = std::env::var("API_ADDR").unwrap_or_else(|_| "0.0.0.0:8000".to_string());
    let p2p_transport = agentenv::p2p::transport_from_config(config, &identity).await?;
    let p2p_local_endpoint = p2p_transport.local_endpoint();
    agentenv::image::initialize_image_cache_p2p_transport(Arc::clone(&p2p_transport));
    let overlaybd_p2p =
        OverlaybdP2pRuntime::start_from_app_config(config, Arc::clone(&p2p_transport)).await;

    agentenv::setup::ensure_environment(config, overlaybd_p2p.read_facade_address()).await?;

    let snapshot_p2p_transport = config
        .snapshot
        .p2p_enabled
        .then(|| Arc::clone(&p2p_transport));
    let snapshot_manager = Arc::new(
        SnapshotManager::with_metadata(
            config,
            identity.id.clone(),
            meta.clone(),
            snapshot_p2p_transport,
        )
        .await?,
    );
    let cluster_cpu_arc: Arc<RwLock<Option<String>>> = Arc::new(RwLock::new(None));
    let template_builder = TemplateBuilder::with_cpu_config(Arc::clone(&cluster_cpu_arc));
    let image_resolver = ImageResolver::new(config)
        .with_repository(snapshot_manager.repository(), meta.clone())
        .with_pulled_image_publication();
    let volume_manager = Arc::new(VolumeManager::open_with_metadata_and_limits(
        config.home_path.join("volumes"),
        snapshot_manager.repository(),
        meta.clone(),
        VolumeLimits {
            max_size_mb: config.volume.max_size_mb,
            max_mounts: config.volume.max_volume_count,
        },
    ));
    let factory = FirecrackerSandboxFactory::with_cpu_config(Arc::clone(&cluster_cpu_arc));
    let orchestrator = Orchestrator::with_file_backed_store_factory_and_volumes(
        factory,
        Arc::clone(&volume_manager),
        snapshot_manager.pinner(),
    )
    .await?;
    snapshot_manager.release_orphan_pins();
    if let Err(error) = volume_manager.reclaim_orphaned_local_backings().await {
        warn!(target: "agentenv", error = %format_args!("{error:#}"), "startup orphaned volume backing cleanup failed; periodic sweeper will retry");
    }
    // Restore paused state and its image protection before opening new devices.
    UblkDeviceManager::init_global_from_config_with_p2p_publish_url(
        config,
        overlaybd_p2p.publish_address(),
    )
    .await?;
    if let Err(err) = FirecrackerPool::prime(std::time::Duration::from_secs(10)).await {
        warn!(target: "agentenv", error = %err, "firecracker pool prime failed; continuing startup");
    }

    let observability_config = &config.observability;
    let observability = if observability_config.enabled {
        Some(Arc::new(
            ObservabilityService::new(
                identity,
                Arc::clone(&orchestrator),
                config.resolved_cpu_template_helper(),
                cluster_cpu_arc,
                p2p_local_endpoint.clone(),
            )
            .await,
        ))
    } else {
        None
    };
    let reporter = if let Some(service) = observability.as_ref() {
        let mut reporter = ObservabilityReporter::new(
            Arc::clone(service),
            &observability_config.scheduler_report,
            &config.cluster,
            p2p_local_endpoint,
        )?;
        if let Some(inner) = reporter.as_mut() {
            inner.start();
        }
        reporter
    } else {
        None
    };

    let api_impl = Arc::new(ApiImpl::new(
        Arc::clone(&orchestrator),
        Arc::clone(&snapshot_manager),
        template_builder,
        Arc::new(image_resolver),
        Arc::clone(&volume_manager),
        observability,
        config.sandbox_proxy.domains.clone(),
        api_key,
    ));
    if let Err(error) = api_impl.recover_builds().await {
        warn!(error = %format_args!("{error:#}"), "build recovery unavailable; will retry after startup");
    }
    let app = server::new(Arc::clone(&api_impl));
    let (bg_stop_tx, bg_stop_rx) = watch::channel(false);

    // envd streams a command's lifecycle as a burst of tiny Connect-RPC frames.
    // With Nagle left on, the frame after the first one waits for the client's
    // delayed ACK, adding a ~40ms floor to every short-lived command.
    let listener = tokio::net::TcpListener::bind(&addr).await?.tap_io(|stream| {
        if let Err(err) = stream.set_nodelay(true) {
            warn!(target: "agentenv", error = %err, "failed to set TCP_NODELAY on incoming connection");
        }
    });
    info!(target: "agentenv", addr = %addr, "API server listening");
    let build_cleanup = api_impl.start_build_cleanup(bg_stop_rx.clone());
    let background_gc = config
        .snapshot
        .gc
        .enabled
        .then(|| {
            meta.spawn_background_gc(
                std::time::Duration::from_secs(config.snapshot.gc.interval_secs),
                config.snapshot.gc.batch_limit,
                bg_stop_rx,
            )
        })
        .flatten();
    let volume_reclaimer =
        volume_manager.start_local_backing_reclaimer(std::time::Duration::from_secs(60));

    let (signal_tx, signal_rx) = oneshot::channel::<()>();
    let orchestrator_on_signal = Arc::clone(&orchestrator);
    let reporter = Arc::new(tokio::sync::Mutex::new(reporter));
    let reporter_on_signal = Arc::clone(&reporter);
    let reporter_before_settle = Arc::clone(&reporter);
    let shutdown_settle = std::time::Duration::from_secs(config.shutdown_settle_secs);

    // When a termination signal arrives, stop reporting and shut down sandboxes
    // so long-lived sandbox proxy connections close and axum's graceful drain
    // can finish. Host-level daemons (pool, ublk, P2P) tear down only after
    // axum::serve exits (and unconditionally even on early serve errors).
    // With `shutdown_settle_secs` set, the reporter stops before the settle
    // wait and the sandboxes shut down after it.
    let signal_stop = tokio::spawn(async move {
        if signal_rx.await.is_ok() {
            stop_reporter(&reporter_on_signal).await;
            info!(target: "agentenv", "stopping sandboxes before process exit");
            if let Err(err) = orchestrator_on_signal.shutdown().await {
                warn!(target: "agentenv", error = %err, "error occurred while shutting down orchestrator");
            }
        }
    });

    let serve_result = axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            shutdown_signal().await;
            if !shutdown_settle.is_zero() {
                stop_reporter(&reporter_before_settle).await;
                // Keep accepting connections so requests already forwarded to
                // this runtime can finish before cleanup pauses their sandboxes.
                info!(target: "agentenv", settle_secs = shutdown_settle.as_secs(), "serving requests already on their way before stopping the API server");
                tokio::time::sleep(shutdown_settle).await;
            }
            let _ = signal_tx.send(());
        })
        .await;

    let _ = signal_stop.await;
    // Ensure reporter and orchestrator shut down even if axum::serve returned
    // an error before a termination signal fired.
    stop_reporter(&reporter).await;
    if let Err(err) = orchestrator.shutdown().await {
        warn!(target: "agentenv", error = %err, "error occurred while shutting down orchestrator");
    }

    let _ = bg_stop_tx.send(true);
    let _ = build_cleanup.await;
    if let Some(background_gc) = background_gc {
        let _ = background_gc.await;
    }
    volume_reclaimer.abort();
    let _ = volume_reclaimer.await;

    // Give manifest uploads a grace period and wait for recorder VMs
    // to release their devices before shutting down ublk.
    agentenv::snapshot::drain_startup_manifest_tasks(std::time::Duration::from_secs(15)).await;

    if let Some(pool) = FirecrackerPool::global() {
        info!(target: "agentenv", "shutting down firecracker pool");
        if let Err(err) = pool.shutdown().await {
            warn!(target: "agentenv", error = %err, "error occurred while shutting down firecracker pool");
        }
    }
    info!(target: "agentenv", "shutting down ublk daemon");
    if let Err(err) = UblkDeviceManager::global().shutdown_daemon().await {
        warn!(target: "agentenv", error = %err, "error occurred while shutting down ublk daemon");
    }
    info!(target: "agentenv", "shutting down overlaybd p2p runtime");
    if let Err(err) = overlaybd_p2p.shutdown().await {
        warn!(target: "agentenv", error = %err, "error occurred while shutting down overlaybd p2p runtime");
    }
    info!(target: "agentenv", "shutting down p2p transport");
    if let Err(err) = p2p_transport.shutdown().await {
        warn!(target: "agentenv", error = %err, "error occurred while shutting down p2p transport");
    }

    serve_result?;
    Ok(())
}

/// Stops the observability reporter, if it is still running. Stopping it
/// tries to unregister the node from the scheduler. The first call takes the
/// reporter, so later calls do nothing.
async fn stop_reporter(reporter: &tokio::sync::Mutex<Option<ObservabilityReporter>>) {
    if let Some(mut handle) = reporter.lock().await.take() {
        info!(target: "agentenv", "stopping observability reporter before process exit");
        if let Err(err) = handle.shutdown().await {
            warn!(target: "agentenv", error = %err, "error occurred while shutting down observability reporter");
        }
    }
}

async fn shutdown_signal() {
    let ctrl_c = async {
        tokio::signal::ctrl_c()
            .await
            .expect("failed to install Ctrl+C handler");
    };

    #[cfg(unix)]
    let terminate = async {
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("failed to install SIGTERM handler")
            .recv()
            .await;
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {
            info!(target: "agentenv", "received Ctrl+C, starting graceful shutdown");
        }
        _ = terminate => {
            info!(target: "agentenv", "received SIGTERM, starting graceful shutdown");
        }
    }
}
