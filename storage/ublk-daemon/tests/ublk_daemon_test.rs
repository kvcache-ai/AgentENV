//! Integration tests for the `uvm-ublk-daemon` crate.
//!
//! These tests exercise the client-server RPC protocol using a lightweight
//! mock server that speaks the same length-prefixed JSON wire format. This
//! lets us thoroughly test client-side RPC logic, response mapping, and
//! error handling without requiring ublk hardware or kernel modules.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use uvm_ublk_daemon::protocol::PackRecordingState;

use overlaybd::config::{DownloadConfig, ImageConfig, LayerConfig, UpperMode};
use tokio::net::UnixListener;
use tokio::sync::oneshot;

use uvm_ublk_daemon::protocol::{recv_message, send_message, DaemonRequest, DaemonResponse};
use uvm_ublk_daemon::{
    CreateOverlaybdRuntimeDeviceRequest, InvalidRequestError, RestackSnapshotTerminalFailure,
    UblkDaemonClient,
};

// ════════════════════════════════════════════════════════════════════════════
// Mock server infrastructure
// ════════════════════════════════════════════════════════════════════════════

/// A handler function that takes a request and returns a response.
type MockHandler = Box<dyn Fn(DaemonRequest) -> DaemonResponse + Send + Sync>;

/// A lightweight mock server that listens on a Unix socket and dispatches
/// incoming requests to a user-provided handler function.
struct MockServer {
    socket_path: PathBuf,
    _dir: tempfile::TempDir,
    shutdown_tx: Option<oneshot::Sender<()>>,
}

impl MockServer {
    /// Start a mock server with the given handler. Returns immediately;
    /// the server runs in a background task.
    async fn start(handler: MockHandler) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let socket_path = dir.path().join("daemon.sock");

        let listener = UnixListener::bind(&socket_path).unwrap();
        let (shutdown_tx, mut shutdown_rx) = oneshot::channel::<()>();

        let handler = Arc::new(handler);
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    accept = listener.accept() => {
                        match accept {
                            Ok((mut stream, _)) => {
                                let handler = Arc::clone(&handler);
                                tokio::spawn(async move {
                                    if let Ok(Some(request)) =
                                        recv_message::<DaemonRequest>(&mut stream).await
                                    {
                                        let response = handler(request);
                                        let _ = send_message(&mut stream, &response).await;
                                    }
                                });
                            }
                            Err(_) => break,
                        }
                    }
                    _ = &mut shutdown_rx => break,
                }
            }
        });

        Self {
            socket_path,
            _dir: dir,
            shutdown_tx: Some(shutdown_tx),
        }
    }

    /// Start a mock server that accepts a connection but never responds.
    /// Start a mock server that accepts and immediately closes the connection.
    /// Create a `UblkDaemonClient` pointing at this mock server.
    fn client(&self) -> Arc<UblkDaemonClient> {
        UblkDaemonClient::new_for_test(self.socket_path.clone())
    }
}

impl Drop for MockServer {
    fn drop(&mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
    }
}

// ════════════════════════════════════════════════════════════════════════════
// Protocol integration tests
// ════════════════════════════════════════════════════════════════════════════

mod protocol_tests {
    use super::*;

    /// Test sending a request with a long path (exercising larger payloads).
    #[tokio::test]
    async fn large_payload_path() {
        let dir = tempfile::tempdir().unwrap();
        let sock_path = dir.path().join("large.sock");
        let listener = UnixListener::bind(&sock_path).unwrap();

        // Create a path string with 100K characters.
        let long_path = "/".to_string() + &"a".repeat(100_000);

        let sock_path_clone = sock_path.clone();
        let long_path_clone = long_path.clone();
        let sender = tokio::spawn(async move {
            let mut stream = tokio::net::UnixStream::connect(&sock_path_clone)
                .await
                .unwrap();
            let req = DaemonRequest::CreateOverlaybd {
                image_config: PathBuf::from(&long_path_clone),
                global_config: PathBuf::from("/etc/overlaybd/global.json"),
                read_only_upper: false,
            };
            send_message(&mut stream, &req).await.unwrap();
        });

        let (mut stream, _) = listener.accept().await.unwrap();
        let msg: DaemonRequest = recv_message(&mut stream).await.unwrap().unwrap();
        sender.await.unwrap();

        match msg {
            DaemonRequest::CreateOverlaybd { image_config, .. } => {
                assert_eq!(image_config.to_str().unwrap().len(), long_path.len());
            }
            _ => panic!("unexpected variant"),
        }
    }
}

// ════════════════════════════════════════════════════════════════════════════
// Client RPC tests against mock server
// ════════════════════════════════════════════════════════════════════════════

mod client_tests {
    use super::*;

    // ── create_overlaybd ────────────────────────────────────────────────

    #[tokio::test]
    async fn create_overlaybd_success() {
        let server = MockServer::start(Box::new(|req| match req {
            DaemonRequest::CreateOverlaybd {
                image_config,
                global_config,
                read_only_upper: false,
            } if image_config == Path::new("/tmp/image.json")
                && global_config == Path::new("/global.json") =>
            {
                DaemonResponse::DeviceCreated {
                    dev_id: 5,
                    device_path: PathBuf::from("/dev/ublkb5"),
                }
            }
            _ => DaemonResponse::Error {
                registry: None,
                message: "unexpected request".into(),
            },
        }))
        .await;

        let client = server.client();
        let (dev_id, path) = client
            .create_overlaybd(Path::new("/tmp/image.json"), Path::new("/global.json"))
            .await
            .unwrap();
        assert_eq!(dev_id, 5);
        assert_eq!(path, PathBuf::from("/dev/ublkb5"));
    }

    #[tokio::test]
    async fn create_overlaybd_error() {
        let server = MockServer::start(Box::new(|_| DaemonResponse::Error {
            registry: None,
            message: "disk full".into(),
        }))
        .await;

        let client = server.client();
        let err = client
            .create_overlaybd(Path::new("/img.json"), Path::new("/global.json"))
            .await
            .unwrap_err();
        let msg = format!("{err:#}");
        assert!(
            msg.contains("disk full"),
            "error should contain message from daemon: {msg}"
        );
    }

    #[tokio::test]
    async fn create_overlaybd_runtime_device_success() {
        let image = ImageConfig {
            lowers: vec![
                LayerConfig {
                    file: "/src/base.commit".into(),
                    ..Default::default()
                },
                LayerConfig {
                    dir: "/cache/lower".into(),
                    digest: "sha256:abc".into(),
                    repo_blob_url: "https://registry.example/v2/repo/blobs".into(),
                    ..Default::default()
                },
            ],
            download_override: Some(DownloadConfig {
                delay: 37,
                ..Default::default()
            }),
            ..Default::default()
        };
        let expected_image = image.clone();
        let server = MockServer::start(Box::new(move |req| match req {
            DaemonRequest::CreateOverlaybdRuntimeDevice {
                image,
                source_root,
                global_config,
                runtime_dir,
                read_only,
                runtime_upper_mode,
                requested_virtual_size,
                known_source_virtual_size,
                allow_shrink,
            } => {
                assert_eq!(*image, expected_image);
                assert_eq!(source_root, PathBuf::from("/src"));
                assert_eq!(global_config, PathBuf::from("/global.json"));
                assert_eq!(runtime_dir, PathBuf::from("/work/overlaybd"));
                assert!(!read_only);
                assert_eq!(runtime_upper_mode, UpperMode::Sparse);
                assert_eq!(requested_virtual_size, None);
                assert_eq!(known_source_virtual_size, Some(8192));
                assert!(!allow_shrink);
                DaemonResponse::OverlaybdRuntimeDeviceCreated {
                    dev_id: 11,
                    device_path: PathBuf::from("/dev/ublkb11"),
                    actual_virtual_size: 8192,
                    runtime_image_config_path: PathBuf::from("/work/overlaybd/image.json"),
                    lower_files: vec![
                        Some(PathBuf::from(
                            "/work/overlaybd/source-lowers/0000/base.commit",
                        )),
                        None,
                    ],
                }
            }
            _ => DaemonResponse::Error {
                registry: None,
                message: "unexpected request".into(),
            },
        }))
        .await;

        let client = server.client();
        let device = client
            .create_overlaybd_runtime_device(CreateOverlaybdRuntimeDeviceRequest {
                image,
                source_root: Path::new("/src"),
                global_config: Path::new("/global.json"),
                runtime_dir: Path::new("/work/overlaybd"),
                read_only: false,
                runtime_upper_mode: UpperMode::Sparse,
                requested_virtual_size: None,
                known_source_virtual_size: Some(8192),
                allow_shrink: false,
            })
            .await
            .unwrap();
        assert_eq!(device.dev_id, 11);
        assert_eq!(device.device_path, PathBuf::from("/dev/ublkb11"));
        assert_eq!(device.actual_virtual_size, 8192);
        assert_eq!(
            device.lower_files,
            vec![
                Some(PathBuf::from(
                    "/work/overlaybd/source-lowers/0000/base.commit"
                )),
                None
            ]
        );
        assert_eq!(
            device.runtime_image_config_path,
            PathBuf::from("/work/overlaybd/image.json")
        );
    }

    #[tokio::test]
    async fn create_overlaybd_runtime_device_error() {
        let server = MockServer::start(Box::new(|_| DaemonResponse::Error {
            message: "bad runtime".into(),
            registry: Some(uvm_ublk_daemon::RegistryReadFailure {
                reason: "registry_blob_lookup_failed".into(),
                upstream_status: Some(429),
            }),
        }))
        .await;
        let err = server
            .client()
            .create_overlaybd_runtime_device(CreateOverlaybdRuntimeDeviceRequest {
                image: ImageConfig::default(),
                source_root: Path::new("/src"),
                global_config: Path::new("/global.json"),
                runtime_dir: Path::new("/work/overlaybd"),
                read_only: false,
                runtime_upper_mode: UpperMode::LogStructured,
                requested_virtual_size: None,
                known_source_virtual_size: None,
                allow_shrink: false,
            })
            .await
            .unwrap_err();
        assert_eq!(err.to_string(), "daemon: bad runtime");
        let registry = err
            .downcast_ref::<uvm_ublk_daemon::RegistryReadError>()
            .unwrap();
        assert_eq!(registry.failure.reason, "registry_blob_lookup_failed");
        assert_eq!(registry.failure.upstream_status, Some(429));
    }

    #[tokio::test]
    async fn create_overlaybd_runtime_device_preserves_invalid_request_type() {
        let server = MockServer::start(Box::new(|_| DaemonResponse::InvalidRequest {
            message: "disk size is invalid".into(),
        }))
        .await;
        let err = server
            .client()
            .create_overlaybd_runtime_device(CreateOverlaybdRuntimeDeviceRequest {
                image: ImageConfig::default(),
                source_root: Path::new("/src"),
                global_config: Path::new("/global.json"),
                runtime_dir: Path::new("/work/overlaybd"),
                read_only: false,
                runtime_upper_mode: UpperMode::LogStructured,
                requested_virtual_size: None,
                known_source_virtual_size: None,
                allow_shrink: false,
            })
            .await
            .unwrap_err();
        assert!(err.downcast_ref::<InvalidRequestError>().is_some());
    }

    // ── snapshot ────────────────────────────────────────────────────────

    #[tokio::test]
    async fn snapshot_success() {
        let expected = overlaybd::layer::RestackResult {
            sealed_upper: overlaybd::layer::LayerFile::dense(
                "/snapshots/layer0".into(),
                Default::default(),
                Some(overlaybd::LayerDescriptor {
                    digest: "sha256:abc".into(),
                    size: 4096,
                }),
            ),
            compacted_lowers: Some((
                1..3,
                overlaybd::layer::LayerFile::dense(
                    "/snapshots/managed-base.commit".into(),
                    Default::default(),
                    None,
                ),
            )),
        };
        let response = expected.clone();
        let server = MockServer::start(Box::new(move |req| match req {
            DaemonRequest::SnapshotDevice {
                dev_id: 2,
                compact_from: Some(1),
                compute_compaction_digest: true,
            } => DaemonResponse::SnapshotDeviceCreated(uvm_ublk_daemon::SnapshotDeviceResult {
                restack: Some(response.clone()),
                data_stat: None,
                ext4_used_bytes: None,
            }),
            DaemonRequest::SnapshotDevice {
                dev_id: 2,
                compact_from: None,
                compute_compaction_digest: false,
            } => DaemonResponse::SnapshotDeviceCreated(
                uvm_ublk_daemon::SnapshotDeviceResult::default(),
            ),
            _ => DaemonResponse::Error {
                registry: None,
                message: "unexpected".into(),
            },
        }))
        .await;

        let stats = server
            .client()
            .snapshot_device(2, Some(1), true)
            .await
            .unwrap();
        let result = stats.restack.unwrap();
        let (range, compacted) = result.compacted_lowers.unwrap();
        assert_eq!(range, 1..3);
        assert_eq!(
            compacted.path,
            PathBuf::from("/snapshots/managed-base.commit")
        );
        assert_eq!(
            result.sealed_upper.descriptor,
            Some(overlaybd::LayerDescriptor {
                digest: "sha256:abc".to_string(),
                size: 4096,
            })
        );
    }

    #[tokio::test]
    async fn snapshot_error() {
        let server = MockServer::start(Box::new(|_| DaemonResponse::Error {
            registry: None,
            message: "snapshot failed".into(),
        }))
        .await;

        let client = server.client();
        let err = client.snapshot_device(2, None, false).await.unwrap_err();
        let msg = format!("{err:#}");
        assert!(msg.contains("snapshot failed"), "error: {msg}");
        assert!(!err.is::<RestackSnapshotTerminalFailure>(), "{err:#}");
    }

    // ── shutdown ────────────────────────────────────────────────────────

    // ── connection error cases ──────────────────────────────────────────

    // ── request dispatch verification ───────────────────────────────────

    #[tokio::test]
    async fn server_receives_correct_request_fields() {
        use std::sync::Mutex;

        let captured = Arc::new(Mutex::new(Vec::new()));
        let captured_for_server = Arc::clone(&captured);

        let server = MockServer::start(Box::new(move |req| {
            // Capture the request for later inspection.
            captured_for_server.lock().unwrap().push(format!("{req:?}"));
            match req {
                DaemonRequest::CreateOverlaybd { .. } => DaemonResponse::DeviceCreated {
                    dev_id: 10,
                    device_path: PathBuf::from("/dev/ublkb10"),
                },
                DaemonRequest::Delete { .. } => DaemonResponse::Deleted,
                DaemonRequest::SnapshotDevice { .. } => {
                    DaemonResponse::SnapshotDeviceCreated(Default::default())
                }
                DaemonRequest::FlushForCheckpoint { .. } => DaemonResponse::Ok,
                DaemonRequest::CompactLayers {
                    output_layer_path, ..
                } => DaemonResponse::LayerCompacted {
                    layer: overlaybd::layer::LayerFile::dense(
                        output_layer_path,
                        Default::default(),
                        None,
                    ),
                },
                DaemonRequest::Shutdown => DaemonResponse::Ok,
                DaemonRequest::GetFeatures => DaemonResponse::Features { flags: 0 },
                DaemonRequest::AcquireOverlaybd { .. } => DaemonResponse::DeviceAcquired {
                    dev_id: 99,
                    device_path: PathBuf::from("/dev/ublkb99"),
                    image_config_path: PathBuf::from("/actual/image.json"),
                },
                DaemonRequest::CreateOverlaybdRuntimeDevice { .. } => {
                    DaemonResponse::OverlaybdRuntimeDeviceCreated {
                        dev_id: 100,
                        device_path: PathBuf::from("/dev/ublkb100"),
                        actual_virtual_size: 4096,
                        runtime_image_config_path: PathBuf::from("/work/overlaybd/image.json"),
                        lower_files: Vec::new(),
                    }
                }
                DaemonRequest::ReleaseOverlaybd { .. } => DaemonResponse::Released,
                DaemonRequest::NotifySandboxReady { .. } => DaemonResponse::Ok,
                DaemonRequest::StartPackRecording { .. } => DaemonResponse::Ok,
                DaemonRequest::PackRecordingStatus { .. } => DaemonResponse::PackRecording {
                    state: PackRecordingState::Recording,
                },
                DaemonRequest::AbortPackRecording { .. } => DaemonResponse::Ok,
                DaemonRequest::PrefetchStartupPack { .. } => DaemonResponse::Ok,
                DaemonRequest::Detach => DaemonResponse::Ok,
                DaemonRequest::Recover { .. } => DaemonResponse::Recovered { failed: Vec::new() },
            }
        }))
        .await;

        let client = server.client();

        client
            .create_overlaybd(Path::new("/config/img.json"), Path::new("/global.json"))
            .await
            .unwrap();
        client.delete(30).await.unwrap();
        client.snapshot_device(40, None, false).await.unwrap();
        client.flush_for_checkpoint(17).await.unwrap();
        let requests = captured.lock().unwrap();
        assert_eq!(requests.len(), 4);

        assert!(requests[0].contains("CreateOverlaybd"));
        assert!(requests[0].contains("img.json"));
        assert!(requests[0].contains("global.json"));
        assert!(!requests[0].contains("dev_id"));

        assert!(requests[1].contains("Delete"));
        assert!(requests[1].contains("30"));

        assert!(requests[2].contains("SnapshotDevice"));
        assert!(requests[2].contains("40"));

        assert!(requests[3].contains("FlushForCheckpoint"));
        assert!(requests[3].contains("17"));
    }
}

// ════════════════════════════════════════════════════════════════════════════
// Server tests (accept loop, shutdown, stale socket)
// ════════════════════════════════════════════════════════════════════════════

mod server_tests {
    use super::*;
    use uvm_ublk_daemon::UblkDaemonServer;

    use overlaybd::image_service::ImageService;
    use storage_util::io_ring::spawn_io_ring_worker;

    async fn test_image_service(dir: &Path) -> ImageService {
        let cache_dir = dir.join("cache");
        std::fs::create_dir_all(&cache_dir).unwrap();

        let config_path = dir.join("global_config.json");
        let config = serde_json::json!({
            "registryFsVersion": "v2",
            "ioEngine": 0,
            "cacheConfig": {
                "cacheType": "file",
                "cacheDir": cache_dir.to_str().unwrap(),
                "cacheSizeGB": 1,
                "refillSize": 262144,
                "blockSize": 65536
            }
        });
        std::fs::write(&config_path, serde_json::to_string_pretty(&config).unwrap()).unwrap();
        ImageService::from_config_path(&config_path).await.unwrap()
    }

    #[tokio::test]
    async fn server_sends_registry_failure_when_opening_a_runtime_disk() {
        use axum::{http::StatusCode, routing::get, Router};

        let registry = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = registry.local_addr().unwrap();
        let routes = Router::new()
            .route("/v2/", get(|| async { StatusCode::OK }))
            .route(
                "/v2/test/blobs/{digest}",
                get(|| async { StatusCode::TOO_MANY_REQUESTS }),
            );
        let registry_task =
            tokio::spawn(async move { axum::serve(registry, routes).await.unwrap() });

        let dir = tempfile::tempdir().unwrap();
        let image = ImageConfig {
            repo_blob_url: format!("http://{addr}/v2/test/blobs"),
            lowers: vec![LayerConfig {
                digest: format!("sha256:{}", "a".repeat(64)),
                size: 8192,
                ..Default::default()
            }],
            ..Default::default()
        };
        let socket = dir.path().join("server.sock");
        let global_config = dir.path().join("global_config.json");
        let service = test_image_service(dir.path()).await;
        let (ring, _worker) = spawn_io_ring_worker::<io_uring::squeue::Entry128>(0);
        let daemon = UblkDaemonServer::new(socket.clone(), ring, service, global_config.clone());
        let (ready, bound) = oneshot::channel();
        let run = daemon.run_with_ready_signal(|| {
            ready.send(()).unwrap();
            Ok(())
        });
        let request = async {
            bound.await.unwrap();
            let mut stream = tokio::net::UnixStream::connect(socket).await.unwrap();
            send_message(
                &mut stream,
                &DaemonRequest::CreateOverlaybdRuntimeDevice {
                    image: Box::new(image),
                    source_root: dir.path().to_path_buf(),
                    global_config,
                    runtime_dir: dir.path().join("runtime"),
                    read_only: true,
                    runtime_upper_mode: UpperMode::Sparse,
                    requested_virtual_size: None,
                    known_source_virtual_size: None,
                    allow_shrink: false,
                },
            )
            .await
            .unwrap();
            let response = recv_message::<DaemonResponse>(&mut stream)
                .await
                .unwrap()
                .unwrap();
            daemon.request_shutdown();
            response
        };
        let (exit, response) = tokio::time::timeout(Duration::from_secs(15), async {
            tokio::join!(run, request)
        })
        .await
        .expect("daemon should reply and shut down");
        exit.unwrap();
        registry_task.abort();

        let DaemonResponse::Error {
            message,
            registry: Some(failure),
        } = response
        else {
            panic!("expected a classified registry error, got {response:?}");
        };
        assert!(message.contains("http status 429"), "{message}");
        assert_eq!(failure.reason, "registry_blob_lookup_failed");
        assert_eq!(failure.upstream_status, Some(429));
    }

    #[tokio::test]
    async fn server_shutdown_via_request() {
        let dir = tempfile::tempdir().unwrap();
        let sock_path = dir.path().join("server.sock");

        let image_service = test_image_service(dir.path()).await;
        let (ctrl_ring, _handle) = spawn_io_ring_worker::<io_uring::squeue::Entry128>(0);
        let server = UblkDaemonServer::new(
            sock_path.clone(),
            ctrl_ring,
            image_service,
            dir.path().join("resize-overlaybd-global.json"),
        );

        // Run server in background.
        let server_task = tokio::spawn(async move { server.run().await });

        // Wait a bit for the server to start listening.
        tokio::time::sleep(Duration::from_millis(100)).await;

        // Send a Shutdown request.
        let mut stream = tokio::net::UnixStream::connect(&sock_path).await.unwrap();
        send_message(&mut stream, &DaemonRequest::Shutdown)
            .await
            .unwrap();

        // Server should exit cleanly.
        let result = tokio::time::timeout(Duration::from_secs(5), server_task)
            .await
            .expect("server should stop within 5s")
            .expect("task should not panic");
        assert!(result.is_ok(), "server should exit without error");

        // Socket file should be cleaned up.
        assert!(
            !sock_path.exists(),
            "socket file should be removed after shutdown"
        );
    }

    #[tokio::test]
    async fn server_shutdown_via_notify() {
        let dir = tempfile::tempdir().unwrap();
        let sock_path = dir.path().join("server.sock");

        let image_service = test_image_service(dir.path()).await;
        let (ctrl_ring, _handle) = spawn_io_ring_worker::<io_uring::squeue::Entry128>(0);
        let server = Arc::new(UblkDaemonServer::new(
            sock_path.clone(),
            ctrl_ring,
            image_service,
            dir.path().join("resize-overlaybd-global.json"),
        ));

        let server_clone = Arc::clone(&server);
        let server_task = tokio::spawn(async move { server_clone.run().await });

        // Wait for the server to start.
        tokio::time::sleep(Duration::from_millis(100)).await;

        // Request shutdown via the notify mechanism.
        server.request_shutdown();

        let result = tokio::time::timeout(Duration::from_secs(5), server_task)
            .await
            .expect("server should stop within 5s")
            .expect("task should not panic");
        assert!(result.is_ok(), "server should exit without error");
    }

    #[tokio::test]
    async fn server_cleans_up_stale_socket() {
        let dir = tempfile::tempdir().unwrap();
        let sock_path = dir.path().join("server.sock");

        // Create a stale socket file (not actively listened on).
        let _stale = std::os::unix::net::UnixListener::bind(&sock_path).unwrap();
        drop(_stale);
        // The file exists but nobody is listening.
        assert!(sock_path.exists(), "stale socket should exist");

        let image_service = test_image_service(dir.path()).await;
        let (ctrl_ring, _handle) = spawn_io_ring_worker::<io_uring::squeue::Entry128>(0);
        let server = Arc::new(UblkDaemonServer::new(
            sock_path.clone(),
            ctrl_ring,
            image_service,
            dir.path().join("resize-overlaybd-global.json"),
        ));

        let server_clone = Arc::clone(&server);
        let server_task = tokio::spawn(async move { server_clone.run().await });

        // Wait for server to start (it should clean up the stale socket and rebind).
        tokio::time::sleep(Duration::from_millis(100)).await;

        // Verify we can connect to the new server.
        let mut stream = tokio::net::UnixStream::connect(&sock_path).await.unwrap();
        send_message(&mut stream, &DaemonRequest::Shutdown)
            .await
            .unwrap();

        let result = tokio::time::timeout(Duration::from_secs(5), server_task)
            .await
            .expect("server should stop within 5s")
            .expect("task should not panic");
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn server_rejects_in_use_socket() {
        let dir = tempfile::tempdir().unwrap();
        let sock_path = dir.path().join("server.sock");

        // Create a socket that IS actively being listened on.
        let _active_listener = std::os::unix::net::UnixListener::bind(&sock_path).unwrap();

        let image_service = test_image_service(dir.path()).await;
        let (ctrl_ring, _handle) = spawn_io_ring_worker::<io_uring::squeue::Entry128>(0);
        let server = UblkDaemonServer::new(
            sock_path.clone(),
            ctrl_ring,
            image_service,
            dir.path().join("resize-overlaybd-global.json"),
        );

        // Server should fail because the socket is in use.
        let result = server.run().await;
        assert!(result.is_err());
        let msg = format!("{:#}", result.unwrap_err());
        assert!(msg.contains("in use"), "expected 'in use' error: {msg}");
    }

    #[tokio::test]
    async fn server_handles_client_disconnect() {
        let dir = tempfile::tempdir().unwrap();
        let sock_path = dir.path().join("server.sock");

        let image_service = test_image_service(dir.path()).await;
        let (ctrl_ring, _handle) = spawn_io_ring_worker::<io_uring::squeue::Entry128>(0);
        let server = Arc::new(UblkDaemonServer::new(
            sock_path.clone(),
            ctrl_ring,
            image_service,
            dir.path().join("resize-overlaybd-global.json"),
        ));

        let server_clone = Arc::clone(&server);
        let server_task = tokio::spawn(async move { server_clone.run().await });

        tokio::time::sleep(Duration::from_millis(100)).await;

        // Connect and disconnect without sending anything.
        {
            let _stream = tokio::net::UnixStream::connect(&sock_path).await.unwrap();
            // Drop immediately.
        }

        // Give server a moment to handle the disconnection.
        tokio::time::sleep(Duration::from_millis(100)).await;

        // Server should still be running.
        assert!(
            !server_task.is_finished(),
            "server should survive client disconnect"
        );

        // Shut down cleanly.
        server.request_shutdown();
        let result = tokio::time::timeout(Duration::from_secs(5), server_task)
            .await
            .expect("should stop")
            .expect("no panic");
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn server_handles_invalid_request() {
        use tokio::io::AsyncWriteExt;

        let dir = tempfile::tempdir().unwrap();
        let sock_path = dir.path().join("server.sock");

        let image_service = test_image_service(dir.path()).await;
        let (ctrl_ring, _handle) = spawn_io_ring_worker::<io_uring::squeue::Entry128>(0);
        let server = Arc::new(UblkDaemonServer::new(
            sock_path.clone(),
            ctrl_ring,
            image_service,
            dir.path().join("resize-overlaybd-global.json"),
        ));

        let server_clone = Arc::clone(&server);
        let server_task = tokio::spawn(async move { server_clone.run().await });

        tokio::time::sleep(Duration::from_millis(100)).await;

        // Send garbage data.
        {
            let mut stream = tokio::net::UnixStream::connect(&sock_path).await.unwrap();
            let garbage = b"not json at all";
            let len = garbage.len() as u32;
            stream.write_all(&len.to_be_bytes()).await.unwrap();
            stream.write_all(garbage).await.unwrap();
            stream.flush().await.unwrap();
            // Give server time to process.
            tokio::time::sleep(Duration::from_millis(100)).await;
        }

        // Server should still be running (error logged, connection closed).
        assert!(
            !server_task.is_finished(),
            "server should survive invalid request"
        );

        server.request_shutdown();
        let result = tokio::time::timeout(Duration::from_secs(5), server_task)
            .await
            .expect("should stop")
            .expect("no panic");
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn server_handles_delete_nonexistent_device() {
        let dir = tempfile::tempdir().unwrap();
        let sock_path = dir.path().join("server.sock");

        let image_service = test_image_service(dir.path()).await;
        let (ctrl_ring, _handle) = spawn_io_ring_worker::<io_uring::squeue::Entry128>(0);
        let server = Arc::new(UblkDaemonServer::new(
            sock_path.clone(),
            ctrl_ring,
            image_service,
            dir.path().join("resize-overlaybd-global.json"),
        ));

        let server_clone = Arc::clone(&server);
        let server_task = tokio::spawn(async move { server_clone.run().await });

        tokio::time::sleep(Duration::from_millis(100)).await;

        // Send a Delete request for a device that doesn't exist.
        let mut stream = tokio::net::UnixStream::connect(&sock_path).await.unwrap();
        send_message(&mut stream, &DaemonRequest::Delete { dev_id: 999 })
            .await
            .unwrap();

        let resp: DaemonResponse = recv_message(&mut stream).await.unwrap().unwrap();
        match resp {
            DaemonResponse::Error { message, .. } => {
                assert!(
                    message.contains("not found"),
                    "expected 'not found' in error: {message}"
                );
            }
            other => panic!("expected Error response, got: {other:?}"),
        }

        // Clean up.
        server.request_shutdown();
        let _ = tokio::time::timeout(Duration::from_secs(5), server_task).await;
    }

    #[tokio::test]
    async fn server_handles_snapshot_nonexistent_device() {
        let dir = tempfile::tempdir().unwrap();
        let sock_path = dir.path().join("server.sock");

        let image_service = test_image_service(dir.path()).await;
        let (ctrl_ring, _handle) = spawn_io_ring_worker::<io_uring::squeue::Entry128>(0);
        let server = Arc::new(UblkDaemonServer::new(
            sock_path.clone(),
            ctrl_ring,
            image_service,
            dir.path().join("resize-overlaybd-global.json"),
        ));

        let server_clone = Arc::clone(&server);
        let server_task = tokio::spawn(async move { server_clone.run().await });

        tokio::time::sleep(Duration::from_millis(100)).await;

        let mut stream = tokio::net::UnixStream::connect(&sock_path).await.unwrap();
        send_message(
            &mut stream,
            &DaemonRequest::SnapshotDevice {
                dev_id: 888,
                compact_from: None,
                compute_compaction_digest: false,
            },
        )
        .await
        .unwrap();

        let resp: DaemonResponse = recv_message(&mut stream).await.unwrap().unwrap();
        match resp {
            DaemonResponse::Error { message, .. } => {
                assert!(
                    message.contains("not found"),
                    "expected 'not found' in error: {message}"
                );
            }
            other => panic!("expected Error response, got: {other:?}"),
        }

        server.request_shutdown();
        let _ = tokio::time::timeout(Duration::from_secs(5), server_task).await;
    }

    // ── Pool RPC tests ──────────────────────────────────────────────────────

    #[tokio::test]
    async fn get_features_success() {
        let server = MockServer::start(Box::new(|req| match req {
            DaemonRequest::GetFeatures => DaemonResponse::Features { flags: 0x0001 },
            _ => DaemonResponse::Error {
                registry: None,
                message: "unexpected request".into(),
            },
        }))
        .await;

        let client = server.client();
        let flags = client.get_features().await.unwrap();
        assert_eq!(flags, 0x0001);
    }

    #[tokio::test]
    async fn acquire_overlaybd_exclusive_success() {
        let server = MockServer::start(Box::new(|req| match req {
            DaemonRequest::AcquireOverlaybd { .. } => DaemonResponse::DeviceAcquired {
                dev_id: 10,
                device_path: PathBuf::from("/dev/ublkb10"),
                image_config_path: PathBuf::from("/tmp/image.json"),
            },
            _ => DaemonResponse::Error {
                registry: None,
                message: "unexpected request".into(),
            },
        }))
        .await;

        let client = server.client();
        let (dev_id, path, _) = client
            .acquire_overlaybd(
                Path::new("/tmp/image.json"),
                Path::new("/global.json"),
                Some(1024 * 1024 * 1024), // 1GB
                uvm_ublk_daemon::AccessMode::Exclusive,
            )
            .await
            .unwrap();
        assert_eq!(dev_id, 10);
        assert_eq!(path, PathBuf::from("/dev/ublkb10"));
    }

    #[tokio::test]
    async fn acquire_overlaybd_shared_uses_image_capacity() {
        let server = MockServer::start(Box::new(|req| match req {
            DaemonRequest::AcquireOverlaybd {
                access_mode,
                virtual_size,
                ..
            } => {
                assert_eq!(virtual_size, None);
                assert_eq!(access_mode, uvm_ublk_daemon::AccessMode::Shared);
                DaemonResponse::DeviceAcquired {
                    dev_id: 20,
                    device_path: PathBuf::from("/dev/ublkb20"),
                    image_config_path: PathBuf::from("/actual/first-opener/image.json"),
                }
            }
            _ => DaemonResponse::Error {
                registry: None,
                message: "unexpected request".into(),
            },
        }))
        .await;

        let client = server.client();

        let (dev_id, path, image_config) = client
            .acquire_overlaybd(
                Path::new("/tmp/mem.json"),
                Path::new("/global.json"),
                None,
                uvm_ublk_daemon::AccessMode::Shared,
            )
            .await
            .unwrap();
        assert_eq!(dev_id, 20);
        assert_eq!(
            image_config,
            PathBuf::from("/actual/first-opener/image.json")
        );
        assert_eq!(path, PathBuf::from("/dev/ublkb20"));
    }

    #[tokio::test]
    async fn release_overlaybd_success() {
        let server = MockServer::start(Box::new(|req| match req {
            DaemonRequest::ReleaseOverlaybd { dev_id } => {
                assert_eq!(dev_id, 15);
                DaemonResponse::Released
            }
            _ => DaemonResponse::Error {
                registry: None,
                message: "unexpected request".into(),
            },
        }))
        .await;

        let client = server.client();
        client.release_overlaybd(15).await.unwrap();
    }

    #[tokio::test]
    async fn acquire_overlaybd_error() {
        let server = MockServer::start(Box::new(|req| match req {
            DaemonRequest::AcquireOverlaybd { .. } => DaemonResponse::Error {
                registry: None,
                message: "pool not enabled".into(),
            },
            _ => DaemonResponse::Error {
                registry: None,
                message: "unexpected request".into(),
            },
        }))
        .await;

        let client = server.client();
        let result = client
            .acquire_overlaybd(
                Path::new("/tmp/image.json"),
                Path::new("/global.json"),
                Some(1024 * 1024 * 1024),
                uvm_ublk_daemon::AccessMode::Exclusive,
            )
            .await;
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("pool not enabled"));
    }
}
