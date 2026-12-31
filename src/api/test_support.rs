use std::sync::Arc;

use axum::{
    body::Body,
    extract::Request,
    http::{header, Method, Response, StatusCode},
};
use tower::ServiceExt;

use crate::{
    api::{impls::auth::API_KEY_HEADER, ApiImpl},
    api_key::ApiKey,
    cfg::AppConfig,
    image::ImageResolver,
    orchestrator::{FileBackedSandboxPersister, Orchestrator},
    snapshot::mock::test_snapshot_manager,
    template::TemplateBuilder,
};

pub(super) const TEST_API_KEY: &str =
    "e2b_0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

pub(super) async fn build_api() -> Arc<ApiImpl> {
    build_api_with_sandbox_proxy_domains(Vec::new()).await
}

pub(super) async fn build_api_with_sandbox_proxy_domains(domains: Vec<String>) -> Arc<ApiImpl> {
    // The metadata catalog lives under `root`; outlive the returned API.
    let root = tempfile::tempdir().unwrap().keep();
    let orchestrator = Orchestrator::new(
        crate::orchestrator::InMemoryMetadataStore::new(),
        crate::sandbox::SandboxFactory::new(),
        FileBackedSandboxPersister::new_for_test(root.as_path().to_path_buf()),
    )
    .await
    .unwrap();
    let (_meta_server, snapshot_manager) = test_snapshot_manager(root.as_path()).await;
    let snapshot_manager = Arc::new(snapshot_manager);
    let meta = snapshot_manager.meta().clone();
    let template_builder = TemplateBuilder::new();
    let image_resolver = Arc::new(
        ImageResolver::new(&AppConfig::default())
            .with_repository(snapshot_manager.repository(), meta.clone()),
    );
    let volume_manager = Arc::new(crate::volume::VolumeManager::open_with_metadata(
        root.as_path().join("volumes"),
        snapshot_manager.repository(),
        meta.clone(),
    ));
    Arc::new(ApiImpl::new(
        orchestrator,
        snapshot_manager,
        template_builder,
        image_resolver,
        volume_manager,
        None,
        domains,
        ApiKey::new(TEST_API_KEY).unwrap(),
    ))
}

pub(super) async fn control_plane_request(
    app: &axum::Router,
    method: Method,
    uri: impl AsRef<str>,
    body: impl Into<Body>,
) -> Response<Body> {
    app.clone()
        .oneshot(
            Request::builder()
                .method(method)
                .uri(uri.as_ref())
                .header(header::HOST, "localhost")
                .header(API_KEY_HEADER, TEST_API_KEY)
                .header(header::CONTENT_TYPE, "application/json")
                .body(body.into())
                .unwrap(),
        )
        .await
        .unwrap()
}

pub(super) async fn get_status(
    app: &axum::Router,
    uri: &str,
    headers: &[(&str, &str)],
) -> StatusCode {
    let mut request = Request::builder()
        .uri(uri)
        .header(header::HOST, "localhost");
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    app.clone()
        .oneshot(request.body(Body::empty()).unwrap())
        .await
        .unwrap()
        .status()
}
