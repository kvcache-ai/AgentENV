//! Unified metadata RPC protocol over direct in-process dispatch or HTTP JSON.

use std::future::Future;
use std::io;
use std::sync::Arc;
use std::time::Duration;

use agentenv_domain::{
    ApiKeyHash, ApiKeyIdentity, ApiKeyRecord, BuildJobRecord, BuildJobTransition, BuildTarget,
    ImageTag, ImageTagRecord, NewApiKey, PublishedImage, ResourceKind, Scope, SnapshotId,
    SnapshotListCursor, SnapshotListFilter, SnapshotRecord, TeamId, TeamLimits, TeamRecord,
    TeamSlug, TeamUpdate, TeamUpsert, VolumeLeaseOp, VolumeRecord,
};
use axum::extract::{DefaultBodyLimit, State};
use axum::routing::post;
use axum::{Json, Router};
use serde::de::DeserializeOwned;
use serde::Serialize;
use tokio::net::TcpListener;
use uuid::Uuid;

use crate::{GcReport, MetaError, MetaResult, MetaServer, SnapshotEntry, TemplateEntry};

const DEFAULT_RPC_TIMEOUT: Duration = Duration::from_secs(60);
const GC_RPC_TIMEOUT: Duration = Duration::from_secs(3600);

/// Unified metadata client.
///
/// Embedded clients invoke [`MetaServer`] directly with zero serialization overhead.
/// HTTP clients use a pooled `reqwest::Client`: read-only calls retry once on
/// transport errors (for example a stale keep-alive socket after service restart),
/// while mutating calls never retry so callers preserve lost-response recovery semantics.
#[derive(Clone)]
pub struct MetaClient {
    inner: MetaClientInner,
}

#[derive(Clone)]
enum MetaClientInner {
    Embedded(MetaServer),
    Http {
        client: reqwest::Client,
        base_url: String,
    },
}

impl std::fmt::Debug for MetaClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.inner {
            MetaClientInner::Embedded(_) => f.write_str("MetaClient::Embedded"),
            MetaClientInner::Http { base_url, .. } => {
                f.debug_tuple("MetaClient::Http").field(base_url).finish()
            }
        }
    }
}

fn is_retryable_transport_error(error: &reqwest::Error) -> bool {
    error.is_connect() || error.is_request() || error.is_body()
}

impl MetaClient {
    /// Closes the underlying embedded [`MetaServer`] when running in-process.
    /// No-op for HTTP clients, whose server lifecycle is managed externally.
    pub async fn close(&self) {
        if let MetaClientInner::Embedded(server) = &self.inner {
            server.close().await;
        }
    }

    /// Spawns periodic background GC when backed by an embedded [`MetaServer`].
    /// Returns `None` for HTTP clients because the remote metadata service owns GC.
    pub fn spawn_background_gc(
        &self,
        interval: Duration,
        limit: u32,
        stop: tokio::sync::watch::Receiver<bool>,
    ) -> Option<tokio::task::JoinHandle<()>> {
        match &self.inner {
            MetaClientInner::Embedded(server) => {
                Some(server.spawn_background_gc(interval, limit, stop))
            }
            MetaClientInner::Http { .. } => None,
        }
    }

    async fn http_call<Req, Resp>(
        client: &reqwest::Client,
        base_url: &str,
        op_name: &str,
        body: &Req,
        retry_on_transport_error: bool,
        timeout: Duration,
    ) -> MetaResult<Resp>
    where
        Req: Serialize + ?Sized,
        Resp: DeserializeOwned,
    {
        let url = format!("{base_url}/rpc/v1/{op_name}");
        for attempt in 0..=usize::from(retry_on_transport_error) {
            let result = async {
                let response = client.post(&url).timeout(timeout).json(body).send().await?;
                if !response.status().is_success() {
                    return Ok(Err(MetaError::backend(
                        op_name,
                        format!("metadata service returned HTTP {}", response.status()),
                    )));
                }
                response.json::<MetaResult<Resp>>().await
            }
            .await;
            match result {
                Ok(payload) => return payload,
                Err(error)
                    if attempt == 0
                        && retry_on_transport_error
                        && is_retryable_transport_error(&error) =>
                {
                    continue;
                }
                Err(error) => return Err(MetaError::backend(op_name, error)),
            }
        }
        unreachable!("loop returns on final attempt")
    }
}

/// Declares the metadata HTTP RPC routes, server handlers, and dual-mode client methods
/// from one single source of truth.
macro_rules! define_meta_rpc {
    (
        $(
            $kind:ident fn $name:ident($($arg:ident: $ty:ty => $server_arg:expr),* $(,)?) -> $ret:ty;
        )*
    ) => {
        mod handlers {
            use super::*;

            pub(super) async fn collect_garbage(
                State(server): State<MetaServer>,
                Json((limit,)): Json<(u32,)>,
            ) -> Json<MetaResult<GcReport>> {
                // Keep claimed layer deletions running when an operator disconnects.
                let active = server.active_collections.clone().read_owned().await;
                let result = tokio::spawn(async move {
                    let _active = active;
                    MetaServer::collect_garbage(&server, limit).await
                })
                .await
                .map_err(|error| MetaError::backend("finish collection", error))
                .and_then(|res| res);
                Json(result)
            }

            $(
                pub(super) async fn $name(
                    State(server): State<MetaServer>,
                    Json(($($arg,)*)): Json<($($ty,)*)>,
                ) -> Json<MetaResult<$ret>> {
                    Json(Box::pin(MetaServer::$name(&server, $($server_arg),*)).await)
                }
            )*
        }

        fn build_router(server: MetaServer) -> Router {
            Router::new()
                .route("/rpc/v1/collect_garbage", post(handlers::collect_garbage))
                $(.route(concat!("/rpc/v1/", stringify!($name)), post(handlers::$name)))*
                .layer(DefaultBodyLimit::disable())
                .with_state(server)
        }

        impl MetaClient {
            pub async fn collect_garbage(&self, limit: u32) -> MetaResult<GcReport> {
                match &self.inner {
                    MetaClientInner::Embedded(server) => server.collect_garbage(limit).await,
                    MetaClientInner::Http { client, base_url } => {
                        Self::http_call(
                            client,
                            base_url,
                            "collect_garbage",
                            &(limit,),
                            false,
                            GC_RPC_TIMEOUT,
                        )
                        .await
                    }
                }
            }

            $(
                define_meta_rpc!(@client $kind fn $name($($arg: $ty => $server_arg),*) -> $ret);
            )*
        }
    };
    (@retry read) => { true };
    (@retry write) => { false };
    (@client $kind:ident fn $name:ident($($arg:ident: $ty:ty => $server_arg:expr),*) -> $ret:ty) => {
        pub async fn $name(&self, $($arg: $ty),*) -> MetaResult<$ret> {
            match &self.inner {
                MetaClientInner::Embedded(server) => {
                    Box::pin(MetaServer::$name(server, $($server_arg),*)).await
                }
                MetaClientInner::Http { client, base_url } => {
                    Self::http_call(
                        client,
                        base_url,
                        stringify!($name),
                        &($($arg,)*),
                        define_meta_rpc!(@retry $kind),
                        DEFAULT_RPC_TIMEOUT,
                    )
                    .await
                }
            }
        }
    };
}

define_meta_rpc! {
    // Health
    read fn health() -> ();

    // Snapshots
    read fn get_snapshot(scope: Scope => scope, reference: String => &reference) -> Option<SnapshotEntry>;
    read fn get_snapshot_by_id(reference: String => &reference) -> Option<SnapshotEntry>;
    read fn get_internal_snapshot(reference: String => &reference) -> Option<SnapshotEntry>;
    read fn list_templates(scope: Scope => scope, cursor: Option<SnapshotListCursor> => cursor, limit: Option<u32> => limit) -> Vec<TemplateEntry>;
    read fn list_snapshots(scope: Scope => scope, filter: SnapshotListFilter => filter) -> Vec<SnapshotEntry>;
    write fn register_snapshot(owner: TeamId => owner, record: SnapshotRecord => record, restored_layers: Vec<String> => &restored_layers) -> SnapshotEntry;
    write fn promote_snapshot(scope: Scope => scope, record: SnapshotRecord => record, restored_layers: Vec<String> => &restored_layers) -> Option<SnapshotEntry>;
    write fn retire_snapshot(scope: Scope => scope, id: SnapshotId => id) -> ();
    write fn retire_local_snapshots(owner_node_id: String => &owner_node_id) -> u64;
    write fn set_snapshot_public(owner: TeamId => owner, id: SnapshotId => id, public: bool => public) -> Option<SnapshotEntry>;
    write fn set_snapshot_internal(owner: TeamId => owner, id: SnapshotId => id, alias: String => &alias) -> bool;

    // GC pins (collect_garbage above)
    write fn register_pin(
        resource_kind: ResourceKind => resource_kind,
        resource_id: String => &resource_id,
        pin_id: Uuid => pin_id,
        owner_node_id: Option<String> => owner_node_id,
    ) -> ();
    write fn release_pin(
        resource_kind: ResourceKind => resource_kind,
        resource_id: String => &resource_id,
        pin_id: Uuid => pin_id,
    ) -> ();

    // Volumes
    read fn get_volume(scope: Scope => scope, reference: String => &reference) -> Option<VolumeRecord>;
    read fn get_volume_by_id(volume_id: String => &volume_id) -> Option<VolumeRecord>;
    read fn list_volumes(
        scope: Scope => scope,
        after_volume_id: Option<String> => after_volume_id.as_deref(),
        limit: u32 => limit,
    ) -> (Vec<VolumeRecord>, Option<String>);
    write fn create_volume(
        record: VolumeRecord => record,
        from_volume_id: Option<String> => from_volume_id.as_deref(),
        restored_layers: Vec<String> => &restored_layers,
    ) -> VolumeRecord;
    write fn update_volume(record: VolumeRecord => record, restored_layers: Vec<String> => &restored_layers) -> VolumeRecord;
    write fn delete_volume(scope: Scope => scope, reference: String => &reference) -> Option<String>;
    write fn update_volume_lease(scope: Scope => scope, reference: String => &reference, op: VolumeLeaseOp => op) -> Option<VolumeRecord>;
    write fn release_volume_lease(volume_id: String => &volume_id, owner: String => &owner) -> Option<VolumeRecord>;

    // Images & Tags
    read fn get_image(team: TeamId => team, digest: String => &digest) -> Option<PublishedImage>;
    read fn get_image_tag(team: TeamId => team, tag: ImageTag => &tag) -> Option<(ImageTagRecord, PublishedImage)>;
    write fn put_image(owner: TeamId => owner, image: PublishedImage => &image, restored_layers: Vec<String> => &restored_layers) -> String;
    write fn put_image_tag(
        owner: TeamId => owner,
        tag: ImageTag => &tag,
        digest: String => &digest,
        source_manifest_digest: Option<String> => source_manifest_digest.as_deref(),
    ) -> ();

    // Build Jobs
    read fn get_build_job(scope: Scope => scope, build_id: SnapshotId => &build_id) -> Option<BuildJobRecord>;
    read fn get_build_job_by_id(build_id: SnapshotId => &build_id) -> Option<BuildJobRecord>;
    read fn list_building_jobs(owner_node_id: String => &owner_node_id) -> Vec<BuildJobRecord>;
    write fn create_build_job(owner: TeamId => owner, build_id: SnapshotId => &build_id, target: BuildTarget => &target) -> BuildJobRecord;
    write fn update_build_job(build_id: SnapshotId => &build_id, transition: BuildJobTransition => transition) -> Option<BuildJobRecord>;
    write fn delete_build_job(build_id: SnapshotId => &build_id) -> bool;

    // Teams, API keys & limits
    write fn create_team(slug: TeamSlug => slug, name: String => name) -> TeamRecord;
    write fn create_team_with_email(
        slug: TeamSlug => slug,
        name: String => name,
        email: String => email,
    ) -> TeamRecord;
    write fn upsert_team(id: TeamId => id, upsert: TeamUpsert => upsert) -> (TeamRecord, bool);
    read fn get_team(id: TeamId => id) -> Option<TeamRecord>;
    read fn list_teams() -> Vec<TeamRecord>;
    write fn update_team(id: TeamId => id, update: TeamUpdate => update) -> Option<TeamRecord>;
    write fn create_api_key(key: NewApiKey => key) -> ApiKeyRecord;
    read fn list_api_keys(team: TeamId => team) -> Vec<ApiKeyRecord>;
    write fn delete_api_key(team: TeamId => team, key_id: Uuid => key_id) -> bool;
    read fn resolve_api_key(hash: ApiKeyHash => &hash) -> Option<ApiKeyIdentity>;
    write fn touch_api_key(key_id: Uuid => key_id, used_at_unix_ms: i64 => used_at_unix_ms) -> ();
    read fn get_team_limits(team: TeamId => team) -> TeamLimits;
    write fn put_team_limits(team: TeamId => team, limits: TeamLimits => limits) -> ();
}

pub fn embedded(server: MetaServer) -> MetaClient {
    MetaClient {
        inner: MetaClientInner::Embedded(server),
    }
}

/// Header carrying the shared service token on every metadata RPC request. The
/// token is the deployment's admin API key, which the service and its clients
/// already share.
const TOKEN_HEADER: &str = "x-api-key";

fn token_matches(expected: &[u8], presented: &[u8]) -> bool {
    use subtle::ConstantTimeEq;
    expected.len() == presented.len() && bool::from(expected.ct_eq(presented))
}

async fn require_token(
    State(token): State<Arc<str>>,
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    let mut values = request.headers().get_all(TOKEN_HEADER).iter();
    let authorized = matches!(
        (values.next(), values.next()),
        (Some(value), None) if token_matches(token.as_bytes(), value.as_bytes())
    );
    if !authorized {
        return axum::response::IntoResponse::into_response(axum::http::StatusCode::UNAUTHORIZED);
    }
    next.run(request).await
}

/// Connects to a metadata service that authenticates requests with `token`.
pub async fn connect(address: &str, token: &str) -> io::Result<MetaClient> {
    let mut token_value =
        reqwest::header::HeaderValue::from_str(token).map_err(io::Error::other)?;
    token_value.set_sensitive(true);
    let headers = reqwest::header::HeaderMap::from_iter([(
        reqwest::header::HeaderName::from_static(TOKEN_HEADER),
        token_value,
    )]);
    let client = reqwest::Client::builder()
        .no_proxy()
        // A redirect would forward the token to another origin.
        .redirect(reqwest::redirect::Policy::none())
        .default_headers(headers)
        .build()
        .map_err(io::Error::other)?;
    let trimmed = address.trim_end_matches('/');
    let base_url = if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
        trimmed.to_owned()
    } else {
        format!("http://{trimmed}")
    };
    let meta = MetaClient {
        inner: MetaClientInner::Http { client, base_url },
    };
    meta.health()
        .await
        .map_err(|error| io::Error::other(error.to_string()))?;
    Ok(meta)
}

/// Serves `server` to clients presenting `token`. Signal shutdown through
/// `shutdown`, then await this function before closing the database.
pub async fn serve_tcp(
    listener: TcpListener,
    server: MetaServer,
    token: &str,
    shutdown: impl Future<Output = io::Result<()>> + Send + 'static,
) -> io::Result<()> {
    if token.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "metadata service token must not be empty",
        ));
    }
    let router = build_router(server).layer(axum::middleware::from_fn_with_state(
        Arc::<str>::from(token),
        require_token,
    ));
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
    axum::serve(listener, router)
        .with_graceful_shutdown(async move {
            let _ = shutdown_tx.send(shutdown.await);
        })
        .await?;
    match shutdown_rx.await {
        Ok(shutdown_result) => shutdown_result,
        Err(_) => Ok(()),
    }
}
