use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::Result;
use overlaybd::{
    backend::local::LocalFile,
    index_file::{create_file_rw, LayerInfo},
    virtual_file::VirtualFile,
};
use serde_json::json;

use crate::digest::FileDigest;

pub(crate) async fn write_built_image(root: &Path) -> Result<PathBuf> {
    std::fs::create_dir_all(root)?;
    let layer = root.join("base.overlaybd.commit");
    let info = LayerInfo::new(
        Arc::new(LocalFile::new(&layer)?),
        Some(Arc::new(LocalFile::new(root.join("base.index"))?)),
        4 * 1024 * 1024,
    );
    let uuid = info.uuid;
    let rw = create_file_rw(info).await?;
    rw.write_at(0, &[0x42; 4096]).await?;
    rw.close_seal().await?;
    let descriptor = FileDigest::describe(&layer).await?;
    let config = root.join("image.json");
    std::fs::write(
        &config,
        serde_json::to_vec(&json!({
            "repoBlobUrl": "",
            "lowers": [{
                "file": layer,
                "digest": descriptor.sha256,
                "size": descriptor.size,
                "uuid": uuid.to_string(),
            }],
            "upper": {},
            "resultFile": "",
        }))?,
    )?;
    Ok(config)
}

pub(crate) fn install_fake_regctl(dir: &Path, script: &str) -> PathBuf {
    // Write in a child and wait for it to exit. Writing in this test process
    // lets concurrent forks inherit the writable fd and cause ETXTBSY even
    // after we close it and rename the file; CLOEXEC only closes it at exec.
    let binary = dir.join("regctl");
    let status = std::process::Command::new("/bin/sh")
        .arg("-c")
        .arg("printf '%s' \"$2\" > \"$1\" && chmod 755 \"$1\"")
        .arg("install-fake-regctl")
        .arg(&binary)
        .arg(script)
        .status()
        .expect("install fake regctl");
    assert!(status.success(), "install fake regctl: {status}");
    binary
}

/// How a [`FakeRegistry`] asks its clients to log in.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FakeRegistryLogin {
    None,
    Basic,
    Token,
}

/// An OCI registry on a loopback port that serves manifests and counts what
/// it is asked.
pub(crate) struct FakeRegistry {
    /// `127.0.0.1:<port>`, the registry host of image references.
    pub(crate) host: String,
    state: std::sync::Arc<FakeRegistryState>,
    server: tokio::task::JoinHandle<()>,
}

struct FakeRegistryState {
    login: FakeRegistryLogin,
    manifests: std::sync::Mutex<std::collections::HashMap<String, Vec<u8>>>,
    /// For each request, whether it carried the login of this registry.
    requests: std::sync::Mutex<Vec<bool>>,
    /// How long a request that carries a login waits for its answer.
    login_delay: std::sync::Mutex<std::time::Duration>,
    /// The paths that answer with a redirect to `/storage/<path>`.
    redirects: std::sync::Mutex<std::collections::HashSet<String>>,
    /// For each request to a storage address, whether it carried an
    /// `Authorization`.
    storage_requests: std::sync::Mutex<Vec<bool>>,
    /// How long a request to a storage address waits for its answer.
    storage_delay: std::sync::Mutex<std::time::Duration>,
    connections: std::sync::atomic::AtomicUsize,
}

impl FakeRegistry {
    pub(crate) const USERNAME: &'static str = "reader";
    pub(crate) const PASSWORD: &'static str = "registry-secret";

    pub(crate) async fn start(login: FakeRegistryLogin) -> Self {
        use axum::serve::ListenerExt;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind fake registry");
        let host = listener
            .local_addr()
            .expect("fake registry address")
            .to_string();
        let state = std::sync::Arc::new(FakeRegistryState {
            login,
            manifests: Default::default(),
            requests: Default::default(),
            login_delay: Default::default(),
            redirects: Default::default(),
            storage_requests: Default::default(),
            storage_delay: Default::default(),
            connections: Default::default(),
        });
        let connections = std::sync::Arc::clone(&state);
        let listener = listener.tap_io(move |_| {
            connections
                .connections
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        });
        let router = axum::Router::new()
            .fallback(fake_registry_request)
            .with_state(std::sync::Arc::clone(&state));
        let server = tokio::spawn(async move {
            axum::serve(listener, router).await.expect("fake registry");
        });
        Self {
            host,
            state,
            server,
        }
    }

    /// Serves `body` as `repository:reference` and under its digest. Returns
    /// the digest.
    pub(crate) fn put_manifest(&self, repository: &str, reference: &str, body: &[u8]) -> String {
        let digest = crate::digest::sha256_digest(body);
        let mut manifests = self.state.manifests.lock().unwrap();
        for reference in [reference, &digest] {
            manifests.insert(format!("{repository}/manifests/{reference}"), body.to_vec());
        }
        digest
    }

    /// Serves `body` at `/v2/<path>`.
    pub(crate) fn put(&self, path: &str, body: &[u8]) {
        let mut manifests = self.state.manifests.lock().unwrap();
        manifests.insert(path.to_owned(), body.to_vec());
    }

    /// Serves `body` as a blob of `repository`. Returns its digest.
    pub(crate) fn put_blob(&self, repository: &str, body: &[u8]) -> String {
        let digest = crate::digest::sha256_digest(body);
        self.put(&format!("{repository}/blobs/{digest}"), body);
        digest
    }

    /// Answers `/v2/<path>` with a redirect to a storage address, which
    /// serves `body` to anyone.
    pub(crate) fn put_behind_redirect(&self, path: &str, body: &[u8]) {
        self.put(&format!("storage/{path}"), body);
        self.redirect(path);
    }

    /// Answers `/v2/<path>` with a redirect to a storage address.
    pub(crate) fn redirect(&self, path: &str) {
        self.state.redirects.lock().unwrap().insert(path.to_owned());
    }

    /// How many requests reached a storage address, and how many of them
    /// carried an `Authorization`.
    pub(crate) fn storage_requests(&self) -> (usize, usize) {
        let requests = self.state.storage_requests.lock().unwrap();
        let with_authorization = requests.iter().filter(|carried| **carried).count();
        (requests.len(), with_authorization)
    }

    /// Writes a Docker configuration into `dir` whose `auths` hold a login
    /// for this registry with `password`.
    pub(crate) fn docker_config(&self, dir: &Path, password: &str) -> PathBuf {
        use base64::Engine as _;

        let login = base64::engine::general_purpose::STANDARD
            .encode(format!("{}:{password}", Self::USERNAME));
        let path = dir.join("config.json");
        let config = json!({"auths": {self.host.as_str(): {"auth": login}}});
        std::fs::write(&path, config.to_string()).expect("write Docker config");
        path
    }

    /// Makes every request to a storage address wait `delay` for its answer.
    pub(crate) fn answer_storage_after(&self, delay: std::time::Duration) {
        *self.state.storage_delay.lock().unwrap() = delay;
    }

    /// Makes every request that carries a login wait `delay` for its answer.
    pub(crate) fn answer_logins_after(&self, delay: std::time::Duration) {
        *self.state.login_delay.lock().unwrap() = delay;
    }

    pub(crate) fn requests(&self) -> usize {
        self.state.requests.lock().unwrap().len()
    }

    /// Returns when the registry has received `count` requests.
    pub(crate) async fn received(&self, count: usize) {
        while self.requests() < count {
            tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        }
    }

    pub(crate) fn requests_with_login(&self) -> usize {
        let requests = self.state.requests.lock().unwrap();
        requests.iter().filter(|with_login| **with_login).count()
    }

    pub(crate) fn connections(&self) -> usize {
        self.state
            .connections
            .load(std::sync::atomic::Ordering::SeqCst)
    }
}

impl Drop for FakeRegistry {
    fn drop(&mut self) {
        self.server.abort();
    }
}

async fn fake_registry_request(
    axum::extract::State(state): axum::extract::State<std::sync::Arc<FakeRegistryState>>,
    request: axum::extract::Request,
) -> axum::response::Response {
    use axum::http::{header, StatusCode};
    use axum::response::IntoResponse;
    use base64::Engine as _;

    let expected = format!(
        "Basic {}",
        base64::engine::general_purpose::STANDARD.encode(format!(
            "{}:{}",
            FakeRegistry::USERNAME,
            FakeRegistry::PASSWORD
        ))
    );
    // Blob storage is another service: it serves a signed address to anyone.
    if let Some(path) = request.uri().path().strip_prefix("/storage/") {
        let carried_authorization = request.headers().contains_key(header::AUTHORIZATION);
        state
            .storage_requests
            .lock()
            .unwrap()
            .push(carried_authorization);
        let storage_delay = *state.storage_delay.lock().unwrap();
        tokio::time::sleep(storage_delay).await;
        // A storage address can be made to redirect once more.
        let again = format!("storage/{path}");
        if state.redirects.lock().unwrap().contains(&again) {
            return (
                StatusCode::TEMPORARY_REDIRECT,
                [(header::LOCATION, format!("/storage/{again}"))],
            )
                .into_response();
        }
        return match state
            .manifests
            .lock()
            .unwrap()
            .get(&format!("storage/{path}"))
        {
            Some(blob) => blob.clone().into_response(),
            None => StatusCode::NOT_FOUND.into_response(),
        };
    }
    let logged_in = request
        .headers()
        .get(header::AUTHORIZATION)
        .is_some_and(|login| login.as_bytes() == expected.as_bytes());
    state.requests.lock().unwrap().push(logged_in);
    let login_delay = *state.login_delay.lock().unwrap();
    if request.headers().contains_key(header::AUTHORIZATION) {
        tokio::time::sleep(login_delay).await;
    }
    let challenge = match state.login {
        FakeRegistryLogin::None => None,
        FakeRegistryLogin::Basic => (!logged_in).then_some("Basic realm=\"fake registry\""),
        FakeRegistryLogin::Token => Some("Bearer realm=\"https://token.invalid/token\""),
    };
    if let Some(challenge) = challenge {
        return (
            StatusCode::UNAUTHORIZED,
            [(header::WWW_AUTHENTICATE, challenge)],
        )
            .into_response();
    }
    let key = request.uri().path().trim_start_matches("/v2/");
    if state.redirects.lock().unwrap().contains(key) {
        return (
            StatusCode::TEMPORARY_REDIRECT,
            [(header::LOCATION, format!("/storage/{key}"))],
        )
            .into_response();
    }
    match state.manifests.lock().unwrap().get(key) {
        Some(manifest) => (
            [(
                header::CONTENT_TYPE,
                "application/vnd.oci.image.manifest.v1+json",
            )],
            manifest.clone(),
        )
            .into_response(),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}
