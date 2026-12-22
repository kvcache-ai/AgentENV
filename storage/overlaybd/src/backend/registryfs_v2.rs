use super::local::LocalFile;
use crate::config::{AuthConfig, CredentialConfig, GlobalConfig, ImageAuthResponse};
use crate::download_gate::QosDomain;
use crate::io::virtual_file::VirtualFile;
use crate::metrics::{RegistryEndpoint, RemoteReadOperation, RemoteReadStatus};
use anyhow::{bail, Context, Result};
use async_trait::async_trait;
use backon::{BackoffBuilder, ConstantBackoff, ConstantBuilder};
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use base64::Engine;
use bytes::Bytes;
use dashmap::DashMap;
use reqwest::header::{
    AUTHORIZATION, CONTENT_LENGTH, CONTENT_RANGE, LOCATION, RANGE, WWW_AUTHENTICATE,
};
use reqwest::{Client, Identity, StatusCode, Url};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::cmp::min;
use std::collections::HashMap;
use std::fs;
use std::path::PathBuf;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};
use tokio::sync::{Mutex, Notify};

const MIN_TOKEN_LIFE: Duration = Duration::from_secs(30);
const MIN_URL_INFO_LIFE: Duration = Duration::from_secs(300);
const MIN_META_LIFE: Duration = Duration::from_secs(300);
const REGISTRY_AUTH_CHALLENGE_LIFE: Duration = Duration::from_secs(300);
const PROBE_PER_URL_LIFE: Duration = Duration::from_secs(30);
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(30);
const DEFAULT_RETRY_COUNT: u32 = 3;
const DEFAULT_UPLOAD_CHUNK_SIZE: usize = 128 * 1024 * 1024;
/// Wait before each retry. backon adds up to 100% jitter, so readers do not
/// retry together: 250-500 ms. With the default `download.tryCnt` of 5, a read
/// that keeps failing waits 1.25-2.5 s in total.
#[cfg(not(test))]
const RETRY_DELAY: Duration = Duration::from_millis(250);
#[cfg(test)]
const RETRY_DELAY: Duration = Duration::from_millis(2);
const HTTP_CLIENT_REFRESH_INTERVAL: Duration = Duration::from_secs(5 * 60);

#[derive(Debug, Clone)]
pub struct RegistryFsV2Options {
    pub timeout: Duration,
    pub retry_count: u32,
    pub user_agent: String,
    pub credential: CredentialConfig,
    pub accelerate_address: String,
    pub cert_file: String,
    pub key_file: String,
}

impl Default for RegistryFsV2Options {
    fn default() -> Self {
        Self {
            timeout: DEFAULT_TIMEOUT,
            retry_count: DEFAULT_RETRY_COUNT,
            user_agent: env!("CARGO_PKG_VERSION").to_string(),
            credential: CredentialConfig::default(),
            accelerate_address: String::new(),
            cert_file: String::new(),
            key_file: String::new(),
        }
    }
}

impl RegistryFsV2Options {
    pub fn from_global_config(cfg: &GlobalConfig) -> Self {
        let retry_count = if cfg.download.try_cnt <= 0 {
            DEFAULT_RETRY_COUNT
        } else {
            cfg.download.try_cnt as u32
        };
        let accelerate_address = if cfg.p2p_config.enable {
            cfg.p2p_config.address.clone()
        } else {
            String::new()
        };
        Self {
            timeout: DEFAULT_TIMEOUT,
            retry_count,
            user_agent: cfg.user_agent.clone(),
            credential: cfg.credential_config.clone(),
            accelerate_address,
            cert_file: cfg.cert_config.cert_file.clone(),
            key_file: cfg.cert_config.key_file.clone(),
        }
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
enum UrlMode {
    Redirect,
    SelfAuth,
}

#[derive(Debug, Clone)]
struct UrlInfo {
    mode: UrlMode,
    info: String,
    expire_at: Instant,
}

#[derive(Debug, Clone)]
struct CachedToken {
    token: String,
    expire_at: Instant,
}

#[derive(Debug, Clone)]
struct CachedMetaSize {
    size: u64,
    expire_at: Instant,
}

#[derive(Debug, Clone)]
enum CredentialMode {
    None,
    File(PathBuf),
    Http { endpoint: String, timeout: Duration },
    Static { username: String, password: String },
}

impl CredentialMode {
    fn from_config(cfg: &CredentialConfig) -> Result<Self> {
        match cfg.mode.as_str() {
            "" => Ok(Self::None),
            "file" => Ok(Self::File(PathBuf::from(&cfg.path))),
            "http" => {
                if cfg.path.is_empty() {
                    bail!("credentialConfig.path cannot be empty when mode=http");
                }
                let timeout = if cfg.timeout <= 0 {
                    Duration::from_secs(1)
                } else {
                    Duration::from_secs(cfg.timeout as u64)
                };
                Ok(Self::Http {
                    endpoint: cfg.path.clone(),
                    timeout,
                })
            }
            other => bail!("invalid credential mode {other}"),
        }
    }
}

#[derive(Debug, Clone)]
enum AuthChallenge {
    None,
    Basic,
    Bearer { auth_url: Url },
}

#[derive(Debug, Clone)]
enum RegistryAuthChallenge {
    None,
    Basic,
    Bearer { realm: String, service: String },
    ProbePerUrl,
}

#[derive(Debug, Clone)]
struct CachedRegistryAuthChallenge {
    challenge: RegistryAuthChallenge,
    expire_at: Instant,
}

#[derive(Debug, Clone)]
enum PreparedAuth {
    None,
    Basic { header: String },
    Bearer { header: String, cache_key: String },
    ProbePerUrl,
}

#[derive(Debug, Clone)]
struct BearerChallengeParts {
    realm: String,
    service: String,
    scope: Option<String>,
}

#[derive(Debug, Clone)]
struct BlobAuthContext {
    origin: String,
    ping_url: Url,
    scope: String,
}

#[derive(Debug)]
enum ActualUrlResponse {
    Success(UrlInfo),
    Unauthorized(StatusCode),
    Other(StatusCode),
}

impl PreparedAuth {
    fn header(&self) -> &str {
        match self {
            PreparedAuth::Basic { header } | PreparedAuth::Bearer { header, .. } => header,
            PreparedAuth::None | PreparedAuth::ProbePerUrl => "",
        }
    }

    fn bearer_cache_key(&self) -> Option<&str> {
        match self {
            PreparedAuth::Bearer { cache_key, .. } => Some(cache_key.as_str()),
            PreparedAuth::None | PreparedAuth::Basic { .. } | PreparedAuth::ProbePerUrl => None,
        }
    }
}

#[derive(Debug)]
struct RegistryFSImplV2 {
    client: Client,
    credential_mode: CredentialMode,
    timeout: Duration,
    retry_count: u32,
    accelerate_address: RwLock<String>,
    /// Cached bearer tokens keyed by the full token-endpoint URL
    /// (realm + service + scope), so that tokens for different registries or
    /// scopes never collide — even when the challenge omits `scope`.
    bearer_tokens: DashMap<String, CachedToken>,
    bearer_token_locks: DashMap<String, Arc<Mutex<()>>>,
    registry_auth_challenges: DashMap<String, CachedRegistryAuthChallenge>,
    registry_auth_locks: DashMap<String, Arc<Mutex<()>>>,
    url_infos: DashMap<String, UrlInfo>,
    meta_sizes: DashMap<String, CachedMetaSize>,
}

impl RegistryFSImplV2 {
    fn token_ttl() -> Duration {
        MIN_TOKEN_LIFE
    }

    fn meta_ttl() -> Duration {
        MIN_META_LIFE
    }

    fn registry_auth_challenge_ttl(challenge: &RegistryAuthChallenge) -> Duration {
        match challenge {
            RegistryAuthChallenge::ProbePerUrl => PROBE_PER_URL_LIFE,
            RegistryAuthChallenge::None
            | RegistryAuthChallenge::Basic
            | RegistryAuthChallenge::Bearer { .. } => REGISTRY_AUTH_CHALLENGE_LIFE,
        }
    }

    fn accelerate_address(&self) -> String {
        self.accelerate_address
            .read()
            .map(|x| x.clone())
            .unwrap_or_default()
    }

    /// The download QoS domain of the reads of `url`.
    fn qos_domain(&self, url: &str) -> QosDomain {
        if self.accelerate_address().trim().is_empty() {
            QosDomain::RegistryDirect(crate::metrics::normalize_host(url))
        } else {
            QosDomain::RegistryP2p
        }
    }

    /// Reports a rate limit or a timeout to the download QoS controller at the
    /// attempt of a read that gets it. These two are the hard congestion
    /// signals of the controller.
    ///
    /// The callers of a read report only its final result. Without this
    /// report, a refused attempt whose retry passes never reaches the
    /// controller, and background downloads keep their concurrency against a
    /// registry that has started to refuse requests.
    ///
    /// A read reports only its first such attempt, which `reported` records.
    /// The controller merges hard signals only when they are less than
    /// `EVAL_INTERVAL` apart, and the attempts of one read can be further
    /// apart. A report for each attempt would then halve the background limit
    /// each time, so one read that stays refused would take the limit to its
    /// floor.
    fn report_hard_congestion(&self, url: &str, err: &anyhow::Error, reported: &mut bool) {
        if *reported {
            return;
        }
        let status = RemoteReadStatus::from_error(err);
        if !crate::download_gate::is_hard_congestion(status) {
            return;
        }
        *reported = true;
        crate::download_gate::global_qos().report_remote_status(&self.qos_domain(url), status);
    }

    fn invalidate_url_info(&self, url: &str) {
        self.url_infos.remove(url);
    }

    fn invalidate_scope_token(&self, cache_key: &str) {
        self.bearer_tokens.remove(cache_key);
    }

    fn mark_probe_per_url(&self, origin: &str) {
        let challenge = RegistryAuthChallenge::ProbePerUrl;
        self.registry_auth_challenges.insert(
            origin.to_string(),
            CachedRegistryAuthChallenge {
                expire_at: Instant::now() + Self::registry_auth_challenge_ttl(&challenge),
                challenge,
            },
        );
    }

    fn invalidate_meta_size(&self, url: &str) {
        self.meta_sizes.remove(url);
    }

    async fn resolve_credentials(&self, remote_url: &str) -> Result<(String, String)> {
        ReadStage::Local.enter();
        match &self.credential_mode {
            CredentialMode::None => Ok((String::new(), String::new())),
            CredentialMode::File(path) => {
                let raw = fs::read_to_string(path).context("read credential file")?;
                let cfg: AuthConfig =
                    serde_json::from_str(&raw).context("parse credential file json failed")?;
                Ok(parse_auths(&cfg.auths, remote_url))
            }
            CredentialMode::Http { endpoint, timeout } => {
                let mut url = Url::parse(endpoint)
                    .context(format!("invalid credential http endpoint {endpoint}"))?;
                url.query_pairs_mut().append_pair("remote_url", remote_url);

                let resp = send_request(
                    RegistryEndpoint::Credential,
                    self.client.get(url).timeout(*timeout),
                )
                .await
                .context("request credential http failed")?;
                if resp.status() != StatusCode::OK {
                    return Err(http_status_error(resp, "credential http request failed"));
                }
                let body = resp
                    .text()
                    .await
                    .context("read credential http response body failed")?;
                let auth_resp: ImageAuthResponse = serde_json::from_str(&body)
                    .context("parse credential http response json failed")?;
                if !auth_resp.success {
                    bail!(
                        "credential http response failed, traceId={}",
                        auth_resp.trace_id
                    );
                }
                Ok(parse_auths(&auth_resp.data.auths, remote_url))
            }
            CredentialMode::Static { username, password } => {
                Ok((username.clone(), password.clone()))
            }
        }
    }

    async fn get_scope_auth(&self, url: &str) -> Result<AuthChallenge> {
        self.get_scope_auth_for(url, false).await
    }

    async fn get_scope_auth_for(&self, url: &str, push: bool) -> Result<AuthChallenge> {
        let stage = if push {
            ReadStage::Local
        } else {
            ReadStage::Lookup
        };
        stage.enter();
        let mut req = if push {
            self.client
                .post(url)
                .header("Content-Type", "application/octet-stream")
        } else {
            self.client.get(url).header(RANGE, "bytes=0-0")
        };
        req = req.timeout(self.timeout);
        let resp = send_request(RegistryEndpoint::Registry, req)
            .await
            .with_context(|| stage.context(None, format!("challenge request failed for {url}")))?;
        let status = resp.status();
        if status != StatusCode::UNAUTHORIZED && status != StatusCode::FORBIDDEN {
            return Ok(AuthChallenge::None);
        }
        let challenge = resp
            .headers()
            .get(WWW_AUTHENTICATE)
            .ok_or_else(|| stage.context(Some(status), "no WWW-Authenticate in response"))?
            .to_str()
            .with_context(|| stage.context(Some(status), "invalid WWW-Authenticate header"))?;
        parse_auth_challenge(challenge).map_err(|err| {
            if push {
                err
            } else {
                stage.context(Some(status), format!("{err:#}")).into()
            }
        })
    }

    async fn get_token(&self, remote_url: &str, auth_url: &Url) -> Result<String> {
        let (username, password) = self.resolve_credentials(remote_url).await?;
        let has_credentials = !username.is_empty();
        // Per the Docker Distribution token auth spec, the `account` query
        // parameter identifies the user on whose behalf the token is requested.
        // Registries like Harbor require it in addition to the Basic-auth header.
        let mut token_url = auth_url.clone();
        if has_credentials {
            token_url
                .query_pairs_mut()
                .append_pair("account", &username);
        }
        ReadStage::Token.enter();
        let mut req = self.client.get(token_url).timeout(self.timeout);
        if has_credentials {
            req = req.basic_auth(&username, Some(password));
        }
        let resp = send_request(RegistryEndpoint::Token, req)
            .await
            .with_context(|| {
                ReadStage::Token.context(None, format!("token request failed for {auth_url}"))
            })?;
        if resp.status() != StatusCode::OK {
            let context = ReadStage::Token.context(
                Some(resp.status()),
                format!("token request returned non-200 for {auth_url}"),
            );
            return Err(http_status_error(resp, context));
        }
        // Parse after the download. A body that breaks is a transport failure
        // and is tried again. A complete body that is not JSON is not.
        let body = resp
            .bytes()
            .await
            .with_context(|| ReadStage::Token.context(None, "read token response body failed"))?;
        let v: Value = serde_json::from_slice(&body)
            .with_context(|| ReadStage::Token.context(None, "parse token response json failed"))?;
        let token = v
            .get("token")
            .and_then(Value::as_str)
            .or_else(|| v.get("access_token").and_then(Value::as_str))
            .ok_or_else(|| {
                ReadStage::Token.context(None, "token response missing token/access_token")
            })?;
        let token = token.to_string();
        Ok(token)
    }

    async fn get_or_create_token(&self, remote_url: &str, auth_url: &Url) -> Result<String> {
        // Use the full token-endpoint URL as cache key so that different
        // registries / scopes never share a cached token — even when the
        // WWW-Authenticate challenge omits the `scope` parameter.
        ReadStage::Token.enter();
        let cache_key = auth_url.as_str();

        if let Some(entry) = self.bearer_tokens.get(cache_key) {
            if entry.expire_at > Instant::now() {
                return Ok(entry.token.clone());
            }
        }

        let wait_lock = self
            .bearer_token_locks
            .entry(cache_key.to_string())
            .or_insert_with(|| Arc::new(Mutex::new(())))
            .clone();
        let _guard = wait_lock.lock().await;

        if let Some(entry) = self.bearer_tokens.get(cache_key) {
            if entry.expire_at > Instant::now() {
                return Ok(entry.token.clone());
            }
        }

        let token = self.get_token(remote_url, auth_url).await?;
        self.bearer_tokens.insert(
            cache_key.to_string(),
            CachedToken {
                token: token.clone(),
                expire_at: Instant::now() + Self::token_ttl(),
            },
        );
        Ok(token)
    }

    async fn get_or_create_registry_auth_challenge(
        &self,
        ctx: &BlobAuthContext,
    ) -> Result<RegistryAuthChallenge> {
        if let Some(entry) = self.registry_auth_challenges.get(&ctx.origin) {
            if entry.expire_at > Instant::now() {
                return Ok(entry.challenge.clone());
            }
        }

        let wait_lock = self
            .registry_auth_locks
            .entry(ctx.origin.clone())
            .or_insert_with(|| Arc::new(Mutex::new(())))
            .clone();
        let _guard = wait_lock.lock().await;

        if let Some(entry) = self.registry_auth_challenges.get(&ctx.origin) {
            if entry.expire_at > Instant::now() {
                return Ok(entry.challenge.clone());
            }
        }

        let challenge = match self.ping_registry_auth(ctx).await {
            Ok(challenge) => challenge,
            Err(_) => RegistryAuthChallenge::ProbePerUrl,
        };
        self.registry_auth_challenges.insert(
            ctx.origin.clone(),
            CachedRegistryAuthChallenge {
                expire_at: Instant::now() + Self::registry_auth_challenge_ttl(&challenge),
                challenge: challenge.clone(),
            },
        );
        Ok(challenge)
    }

    async fn ping_registry_auth(&self, ctx: &BlobAuthContext) -> Result<RegistryAuthChallenge> {
        let req = self.client.get(ctx.ping_url.clone()).timeout(self.timeout);
        let resp = send_request(RegistryEndpoint::Registry, req)
            .await
            .context(format!("registry ping failed for {}", ctx.ping_url))?;
        let status = resp.status();
        if status != StatusCode::UNAUTHORIZED && status != StatusCode::FORBIDDEN {
            return Ok(RegistryAuthChallenge::None);
        }
        let challenge = resp
            .headers()
            .get(WWW_AUTHENTICATE)
            .ok_or_else(|| anyhow::anyhow!("no WWW-Authenticate in registry ping response"))?
            .to_str()
            .context("invalid WWW-Authenticate header in registry ping response")?;
        parse_registry_auth_challenge(challenge)
    }

    async fn prepare_cached_auth(&self, url: &str, ctx: &BlobAuthContext) -> Result<PreparedAuth> {
        match self.get_or_create_registry_auth_challenge(ctx).await? {
            RegistryAuthChallenge::None => Ok(PreparedAuth::None),
            RegistryAuthChallenge::Basic => {
                let (username, password) = self.resolve_credentials(url).await?;
                if username.is_empty() {
                    Ok(PreparedAuth::None)
                } else {
                    Ok(PreparedAuth::Basic {
                        header: build_basic_auth_header(&username, &password),
                    })
                }
            }
            RegistryAuthChallenge::Bearer { realm, service } => {
                let auth_url = build_bearer_auth_url(&realm, &service, Some(&ctx.scope))?;
                let cache_key = auth_url.to_string();
                let token = self.get_or_create_token(url, &auth_url).await?;
                Ok(PreparedAuth::Bearer {
                    header: format!("Bearer {token}"),
                    cache_key,
                })
            }
            RegistryAuthChallenge::ProbePerUrl => Ok(PreparedAuth::ProbePerUrl),
        }
    }

    async fn prepare_legacy_auth(&self, url: &str) -> Result<PreparedAuth> {
        match self.get_scope_auth(url).await? {
            AuthChallenge::None => Ok(PreparedAuth::None),
            AuthChallenge::Basic => {
                let (username, password) = self.resolve_credentials(url).await?;
                if username.is_empty() {
                    Ok(PreparedAuth::None)
                } else {
                    Ok(PreparedAuth::Basic {
                        header: build_basic_auth_header(&username, &password),
                    })
                }
            }
            AuthChallenge::Bearer { ref auth_url } => {
                let cache_key = auth_url.to_string();
                let token = self.get_or_create_token(url, auth_url).await?;
                Ok(PreparedAuth::Bearer {
                    header: format!("Bearer {token}"),
                    cache_key,
                })
            }
        }
    }

    async fn resolve_actual_url_once(
        &self,
        url: &str,
        auth_header: &str,
    ) -> Result<ActualUrlResponse> {
        ReadStage::Lookup.enter();
        let mut req = self
            .client
            .get(url)
            .header(RANGE, "bytes=0-0")
            .timeout(self.timeout);
        if !auth_header.is_empty() {
            req = req.header(AUTHORIZATION, auth_header);
        }
        let resp = send_request(RegistryEndpoint::Lookup, req)
            .await
            .with_context(|| {
                ReadStage::Lookup
                    .context(None, format!("resolve actual URL request failed for {url}"))
            })?;
        let status = resp.status();
        if status.is_redirection() {
            let location = resp
                .headers()
                .get(LOCATION)
                .ok_or_else(|| ReadStage::Lookup.context(None, "redirect without Location"))?
                .to_str()
                .with_context(|| ReadStage::Lookup.context(None, "invalid Location header"))?;
            return Ok(ActualUrlResponse::Success(UrlInfo {
                mode: UrlMode::Redirect,
                info: location.to_string(),
                expire_at: Instant::now() + MIN_URL_INFO_LIFE,
            }));
        }
        if status == StatusCode::OK || status == StatusCode::PARTIAL_CONTENT {
            return Ok(ActualUrlResponse::Success(UrlInfo {
                mode: UrlMode::SelfAuth,
                info: auth_header.to_string(),
                expire_at: Instant::now() + MIN_URL_INFO_LIFE,
            }));
        }
        if status == StatusCode::UNAUTHORIZED || status == StatusCode::FORBIDDEN {
            return Ok(ActualUrlResponse::Unauthorized(status));
        }
        Ok(ActualUrlResponse::Other(status))
    }

    async fn get_actual_url_with_legacy_probe(
        &self,
        url: &str,
        ctx: Option<&BlobAuthContext>,
        token_renewed: bool,
    ) -> Result<UrlInfo> {
        let auth = self.prepare_legacy_auth(url).await?;
        if matches!(auth, PreparedAuth::ProbePerUrl) {
            bail!("unexpected per-url auth sentinel for {url}");
        }
        match self.resolve_actual_url_once(url, auth.header()).await? {
            ActualUrlResponse::Success(info) => {
                if let Some(ctx) = ctx {
                    self.mark_probe_per_url(&ctx.origin);
                }
                Ok(info)
            }
            ActualUrlResponse::Unauthorized(status) => {
                // One more lookup can pass only when this one dropped a bearer
                // token and did not get a new one before.
                let new_token = !token_renewed && auth.bearer_cache_key().is_some();
                if let Some(key) = auth.bearer_cache_key() {
                    self.invalidate_scope_token(key);
                }
                Err(lookup_error(url, status, new_token))
            }
            ActualUrlResponse::Other(status) => {
                if let Some(key) = auth.bearer_cache_key() {
                    self.invalidate_scope_token(key);
                }
                Err(lookup_error(url, status, false))
            }
        }
    }

    async fn refresh_token(&self, url: &str) -> Result<Option<String>> {
        match self.get_scope_auth_for(url, true).await? {
            AuthChallenge::None | AuthChallenge::Basic => Ok(None),
            AuthChallenge::Bearer { auth_url } => {
                let token = self.get_token(url, &auth_url).await?;
                if token.is_empty() {
                    bail!("failed to get token");
                }
                self.bearer_tokens.insert(
                    auth_url.to_string(),
                    CachedToken {
                        token: token.clone(),
                        expire_at: Instant::now() + Self::token_ttl(),
                    },
                );
                Ok(Some(token))
            }
        }
    }

    async fn get_actual_url(&self, url: &str) -> Result<UrlInfo> {
        let Some(ctx) = blob_auth_context(url) else {
            return self
                .get_actual_url_with_legacy_probe(url, None, false)
                .await;
        };

        let auth = self.prepare_cached_auth(url, &ctx).await?;
        if matches!(auth, PreparedAuth::ProbePerUrl) {
            return self
                .get_actual_url_with_legacy_probe(url, Some(&ctx), false)
                .await;
        }

        match self.resolve_actual_url_once(url, auth.header()).await? {
            ActualUrlResponse::Success(info) => Ok(info),
            ActualUrlResponse::Other(status) => {
                if let Some(key) = auth.bearer_cache_key() {
                    self.invalidate_scope_token(key);
                }
                Err(lookup_error(url, status, false))
            }
            ActualUrlResponse::Unauthorized(_status) => {
                if let Some(key) = auth.bearer_cache_key() {
                    self.invalidate_scope_token(key);
                }

                if matches!(auth, PreparedAuth::Bearer { .. }) {
                    let refreshed = self.prepare_cached_auth(url, &ctx).await?;
                    if !matches!(refreshed, PreparedAuth::ProbePerUrl) {
                        match self
                            .resolve_actual_url_once(url, refreshed.header())
                            .await?
                        {
                            ActualUrlResponse::Success(info) => return Ok(info),
                            ActualUrlResponse::Unauthorized(_status) => {
                                if let Some(key) = refreshed.bearer_cache_key() {
                                    self.invalidate_scope_token(key);
                                }
                            }
                            ActualUrlResponse::Other(status) => {
                                if let Some(key) = refreshed.bearer_cache_key() {
                                    self.invalidate_scope_token(key);
                                }
                                return Err(lookup_error(url, status, false));
                            }
                        }
                    }
                }

                // With a bearer token, this lookup already got a new token.
                let token_renewed = matches!(auth, PreparedAuth::Bearer { .. });
                self.get_actual_url_with_legacy_probe(url, Some(&ctx), token_renewed)
                    .await
            }
        }
    }

    async fn get_or_create_url_info(&self, url: &str) -> Result<UrlInfo> {
        if let Some(entry) = self.url_infos.get(url) {
            if entry.expire_at > Instant::now() {
                return Ok(entry.clone());
            }
        }
        let info = match self.get_actual_url(url).await {
            Ok(info) => info,
            Err(err) => {
                // The registry refused (the blob is gone, access is refused).
                // The URL we have must not come back later.
                if http_status(&err).is_some() && !busy(&err) {
                    self.invalidate_url_info(url);
                    return Err(err);
                }
                // Any other failure says nothing about the blob, and the URL
                // we have is good for much longer than `MIN_URL_INFO_LIFE`
                // (ECR signs it for one hour). Keep it and try the refresh
                // again later. Storage refuses a URL that is no longer good,
                // and that drops it.
                let Some(mut old) = self.url_infos.get_mut(url) else {
                    return Err(err);
                };
                old.expire_at = Instant::now() + MIN_URL_INFO_LIFE;
                return Ok(old.clone());
            }
        };
        self.url_infos.insert(url.to_string(), info.clone());
        Ok(info)
    }

    fn with_accelerate_url(&self, actual_url: &str) -> Option<String> {
        let addr = self.accelerate_address();
        if addr.is_empty() {
            return None;
        }
        Some(format!("{}/{}", addr.trim_end_matches('/'), actual_url))
    }

    fn build_range_header(offset: u64, count: usize) -> Result<String> {
        let range_end = offset
            .checked_add(count as u64)
            .and_then(|x| x.checked_sub(1))
            .ok_or_else(|| anyhow::anyhow!("range overflow"))?;
        Ok(format!("bytes={offset}-{range_end}"))
    }

    async fn send_range_request(
        &self,
        endpoint: RegistryEndpoint,
        request_url: &str,
        auth_header: Option<&str>,
        offset: u64,
        count: usize,
    ) -> Result<reqwest::Response> {
        let range_header = Self::build_range_header(offset, count)?;
        let mut req = self
            .client
            .get(request_url)
            .header(RANGE, range_header)
            .timeout(self.timeout);
        if let Some(auth_header) = auth_header {
            if !auth_header.is_empty() {
                req = req.header(AUTHORIZATION, auth_header);
            }
        }
        let resp = send_request(endpoint, req)
            .await
            .with_context(|| read_context(format!("range request failed for {request_url}")))?;
        if resp.status() == StatusCode::OK || resp.status() == StatusCode::PARTIAL_CONTENT {
            return Ok(resp);
        }
        let context =
            ReadStage::current().context(Some(resp.status()), "range request returned non-2xx");
        Err(http_status_error(resp, context))
    }

    async fn fetch_range_response(
        &self,
        url: &str,
        offset: u64,
        count: usize,
    ) -> Result<reqwest::Response> {
        ReadStage::Lookup.enter();
        let info = self.get_or_create_url_info(url).await?;
        let raw_actual_url = match info.mode {
            UrlMode::Redirect => info.info.clone(),
            UrlMode::SelfAuth => url.to_string(),
        };
        let auth_header = if matches!(info.mode, UrlMode::SelfAuth) {
            Some(info.info.as_str())
        } else {
            None
        };
        // The request goes through the P2P proxy, to storage, or (with no
        // redirect) to the registry, which then serves the blob itself.
        let (endpoint, request_url) = match (self.with_accelerate_url(&raw_actual_url), info.mode) {
            (Some(accelerated), _) => (RegistryEndpoint::P2p, accelerated),
            (None, UrlMode::Redirect) => (RegistryEndpoint::Storage, raw_actual_url),
            (None, UrlMode::SelfAuth) => (RegistryEndpoint::Registry, raw_actual_url),
        };
        match endpoint {
            RegistryEndpoint::P2p => ReadStage::Local,
            _ => ReadStage::Blob,
        }
        .enter();
        let sent = self
            .send_range_request(endpoint, &request_url, auth_header, offset, count)
            .await;
        // A definite HTTP answer says that the URL is not good (refused,
        // expired, gone): the URL is dropped, and `UrlRefused` tells the read
        // to ask for a new one. Any other failure says nothing about the URL,
        // so the URL stays.
        sent.map_err(|err| match http_status(&err) {
            Some(status) if !busy(&err) => {
                self.invalidate_url_info(url);
                err.context(UrlRefused(status))
            }
            _ => err,
        })
    }

    async fn read_range(&self, url: &str, offset: u64, count: usize) -> Result<Bytes> {
        let source = crate::metrics::registry_source(&self.accelerate_address(), url);
        let start = Instant::now();
        let result = READ_STAGE
            .scope(
                std::cell::Cell::new(ReadStage::Lookup),
                self.read_range_inner(url, offset, count),
            )
            .await;
        crate::metrics::record_remote_read(
            &source,
            crate::metrics::RemoteReadOperation::ReadRange,
            &result,
            |body| body.len() as u64,
            start.elapsed(),
        );
        result
    }

    async fn read_range_inner(&self, url: &str, offset: u64, count: usize) -> Result<Bytes> {
        let deadline = Instant::now() + self.timeout;
        let mut congestion_reported = false;
        let mut retry = ReadRetry::new(self.retry_count, deadline);
        loop {
            let remaining = remaining_timeout(deadline)?;
            // The body is part of the attempt, so a body that breaks is retried.
            let result = tokio::time::timeout(remaining, async {
                self.fetch_range_response(url, offset, count)
                    .await?
                    .bytes()
                    .await
                    .with_context(|| read_context("read range response body failed"))
            })
            .await
            .with_context(|| {
                read_context(format!(
                    "timed out while reading range {offset}+{count} from {url}"
                ))
            })?;
            match result {
                Ok(body) => return Ok(body),
                Err(err) => {
                    self.report_hard_congestion(url, &err, &mut congestion_reported);
                    if !retry.try_again(&err).await {
                        return Err(err);
                    }
                    crate::metrics::record_registry_read_retry(RemoteReadOperation::ReadRange);
                }
            }
        }
    }

    async fn read_range_into(&self, url: &str, offset: u64, dst: &mut [u8]) -> Result<usize> {
        let source = crate::metrics::registry_source(&self.accelerate_address(), url);
        let start = Instant::now();
        let result = READ_STAGE
            .scope(
                std::cell::Cell::new(ReadStage::Lookup),
                self.read_range_into_inner(url, offset, dst),
            )
            .await;
        crate::metrics::record_remote_read(
            &source,
            crate::metrics::RemoteReadOperation::ReadRangeInto,
            &result,
            |filled| *filled as u64,
            start.elapsed(),
        );
        result
    }

    async fn read_range_into_inner(&self, url: &str, offset: u64, dst: &mut [u8]) -> Result<usize> {
        let deadline = Instant::now() + self.timeout;
        let mut congestion_reported = false;
        let mut retry = ReadRetry::new(self.retry_count, deadline);
        loop {
            let remaining = remaining_timeout(deadline)?;
            // The body is part of the attempt. A retry fills `dst` again from the start.
            let result = tokio::time::timeout(remaining, async {
                let mut resp = self.fetch_range_response(url, offset, dst.len()).await?;
                let mut filled = 0usize;
                while let Some(chunk) = resp
                    .chunk()
                    .await
                    .with_context(|| read_context("read range response body failed"))?
                {
                    let received = filled + chunk.len();
                    if received > dst.len() {
                        return Err(read_context(format!(
                            "range response larger than requested for {url} at {offset}"
                        ))
                        .into());
                    }

                    dst[filled..received].copy_from_slice(&chunk);
                    filled = received;
                }
                Ok(filled)
            })
            .await
            .with_context(|| {
                read_context(format!(
                    "timed out while reading range {offset}+{} from {url}",
                    dst.len()
                ))
            })?;
            match result {
                Ok(filled) => return Ok(filled),
                Err(err) => {
                    self.report_hard_congestion(url, &err, &mut congestion_reported);
                    if !retry.try_again(&err).await {
                        return Err(err);
                    }
                    crate::metrics::record_registry_read_retry(RemoteReadOperation::ReadRangeInto);
                }
            }
        }
    }

    async fn get_length(&self, url: &str) -> Result<u64> {
        let source = crate::metrics::registry_source(&self.accelerate_address(), url);
        let start = Instant::now();
        let result = READ_STAGE
            .scope(
                std::cell::Cell::new(ReadStage::Lookup),
                self.get_length_inner(url),
            )
            .await;
        crate::metrics::record_remote_metadata(&source, &result, start.elapsed());
        result
    }

    async fn get_length_inner(&self, url: &str) -> Result<u64> {
        if let Some(entry) = self.meta_sizes.get(url) {
            if entry.expire_at > Instant::now() {
                return Ok(entry.size);
            }
        }

        let deadline = Instant::now() + self.timeout;
        let mut congestion_reported = false;
        let mut retry = ReadRetry::new(self.retry_count, deadline);
        loop {
            let remaining = remaining_timeout(deadline)?;
            let result = tokio::time::timeout(remaining, async {
                let resp = self.fetch_range_response(url, 0, 1).await?;
                let (status, headers) = (resp.status(), resp.headers().clone());
                let body = resp
                    .bytes()
                    .await
                    .with_context(|| read_context("read length response body failed"))?;
                Ok::<_, anyhow::Error>((status, headers, body))
            })
            .await
            .with_context(|| read_context(format!("timed out while getting length from {url}")))?;
            match result {
                Ok((status, headers, body)) => {
                    if let Some(total) = parse_content_range_total(&headers) {
                        self.meta_sizes.insert(
                            url.to_string(),
                            CachedMetaSize {
                                size: total,
                                expire_at: Instant::now() + Self::meta_ttl(),
                            },
                        );
                        return Ok(total);
                    }
                    if status == StatusCode::OK {
                        let content_len = headers
                            .get(CONTENT_LENGTH)
                            .and_then(|x| x.to_str().ok())
                            .and_then(|x| x.parse::<u64>().ok());
                        if let Some(v) = content_len {
                            self.meta_sizes.insert(
                                url.to_string(),
                                CachedMetaSize {
                                    size: v,
                                    expire_at: Instant::now() + Self::meta_ttl(),
                                },
                            );
                            return Ok(v);
                        }
                    }
                    let size = body.len() as u64;
                    self.meta_sizes.insert(
                        url.to_string(),
                        CachedMetaSize {
                            size,
                            expire_at: Instant::now() + Self::meta_ttl(),
                        },
                    );
                    return Ok(size);
                }
                Err(err) => {
                    self.report_hard_congestion(url, &err, &mut congestion_reported);
                    if !retry.try_again(&err).await {
                        self.invalidate_meta_size(url);
                        return Err(err);
                    }
                    crate::metrics::record_registry_read_retry(RemoteReadOperation::GetLength);
                }
            }
        }
    }
}

#[derive(Debug, Clone)]
pub struct RegistryFsV2 {
    inner: Arc<RegistryFSImplV2>,
}

impl RegistryFsV2 {
    pub fn new() -> Self {
        Self::with_options(RegistryFsV2Options::default()).expect("default remote backend")
    }

    pub fn with_options(options: RegistryFsV2Options) -> Result<Self> {
        let credential_mode = CredentialMode::from_config(&options.credential)?;
        Self::with_credential_mode(options, credential_mode)
    }

    pub fn with_static_credentials(
        options: RegistryFsV2Options,
        username: impl Into<String>,
        password: impl Into<String>,
    ) -> Result<Self> {
        let credential_mode = CredentialMode::Static {
            username: username.into(),
            password: password.into(),
        };
        Self::with_credential_mode(options, credential_mode)
    }

    fn with_credential_mode(
        options: RegistryFsV2Options,
        credential_mode: CredentialMode,
    ) -> Result<Self> {
        let client = build_http_client(&options)?;
        Ok(Self {
            inner: Arc::new(RegistryFSImplV2 {
                client,
                credential_mode,
                timeout: options.timeout,
                retry_count: options.retry_count,
                accelerate_address: RwLock::new(options.accelerate_address),
                bearer_tokens: DashMap::new(),
                bearer_token_locks: DashMap::new(),
                registry_auth_challenges: DashMap::new(),
                registry_auth_locks: DashMap::new(),
                url_infos: DashMap::new(),
                meta_sizes: DashMap::new(),
            }),
        })
    }

    pub fn from_global_config(cfg: &GlobalConfig) -> Result<Self> {
        Self::with_options(RegistryFsV2Options::from_global_config(cfg))
    }

    pub fn set_accelerate_address(&self, addr: impl Into<String>) {
        if let Ok(mut guard) = self.inner.accelerate_address.write() {
            *guard = addr.into();
        }
    }

    pub async fn open_file(&self, url: impl Into<String>) -> Result<Arc<RegistryFileImplV2>> {
        let file = Arc::new(RegistryFileImplV2::new(
            url.into(),
            self.inner.clone(),
            None,
        ));
        let _ = file.size().await?;
        Ok(file)
    }

    pub fn open_file_with_size_hint(
        &self,
        url: impl Into<String>,
        size_hint: Option<u64>,
    ) -> Arc<RegistryFileImplV2> {
        Arc::new(RegistryFileImplV2::new(
            url.into(),
            self.inner.clone(),
            size_hint,
        ))
    }

    pub async fn open(&self, url: impl Into<String>) -> Result<Arc<dyn VirtualFile>> {
        let file = self.open_file(url).await?;
        Ok(file)
    }

    pub fn open_with_size_hint(
        &self,
        url: impl Into<String>,
        size_hint: Option<u64>,
    ) -> Arc<dyn VirtualFile> {
        self.open_file_with_size_hint(url, size_hint)
    }

    pub async fn refresh_token(&self, url: &str) -> Result<Option<String>> {
        self.inner.refresh_token(url).await
    }
}

impl Default for RegistryFsV2 {
    fn default() -> Self {
        Self::new()
    }
}

// Backward-compatible aliases for previous module naming.
pub type RemoteBackendOptions = RegistryFsV2Options;
pub type RemoteBackend = RegistryFsV2;
pub type RemoteFile = RegistryFileImplV2;

#[derive(Debug, Clone)]
pub struct RegistryUploaderOptions {
    pub upload_url: String,
    pub username: String,
    pub password: String,
    pub timeout: Duration,
    pub upload_chunk_size: usize,
    pub cert_file: String,
    pub key_file: String,
    pub user_agent: String,
}

impl Default for RegistryUploaderOptions {
    fn default() -> Self {
        Self {
            upload_url: String::new(),
            username: String::new(),
            password: String::new(),
            timeout: DEFAULT_TIMEOUT,
            upload_chunk_size: DEFAULT_UPLOAD_CHUNK_SIZE,
            cert_file: String::new(),
            key_file: String::new(),
            user_agent: env!("CARGO_PKG_VERSION").to_string(),
        }
    }
}

#[derive(Debug)]
pub struct RegistryUploader {
    local_file: Arc<LocalFile>,
    hasher: Sha256,
    write_pos: u64,
    digest: Option<String>,
    finished: bool,
    state: Arc<Mutex<UploadRuntimeState>>,
    notify: Arc<Notify>,
    worker: Option<tokio::task::JoinHandle<Result<()>>>,
}

#[derive(Debug, Default)]
struct UploadRuntimeState {
    write_pos: u64,
    upload_pos: u64,
    finished: bool,
    final_digest: Option<String>,
    failed_reason: Option<String>,
}

#[derive(Debug)]
struct UploadSession {
    local_file: Arc<LocalFile>,
    backend: RegistryFsV2,
    backend_options: RegistryFsV2Options,
    username: String,
    password: String,
    origin_upload_url: String,
    upload_url: String,
    token: Option<String>,
    upload_chunk_size: usize,
    retry_count: u32,
    upload_pos: u64,
    last_client_refresh: Instant,
}

impl UploadSession {
    async fn from_options(
        local_file: Arc<LocalFile>,
        options: RegistryUploaderOptions,
    ) -> Result<Self> {
        let chunk_size = if options.upload_chunk_size == 0 {
            DEFAULT_UPLOAD_CHUNK_SIZE
        } else {
            options.upload_chunk_size
        };

        let backend_options = RegistryFsV2Options {
            timeout: options.timeout,
            retry_count: DEFAULT_RETRY_COUNT,
            user_agent: options.user_agent,
            credential: CredentialConfig::default(),
            accelerate_address: String::new(),
            cert_file: options.cert_file,
            key_file: options.key_file,
        };
        let username = options.username;
        let password = options.password;
        let backend = RegistryFsV2::with_static_credentials(
            backend_options.clone(),
            username.clone(),
            password.clone(),
        )?;

        let mut session = Self {
            local_file,
            backend,
            backend_options,
            username,
            password,
            origin_upload_url: options.upload_url.clone(),
            upload_url: options.upload_url,
            token: None,
            upload_chunk_size: chunk_size,
            retry_count: DEFAULT_RETRY_COUNT,
            upload_pos: 0,
            last_client_refresh: Instant::now(),
        };
        session.init_upload().await?;
        Ok(session)
    }

    async fn refresh_backend_if_needed(&mut self) -> Result<()> {
        let elapsed = Instant::now().saturating_duration_since(self.last_client_refresh);
        if elapsed < HTTP_CLIENT_REFRESH_INTERVAL {
            return Ok(());
        }
        self.backend = RegistryFsV2::with_static_credentials(
            self.backend_options.clone(),
            self.username.clone(),
            self.password.clone(),
        )?;
        self.last_client_refresh = Instant::now();
        Ok(())
    }

    async fn mark_failed(state: &Arc<Mutex<UploadRuntimeState>>, err: &anyhow::Error) {
        let mut guard = state.lock().await;
        if guard.failed_reason.is_none() {
            guard.failed_reason = Some(err.to_string());
        }
    }

    async fn reset_session(&mut self, state: &Arc<Mutex<UploadRuntimeState>>) -> Result<()> {
        self.upload_pos = 0;
        self.upload_url = self.origin_upload_url.clone();
        self.token = None;
        self.init_upload().await?;
        let mut guard = state.lock().await;
        guard.upload_pos = 0;
        Ok(())
    }

    async fn run(
        mut self,
        state: Arc<Mutex<UploadRuntimeState>>,
        notify: Arc<Notify>,
    ) -> Result<()> {
        let mut session_retries = self.retry_count;

        loop {
            let (write_pos, finished, final_digest, failed_reason) = {
                let guard = state.lock().await;
                (
                    guard.write_pos,
                    guard.finished,
                    guard.final_digest.clone(),
                    guard.failed_reason.clone(),
                )
            };

            if let Some(reason) = failed_reason {
                bail!("upload worker stopped: {reason}");
            }

            if write_pos > self.upload_pos + self.upload_chunk_size as u64 {
                match self
                    .upload_chunk(self.upload_pos, self.upload_chunk_size, None)
                    .await
                {
                    Ok(new_pos) => {
                        self.upload_pos = new_pos;
                        let mut guard = state.lock().await;
                        guard.upload_pos = self.upload_pos;
                    }
                    Err(err) => {
                        if session_retries > 0 {
                            session_retries -= 1;
                            self.reset_session(&state).await?;
                            continue;
                        }
                        Self::mark_failed(&state, &err).await;
                        return Err(err);
                    }
                }
                continue;
            }

            if finished {
                if write_pos > self.upload_pos {
                    let remaining = write_pos
                        .checked_sub(self.upload_pos)
                        .ok_or_else(|| anyhow::anyhow!("invalid worker upload cursor"))?;
                    let count = min(remaining as usize, self.upload_chunk_size);
                    match self.upload_chunk(self.upload_pos, count, None).await {
                        Ok(new_pos) => {
                            self.upload_pos = new_pos;
                            let mut guard = state.lock().await;
                            guard.upload_pos = self.upload_pos;
                        }
                        Err(err) => {
                            if session_retries > 0 {
                                session_retries -= 1;
                                self.reset_session(&state).await?;
                                continue;
                            }
                            Self::mark_failed(&state, &err).await;
                            return Err(err);
                        }
                    }
                    continue;
                }

                let digest = final_digest.ok_or_else(|| {
                    anyhow::anyhow!("finish requested but final digest is missing")
                })?;

                if let Err(err) = self.upload_chunk(self.upload_pos, 0, Some(&digest)).await {
                    if session_retries > 0 {
                        session_retries -= 1;
                        self.reset_session(&state).await?;
                        continue;
                    }
                    Self::mark_failed(&state, &err).await;
                    return Err(err);
                }
                return Ok(());
            }

            notify.notified().await;
        }
    }

    async fn init_upload(&mut self) -> Result<()> {
        self.upload_url = self.origin_upload_url.clone();
        self.token = self.backend.refresh_token(&self.upload_url).await?;

        let mut req = self
            .backend
            .inner
            .client
            .post(&self.upload_url)
            .header("Content-Type", "application/octet-stream")
            .timeout(self.backend.inner.timeout);
        if let Some(token) = self.token.as_deref() {
            if !token.is_empty() {
                req = req.header(AUTHORIZATION, format!("Bearer {token}"));
            }
        }
        let resp = send_request(RegistryEndpoint::Upload, req)
            .await
            .context(format!("failed to init upload session {}", self.upload_url))?;
        let status = resp.status();
        if status == StatusCode::UNAUTHORIZED || status == StatusCode::FORBIDDEN {
            bail!("upload init token invalid: http status {}", status.as_u16());
        }
        if !status.is_success() {
            bail!(
                "failed to get upload session: http status {}",
                status.as_u16()
            );
        }
        let location = resp
            .headers()
            .get(LOCATION)
            .ok_or_else(|| anyhow::anyhow!("upload init missing Location"))?
            .to_str()
            .context("invalid upload init Location header")?;
        self.upload_url = location.to_string();
        Ok(())
    }

    fn append_digest_query(url: &str, digest: &str) -> String {
        let delimiter = if url.contains('?') { "&" } else { "?" };
        format!("{url}{delimiter}digest={digest}")
    }

    async fn upload_chunk(
        &mut self,
        offset: u64,
        count: usize,
        digest: Option<&str>,
    ) -> Result<u64> {
        self.refresh_backend_if_needed().await?;

        let method = if digest.is_some() { "PUT" } else { "PATCH" };
        let base_url = self.upload_url.clone();
        let request_url = if let Some(digest) = digest {
            Self::append_digest_query(&base_url, digest)
        } else {
            base_url.clone()
        };
        let body = if count == 0 {
            Bytes::new()
        } else {
            let data = self.local_file.read_at(offset, count).await?;
            if data.len() != count {
                bail!(
                    "upload chunk short read: expected {count}, got {}",
                    data.len()
                );
            }
            data
        };

        for attempt in 0..=self.retry_count {
            let mut req = self
                .backend
                .inner
                .client
                .request(
                    reqwest::Method::from_bytes(method.as_bytes())
                        .context(format!("invalid upload method {method}"))?,
                    &request_url,
                )
                .header(CONTENT_LENGTH, count.to_string())
                .timeout(self.backend.inner.timeout);

            if digest.is_none() {
                let range_end = offset
                    .checked_add(count as u64)
                    .and_then(|x| x.checked_sub(1))
                    .ok_or_else(|| anyhow::anyhow!("upload range overflow"))?;
                req = req
                    .header("Content-Type", "application/octet-stream")
                    .header("Content-Range", format!("{offset}-{range_end}"))
                    .body(body.clone());
            }
            if let Some(token) = self.token.as_deref() {
                if !token.is_empty() {
                    req = req.header(AUTHORIZATION, format!("Bearer {token}"));
                }
            }
            if digest.is_some() {
                req = req.body(Bytes::new());
            }

            let resp = send_request(RegistryEndpoint::Upload, req)
                .await
                .context(format!("upload request failed for {request_url}"))?;
            let status = resp.status();
            if status == StatusCode::UNAUTHORIZED || status == StatusCode::FORBIDDEN {
                if attempt < self.retry_count {
                    self.token = self.backend.refresh_token(&self.upload_url).await?;
                    continue;
                }
                bail!("upload token invalid: http status {}", status.as_u16());
            }
            if !status.is_success() {
                bail!("upload request failed: http status {}", status.as_u16());
            }
            if let Some(location) = resp.headers().get(LOCATION).and_then(|x| x.to_str().ok()) {
                self.upload_url = location.to_string();
            }
            if count == 0 {
                return Ok(self.upload_pos);
            }
            let end = parse_upload_range_end(resp.headers())
                .ok_or_else(|| anyhow::anyhow!("upload response missing/invalid Range header"))?;
            return end
                .checked_add(1)
                .ok_or_else(|| anyhow::anyhow!("upload range overflow"));
        }

        bail!("upload chunk retry loop exited unexpectedly");
    }
}

impl RegistryUploader {
    pub async fn new(local_file: Arc<LocalFile>, options: RegistryUploaderOptions) -> Result<Self> {
        if options.upload_url.is_empty() {
            bail!("upload_url cannot be empty");
        }
        let state = Arc::new(Mutex::new(UploadRuntimeState::default()));
        let notify = Arc::new(Notify::new());
        let session = UploadSession::from_options(local_file.clone(), options).await?;
        let worker = tokio::spawn(session.run(state.clone(), notify.clone()));

        Ok(Self {
            local_file,
            hasher: Sha256::new(),
            write_pos: 0,
            digest: None,
            finished: false,
            state,
            notify,
            worker: Some(worker),
        })
    }

    async fn ensure_not_failed(&self) -> Result<()> {
        let guard = self.state.lock().await;
        if let Some(reason) = guard.failed_reason.as_ref() {
            bail!("uploader already failed: {reason}");
        }
        Ok(())
    }

    pub async fn write(&mut self, buf: &[u8]) -> Result<usize> {
        if self.finished {
            bail!("uploader already finished");
        }
        if buf.is_empty() {
            return Ok(0);
        }
        self.ensure_not_failed().await?;

        let written = self.local_file.write_at(self.write_pos, buf).await?;
        if written > 0 {
            self.hasher.update(&buf[..written]);
            self.write_pos = self
                .write_pos
                .checked_add(written as u64)
                .ok_or_else(|| anyhow::anyhow!("write position overflow"))?;
            {
                let mut guard = self.state.lock().await;
                guard.write_pos = self.write_pos;
            }
            self.notify.notify_one();
        }

        Ok(written)
    }

    pub fn digest(&self) -> Option<&str> {
        self.digest.as_deref()
    }

    pub async fn finish(&mut self) -> Result<String> {
        if let Some(digest) = self.digest.clone() {
            return Ok(digest);
        }
        self.ensure_not_failed().await?;

        let digest_raw = std::mem::take(&mut self.hasher).finalize();
        let digest = format!("sha256:{}", encode_hex(&digest_raw));
        {
            let mut guard = self.state.lock().await;
            guard.write_pos = self.write_pos;
            guard.finished = true;
            guard.final_digest = Some(digest.clone());
        }
        self.notify.notify_one();

        if let Some(worker) = self.worker.take() {
            let result = worker.await.context("uploader worker join failed")?;
            result?;
        }

        self.ensure_not_failed().await?;
        self.finished = true;
        self.digest = Some(digest.clone());
        Ok(digest)
    }
}

impl Drop for RegistryUploader {
    fn drop(&mut self) {
        if let Some(worker) = self.worker.take() {
            worker.abort();
        }
    }
}

pub async fn new_registry_uploader(
    local_file: Arc<LocalFile>,
    options: RegistryUploaderOptions,
) -> Result<RegistryUploader> {
    RegistryUploader::new(local_file, options).await
}

pub async fn registry_uploader_fini(uploader: &mut RegistryUploader) -> Result<String> {
    uploader.finish().await
}

#[derive(Debug)]
pub struct RegistryFileImplV2 {
    url: String,
    backend: Arc<RegistryFSImplV2>,
    size_cache: Mutex<Option<u64>>,
}

impl RegistryFileImplV2 {
    fn new(url: String, backend: Arc<RegistryFSImplV2>, size_hint: Option<u64>) -> Self {
        Self {
            url: normalize_url(&url),
            backend,
            size_cache: Mutex::new(size_hint),
        }
    }
}

#[async_trait]
impl VirtualFile for RegistryFileImplV2 {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        if len == 0 {
            return Ok(Bytes::new());
        }
        let size = self.size().await?;
        if offset >= size {
            return Ok(Bytes::new());
        }
        let count = min((size - offset) as usize, len);
        self.backend.read_range(&self.url, offset, count).await
    }

    async fn read_at_into(&self, offset: u64, dst: &mut [u8]) -> Result<usize> {
        if dst.is_empty() {
            return Ok(0);
        }
        let size = self.size().await?;
        if offset >= size {
            return Ok(0);
        }
        let count = min((size - offset) as usize, dst.len());
        self.backend
            .read_range_into(&self.url, offset, &mut dst[..count])
            .await
    }

    async fn write_at(&self, _offset: u64, _data: &[u8]) -> Result<usize> {
        bail!("remote file backend is read-only");
    }

    async fn size(&self) -> Result<u64> {
        let mut guard = self.size_cache.lock().await;
        if let Some(v) = *guard {
            return Ok(v);
        }
        let size = self.backend.get_length(&self.url).await?;
        *guard = Some(size);
        Ok(size)
    }

    fn remote_qos_domain(&self) -> Option<QosDomain> {
        Some(self.backend.qos_domain(&self.url))
    }
}

/// Sends a request and counts the HTTP response by endpoint and status. A
/// request that gets no HTTP response is not counted.
async fn send_request(
    endpoint: RegistryEndpoint,
    request: reqwest::RequestBuilder,
) -> reqwest::Result<reqwest::Response> {
    let response = request.send().await?;
    crate::metrics::record_registry_http_response(endpoint, response.status().as_u16());
    Ok(response)
}

fn build_http_client(options: &RegistryFsV2Options) -> Result<Client> {
    let mut builder = Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(options.timeout)
        .timeout(options.timeout)
        .user_agent(options.user_agent.clone());

    if !options.cert_file.is_empty() && !options.key_file.is_empty() {
        let cert = fs::read(&options.cert_file)
            .context(format!("read cert file {} failed", options.cert_file))?;
        let key = fs::read(&options.key_file)
            .context(format!("read key file {} failed", options.key_file))?;
        let mut pem = cert;
        pem.push(b'\n');
        pem.extend_from_slice(&key);
        let identity = Identity::from_pem(&pem).context("parse cert/key pem identity failed")?;
        builder = builder.identity(identity);
    }

    builder.build().context("build http client failed")
}

/// The registry answered a URL lookup with an error status. The type keeps the
/// status, so `busy` can read it.
#[derive(Debug, thiserror::Error)]
#[error("failed to resolve actual url for {url}: http status {}", .status.as_u16())]
pub(crate) struct LookupStatus {
    url: String,
    pub(crate) status: StatusCode,
    /// The lookup dropped a bearer token that the registry refused, and it did
    /// not get a new one itself. One more lookup gets a new token and can pass.
    new_token: bool,
}

fn lookup_error(url: &str, status: StatusCode, new_token: bool) -> anyhow::Error {
    let url = url.to_string();
    LookupStatus {
        url,
        status,
        new_token,
    }
    .into()
}

/// Marks a range request that storage refused with this status. The URL was
/// dropped.
#[derive(Debug, thiserror::Error)]
#[error("the blob URL was refused: http status {}", .0.as_u16())]
struct UrlRefused(StatusCode);

/// True when a failure only means "try again later": a 408, 429 or 5xx answer,
/// or a transport failure with no HTTP answer (no connection, a reset, a
/// timeout, a body that breaks). Such a failure says nothing about the blob or
/// its URL. Any other failure is definite: a refusal, or an answer that the
/// reader cannot use.
fn busy(err: &anyhow::Error) -> bool {
    let http = err.downcast_ref::<reqwest::Error>();
    match http_status(err) {
        Some(status) => {
            status == StatusCode::REQUEST_TIMEOUT
                || status == StatusCode::TOO_MANY_REQUESTS
                || status.is_server_error()
        }
        // A request that reqwest could not build (a bad URL) is not transport.
        None => http.is_some_and(|e| !e.is_builder()),
    }
}

/// The HTTP status of a failure, when the registry or storage gave one.
fn http_status(err: &anyhow::Error) -> Option<StatusCode> {
    let http = err.downcast_ref::<reqwest::Error>();
    http.and_then(|e| e.status())
        .or_else(|| err.downcast_ref::<LookupStatus>().map(|e| e.status))
}

/// True when the registry refused a bearer token and the lookup dropped it, so
/// that one more lookup gets a new token and can pass.
fn token_refused(err: &anyhow::Error) -> bool {
    err.downcast_ref::<LookupStatus>()
        .is_some_and(|e| e.new_token)
}

/// The retry state of one read.
struct ReadRetry {
    /// One wait for each retry that `download.tryCnt` allows.
    waits: ConstantBackoff,
    deadline: Instant,
    /// Storage refused a URL in this read before.
    url_refused: bool,
    /// The registry refused a token in this read before.
    token_refused: bool,
}

impl ReadRetry {
    fn new(retry_count: u32, deadline: Instant) -> Self {
        let waits = ConstantBuilder::new()
            .with_delay(RETRY_DELAY)
            .with_max_times(retry_count as usize)
            .with_jitter()
            .build();
        Self {
            waits,
            deadline,
            url_refused: false,
            token_refused: false,
        }
    }

    /// Decides what follows a failed attempt. Returns false when the read must
    /// end with `err`. When the retry needs a wait, the wait is done here.
    async fn try_again(&mut self, err: &anyhow::Error) -> bool {
        // No time is left for one more attempt. The read ends with `err`, not
        // with a timeout that hides it.
        let left = self.deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return false;
        }
        // Storage refused the URL, or the registry refused the token. What was
        // refused is dropped. The first time, the read asks again at once and
        // gets a new one. The second time, the read ends.
        if err.is::<UrlRefused>() {
            return !std::mem::replace(&mut self.url_refused, true);
        }
        if token_refused(err) {
            return !std::mem::replace(&mut self.token_refused, true);
        }
        // A definite failure: the registry does not have the blob, or the
        // answer cannot be used (a redirect with no `Location`). The next
        // attempt gets the same.
        if !busy(err) {
            return false;
        }
        // Busy: the same URL again after a wait. `download.tryCnt` limits the
        // waits, and a wait must fit in the time that the read has left.
        match self.waits.next() {
            Some(wait) if wait < left => {
                tokio::time::sleep(wait).await;
                Instant::now() < self.deadline
            }
            _ => false,
        }
    }
}

#[derive(Debug, Clone, Copy)]
enum ReadStage {
    Token,
    Lookup,
    Blob,
    Local,
}

tokio::task_local! {
    // Private to one read future, including when multiple reads share a Tokio task.
    static READ_STAGE: std::cell::Cell<ReadStage>;
}

impl ReadStage {
    fn enter(self) {
        // Uploads use the same auth helpers outside a read.
        let _ = READ_STAGE.try_with(|stage| stage.set(self));
    }

    fn current() -> Self {
        READ_STAGE.with(std::cell::Cell::get)
    }

    fn context(self, status: Option<StatusCode>, message: impl Into<String>) -> RequestContext {
        RequestContext {
            stage: self,
            status,
            message: message.into(),
        }
    }

    fn failure(self, status: Option<StatusCode>) -> Option<RegistryReadFailure> {
        let reason = match self {
            Self::Token => "registry_token_request_failed",
            Self::Lookup => "registry_blob_lookup_failed",
            Self::Blob => "registry_blob_read_failed",
            Self::Local => return None,
        };
        Some(RegistryReadFailure {
            reason: reason.into(),
            upstream_status: status
                .filter(|s| s.is_client_error() || s.is_server_error())
                .map(|s| s.as_u16()),
        })
    }
}

/// Metadata carried alongside the existing message when opening a registry-backed device fails.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct RegistryReadFailure {
    pub reason: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub upstream_status: Option<u16>,
}

#[derive(Debug, thiserror::Error)]
#[error("{message}")]
pub struct RegistryReadError {
    pub failure: RegistryReadFailure,
    pub message: String,
}

impl RegistryReadFailure {
    pub fn from_error(err: &anyhow::Error) -> Option<Self> {
        if let Some(packed) = err.downcast_ref::<RegistryReadError>() {
            return Some(packed.failure.clone());
        }
        if let Some(ctx) = err.downcast_ref::<RequestContext>() {
            return ctx.stage.failure(ctx.status);
        }
        err.downcast_ref::<LookupStatus>()
            .and_then(|e| ReadStage::Lookup.failure(Some(e.status)))
    }
}

#[derive(Debug, thiserror::Error)]
#[error("{message}")]
struct RequestContext {
    stage: ReadStage,
    status: Option<StatusCode>,
    message: String,
}

fn read_context(message: impl Into<String>) -> RequestContext {
    ReadStage::current().context(None, message)
}

fn http_status_error<C: std::fmt::Display + std::fmt::Debug + Send + Sync + 'static>(
    resp: reqwest::Response,
    context: C,
) -> anyhow::Error {
    match resp.error_for_status() {
        Ok(_) => anyhow::Error::msg(context),
        Err(err) => anyhow::Error::from(err).context(context),
    }
}

fn normalize_url(url: &str) -> String {
    url.trim_start_matches('/').to_string()
}

fn build_basic_auth_header(username: &str, password: &str) -> String {
    let token = BASE64_STANDARD.encode(format!("{username}:{password}"));
    format!("Basic {token}")
}

fn parse_auth_challenge(challenge: &str) -> Result<AuthChallenge> {
    if starts_with_ignore_ascii_case(challenge, "basic ") {
        return Ok(AuthChallenge::Basic);
    }
    let bearer = parse_bearer_challenge_parts(challenge)?;
    let auth_url = build_bearer_auth_url(&bearer.realm, &bearer.service, bearer.scope.as_deref())?;
    Ok(AuthChallenge::Bearer { auth_url })
}

fn parse_registry_auth_challenge(challenge: &str) -> Result<RegistryAuthChallenge> {
    if starts_with_ignore_ascii_case(challenge, "basic ") {
        return Ok(RegistryAuthChallenge::Basic);
    }
    let bearer = parse_bearer_challenge_parts(challenge)?;
    Ok(RegistryAuthChallenge::Bearer {
        realm: bearer.realm,
        service: bearer.service,
    })
}

fn parse_bearer_challenge_parts(challenge: &str) -> Result<BearerChallengeParts> {
    if !starts_with_ignore_ascii_case(challenge, "bearer ") {
        bail!("unsupported auth challenge: {challenge}");
    }

    let tail = challenge[7..].trim();
    let kv = parse_kv_map(tail);
    let realm = kv
        .get("realm")
        .cloned()
        .ok_or_else(|| anyhow::anyhow!("auth challenge missing realm"))?;
    let service = kv
        .get("service")
        .cloned()
        .ok_or_else(|| anyhow::anyhow!("auth challenge missing service"))?;
    let scope = kv.get("scope").filter(|s| !s.is_empty()).cloned();

    Ok(BearerChallengeParts {
        realm,
        service,
        scope,
    })
}

fn build_bearer_auth_url(realm: &str, service: &str, scope: Option<&str>) -> Result<Url> {
    let mut auth_url =
        Url::parse(realm).context(format!("invalid realm URL in auth challenge: {realm}"))?;
    auth_url.query_pairs_mut().append_pair("service", service);
    // per https://datatracker.ietf.org/doc/html/rfc6750#section-3, "scope" is optional.
    if let Some(scope) = scope.filter(|s| !s.is_empty()) {
        auth_url.query_pairs_mut().append_pair("scope", scope);
    }
    Ok(auth_url)
}

fn blob_auth_context(remote_url: &str) -> Option<BlobAuthContext> {
    let url = Url::parse(remote_url).ok()?;
    let scheme = url.scheme();
    if scheme != "http" && scheme != "https" {
        return None;
    }
    let host = url.host_str()?;
    let origin = match url.port() {
        Some(port) => format!("{scheme}://{host}:{port}"),
        None => format!("{scheme}://{host}"),
    };

    let segments: Vec<&str> = url.path_segments()?.collect();
    if segments.len() < 4 || segments.first() != Some(&"v2") {
        return None;
    }
    let blobs_index = segments.len().checked_sub(2)?;
    if segments.get(blobs_index) != Some(&"blobs") {
        return None;
    }
    if segments.last().is_none_or(|digest| digest.is_empty()) {
        return None;
    }
    let repo_segments: Vec<String> = segments[1..blobs_index]
        .iter()
        .map(|segment| (*segment).to_string())
        .collect();
    if repo_segments.is_empty() || repo_segments.iter().any(|segment| segment.is_empty()) {
        return None;
    }
    let scope = format!("repository:{}:pull", repo_segments.join("/"));

    let mut ping_url = url;
    ping_url.set_path("/v2/");
    ping_url.set_query(None);
    ping_url.set_fragment(None);

    Some(BlobAuthContext {
        origin,
        ping_url,
        scope,
    })
}

fn starts_with_ignore_ascii_case(s: &str, prefix: &str) -> bool {
    s.len() >= prefix.len() && s[..prefix.len()].eq_ignore_ascii_case(prefix)
}

fn parse_kv_map(s: &str) -> HashMap<String, String> {
    let mut parts = Vec::new();
    let mut buf = String::new();
    let mut in_quotes = false;
    for ch in s.chars() {
        match ch {
            '"' => {
                in_quotes = !in_quotes;
                buf.push(ch);
            }
            ',' if !in_quotes => {
                if !buf.trim().is_empty() {
                    parts.push(buf.trim().to_string());
                }
                buf.clear();
            }
            _ => buf.push(ch),
        }
    }
    if !buf.trim().is_empty() {
        parts.push(buf.trim().to_string());
    }

    let mut kv = HashMap::new();
    for part in parts {
        if let Some((k, v)) = part.split_once('=') {
            let key = k.trim().to_ascii_lowercase();
            let val = v.trim().trim_matches('"').to_string();
            kv.insert(key, val);
        }
    }
    kv
}

fn parse_content_range_total(headers: &reqwest::header::HeaderMap) -> Option<u64> {
    let raw = headers.get(CONTENT_RANGE)?.to_str().ok()?;
    let (_, total) = raw.rsplit_once('/')?;
    if total == "*" {
        return None;
    }
    total.parse::<u64>().ok()
}

fn parse_upload_range_end(headers: &reqwest::header::HeaderMap) -> Option<u64> {
    let raw = headers.get(RANGE)?.to_str().ok()?.trim();
    let raw = raw.strip_prefix("bytes=").unwrap_or(raw);
    let (_, end) = raw.rsplit_once('-')?;
    end.parse::<u64>().ok()
}

fn remaining_timeout(deadline: Instant) -> Result<Duration> {
    let now = Instant::now();
    let left = deadline.saturating_duration_since(now);
    if left.is_zero() {
        bail!("operation timed out");
    }
    Ok(left)
}

fn encode_hex(bytes: &[u8]) -> String {
    const TABLE: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        out.push(TABLE[(b >> 4) as usize] as char);
        out.push(TABLE[(b & 0x0f) as usize] as char);
    }
    out
}

fn parse_auths(auths: &Value, remote_url: &str) -> (String, String) {
    let Some(obj) = auths.as_object() else {
        return (String::new(), String::new());
    };
    let seg = parse_blob_segments(remote_url);

    for (addr, val) in obj {
        if !address_matches(addr, &seg) {
            continue;
        }

        let mut cred: Option<(String, String)> = None;
        if let Some(auth) = val.get("auth").and_then(Value::as_str) {
            if let Ok(decoded) = BASE64_STANDARD.decode(auth) {
                if let Ok(decoded) = String::from_utf8(decoded) {
                    if let Some((u, p)) = decoded.split_once(':') {
                        cred = Some((u.to_string(), p.to_string()));
                    }
                }
            }
        }

        if cred.is_none() {
            if let (Some(u), Some(p)) = (
                val.get("username").and_then(Value::as_str),
                val.get("password").and_then(Value::as_str),
            ) {
                cred = Some((u.to_string(), p.to_string()));
            }
        }

        if let Some((u, p)) = cred {
            return (u, p);
        }
    }

    (String::new(), String::new())
}

fn parse_blob_segments(remote_url: &str) -> Vec<String> {
    let without_scheme = if let Some(v) = remote_url.strip_prefix("http://") {
        v
    } else if let Some(v) = remote_url.strip_prefix("https://") {
        v
    } else {
        return Vec::new();
    };
    let words: Vec<&str> = without_scheme
        .split('/')
        .filter(|x| !x.is_empty())
        .collect();
    if words.is_empty() {
        return Vec::new();
    }
    let mut seg = vec![words[0].to_string()];
    if words.len() > 3 {
        for w in &words[2..words.len() - 1] {
            seg.push((*w).to_string());
        }
    }
    seg
}

fn address_matches(addr: &str, seg: &[String]) -> bool {
    let mut prefix = String::new();
    for s in seg {
        if !prefix.is_empty() {
            prefix.push('/');
        }
        prefix.push_str(s);
        if addr == prefix {
            return true;
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::download_gate::{QosTier, EVAL_INTERVAL};
    use crate::io::virtual_file::VirtualFile;
    use axum::body::Body;
    use axum::extract::{Query, State};
    use axum::http::header::{
        AUTHORIZATION as AUTHORIZATION_RAW, CONTENT_RANGE as CONTENT_RANGE_RAW,
    };
    use axum::http::{HeaderMap as HttpHeaderMap, Method, Response, StatusCode as HttpStatusCode};
    use axum::routing::{any, get, patch, post, put};
    use axum::{Json, Router};
    use metrics_util::debugging::{DebugValue, DebuggingRecorder};
    use serde_json::json;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use tempfile::tempdir;
    use tokio::net::TcpListener;
    use tokio::sync::Mutex as AsyncMutex;

    async fn spawn_server(app: Router) -> (String, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind server");
        let addr = listener.local_addr().expect("server local addr");
        let handle = tokio::spawn(async move {
            axum::serve(listener, app).await.expect("run server");
        });
        (format!("http://{addr}"), handle)
    }

    fn parse_request_range(headers: &HttpHeaderMap) -> Option<(u64, u64)> {
        let raw = headers.get(RANGE)?.to_str().ok()?.trim();
        let raw = raw.strip_prefix("bytes=")?;
        let (start, end) = raw.split_once('-')?;
        Some((start.parse().ok()?, end.parse().ok()?))
    }

    fn digest_of(data: &[u8]) -> String {
        let mut hasher = Sha256::new();
        hasher.update(data);
        format!("sha256:{}", encode_hex(&hasher.finalize()))
    }

    fn bearer_challenge(host: &str, scope: &str) -> String {
        format!(r#"Bearer realm="http://{host}/token",service="registry.test",scope="{scope}""#)
    }

    fn bearer_challenge_without_scope(host: &str) -> String {
        format!(r#"Bearer realm="http://{host}/token",service="registry.test""#)
    }

    #[derive(Clone, Debug)]
    struct ReadTestState {
        blob: Arc<Vec<u8>>,
        data_hits: Arc<AtomicUsize>,
        token_hits: Arc<AtomicUsize>,
    }

    async fn handle_read_blob(
        State(_state): State<ReadTestState>,
        headers: HttpHeaderMap,
    ) -> Response<Body> {
        let host = headers
            .get("host")
            .and_then(|x| x.to_str().ok())
            .unwrap_or_default();
        let challenge = bearer_challenge(host, "repository:ns/repo:pull");
        let auth = headers
            .get(AUTHORIZATION_RAW)
            .and_then(|x| x.to_str().ok())
            .unwrap_or_default();

        if auth != "Bearer read-token" {
            return Response::builder()
                .status(HttpStatusCode::UNAUTHORIZED)
                .header(WWW_AUTHENTICATE, challenge)
                .body(Body::empty())
                .expect("401 response");
        }

        let location = format!("http://{host}/data");
        Response::builder()
            .status(HttpStatusCode::FOUND)
            .header(LOCATION, location)
            .body(Body::empty())
            .expect("302 response")
    }

    async fn handle_read_data(
        State(state): State<ReadTestState>,
        headers: HttpHeaderMap,
    ) -> Response<Body> {
        let (start, end) = parse_request_range(&headers).expect("range header");
        let len = state.blob.len() as u64;
        let start = start.min(len.saturating_sub(1));
        let end = end.min(len.saturating_sub(1));
        let body = state.blob[start as usize..=end as usize].to_vec();
        state.data_hits.fetch_add(1, Ordering::Relaxed);
        Response::builder()
            .status(HttpStatusCode::PARTIAL_CONTENT)
            .header(CONTENT_RANGE_RAW, format!("bytes {start}-{end}/{len}"))
            .header(CONTENT_LENGTH, body.len().to_string())
            .body(Body::from(body))
            .expect("206 response")
    }

    async fn handle_token(State(state): State<ReadTestState>) -> Json<Value> {
        state.token_hits.fetch_add(1, Ordering::Relaxed);
        Json(json!({"token": "read-token"}))
    }

    #[derive(Clone, Debug)]
    struct PingCacheState {
        blob: Arc<Vec<u8>>,
        data_hits: Arc<AtomicUsize>,
        ping_hits: Arc<AtomicUsize>,
        token_hits: Arc<AtomicUsize>,
        unauth_blob_hits: Arc<AtomicUsize>,
    }

    async fn handle_counting_ping_cache_v2(
        State(state): State<PingCacheState>,
        headers: HttpHeaderMap,
    ) -> Response<Body> {
        state.ping_hits.fetch_add(1, Ordering::Relaxed);
        let host = headers
            .get("host")
            .and_then(|x| x.to_str().ok())
            .unwrap_or_default();
        Response::builder()
            .status(HttpStatusCode::UNAUTHORIZED)
            .header(WWW_AUTHENTICATE, bearer_challenge_without_scope(host))
            .body(Body::empty())
            .expect("v2 ping response")
    }

    async fn handle_bad_ping_v2(State(state): State<PingCacheState>) -> Response<Body> {
        state.ping_hits.fetch_add(1, Ordering::Relaxed);
        Response::builder()
            .status(HttpStatusCode::UNAUTHORIZED)
            .body(Body::empty())
            .expect("bad v2 ping response")
    }

    async fn handle_ping_cache_blob(
        State(state): State<PingCacheState>,
        headers: HttpHeaderMap,
    ) -> Response<Body> {
        let host = headers
            .get("host")
            .and_then(|x| x.to_str().ok())
            .unwrap_or_default();
        let auth = headers
            .get(AUTHORIZATION_RAW)
            .and_then(|x| x.to_str().ok())
            .unwrap_or_default();

        if auth != "Bearer read-token" {
            state.unauth_blob_hits.fetch_add(1, Ordering::Relaxed);
            return Response::builder()
                .status(HttpStatusCode::UNAUTHORIZED)
                .header(
                    WWW_AUTHENTICATE,
                    bearer_challenge(host, "repository:ns/repo:pull"),
                )
                .body(Body::empty())
                .expect("401 response");
        }

        let location = format!("http://{host}/data");
        Response::builder()
            .status(HttpStatusCode::FOUND)
            .header(LOCATION, location)
            .body(Body::empty())
            .expect("302 response")
    }

    async fn handle_ping_cache_data(
        State(state): State<PingCacheState>,
        headers: HttpHeaderMap,
    ) -> Response<Body> {
        let (start, end) = parse_request_range(&headers).expect("range header");
        let len = state.blob.len() as u64;
        let start = start.min(len.saturating_sub(1));
        let end = end.min(len.saturating_sub(1));
        let body = state.blob[start as usize..=end as usize].to_vec();
        state.data_hits.fetch_add(1, Ordering::Relaxed);
        Response::builder()
            .status(HttpStatusCode::PARTIAL_CONTENT)
            .header(CONTENT_RANGE_RAW, format!("bytes {start}-{end}/{len}"))
            .header(CONTENT_LENGTH, body.len().to_string())
            .body(Body::from(body))
            .expect("206 response")
    }

    async fn handle_ping_cache_token(
        State(state): State<PingCacheState>,
        Query(query): Query<HashMap<String, String>>,
    ) -> Json<Value> {
        assert_eq!(
            query.get("scope").map(String::as_str),
            Some("repository:ns/repo:pull")
        );
        state.token_hits.fetch_add(1, Ordering::Relaxed);
        Json(json!({"token": "read-token"}))
    }

    const HTTP_RESPONSES: &str = "agentenv_overlaybd_registry_http_responses_total";
    const READ_RETRIES: &str = "agentenv_overlaybd_registry_read_retries_total";

    const METADATA_SECONDS: &str = "agentenv_overlaybd_remote_metadata_duration_seconds";

    /// One snapshot of the recorder: each counter with its value, and each
    /// histogram with its number of samples. A snapshot sets them to zero. The
    /// recorder is local to the thread: it sees the code under test only on the
    /// current-thread runtime, which is the `#[tokio::test]` default.
    fn recorded(recorder: &DebuggingRecorder) -> Vec<(metrics::Key, u64)> {
        let mut values = Vec::new();
        for (key, _, _, value) in recorder.snapshotter().snapshot().into_vec() {
            let value = match value {
                DebugValue::Counter(count) => count,
                DebugValue::Histogram(samples) => samples.len() as u64,
                DebugValue::Gauge(_) => continue,
            };
            values.push((key.into_parts().1, value));
        }
        values
    }

    /// The sum of the metric `name` over the series that have all of `labels`.
    fn counted(values: &[(metrics::Key, u64)], name: &str, labels: &[(&str, &str)]) -> u64 {
        let has = |key: &metrics::Key, (name, value): &(&str, &str)| {
            key.labels()
                .any(|label| label.key() == *name && label.value() == *value)
        };
        values
            .iter()
            .filter(|(key, _)| key.name() == name && labels.iter().all(|label| has(key, label)))
            .map(|(_, count)| count)
            .sum()
    }

    fn registry_test_options() -> RegistryFsV2Options {
        RegistryFsV2Options {
            timeout: Duration::from_secs(3),
            retry_count: 2,
            user_agent: "registry-test".to_string(),
            credential: CredentialConfig::default(),
            accelerate_address: String::new(),
            cert_file: String::new(),
            key_file: String::new(),
        }
    }

    fn assert_failure(err: &anyhow::Error, reason: &str, status: Option<u16>) {
        let failure = RegistryReadFailure::from_error(err).expect("classified registry failure");
        assert_eq!(failure.reason, reason, "{err:#}");
        assert_eq!(failure.upstream_status, status, "{err:#}");
    }

    #[tokio::test]
    async fn backoff_waking_after_the_deadline_stops_retrying() {
        let deadline = Instant::now() + 3 * RETRY_DELAY;
        let mut retry = ReadRetry::new(1, deadline);
        let error = lookup_error("registry", StatusCode::TOO_MANY_REQUESTS, false);
        let next = retry.try_again(&error);
        tokio::pin!(next);
        assert!(futures_util::poll!(&mut next).is_pending());
        tokio::time::sleep_until(deadline.into()).await;
        assert!(!next.await);
    }

    #[tokio::test]
    async fn a_redirect_without_location_has_no_upstream_error_status() {
        let (base, server) = spawn_server(
            Router::new()
                .route("/v2/", get(|| async { StatusCode::OK }))
                .route(
                    "/v2/test/blobs/digest",
                    get(|| async { StatusCode::TEMPORARY_REDIRECT }),
                ),
        )
        .await;
        let err = RegistryFsV2::new()
            .open_file(format!("{base}/v2/test/blobs/digest"))
            .await
            .unwrap_err();
        assert_eq!(err.to_string(), "redirect without Location");
        assert_failure(&err, "registry_blob_lookup_failed", None);
        server.abort();
    }

    #[tokio::test]
    async fn truncated_download_body_reports_a_read_failure_without_an_http_error_status() {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

        let storage = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let location = format!("http://{}/data", storage.local_addr().unwrap());
        let (base, registry) = spawn_server(
            Router::new()
                .route("/v2/", get(|| async { StatusCode::OK }))
                .route(
                    "/v2/test/blobs/d",
                    get(move || {
                        let location = location.clone();
                        async move { axum::response::Redirect::temporary(&location) }
                    }),
                ),
        )
        .await;
        let fs = RegistryFsV2::with_options(RegistryFsV2Options {
            retry_count: 0,
            ..Default::default()
        })
        .unwrap();
        let url = format!("{base}/v2/test/blobs/d");
        let truncate = tokio::spawn(async move {
            loop {
                let (mut stream, _) = storage.accept().await.unwrap();
                let mut headers = BufReader::new(&mut stream).lines();
                while headers
                    .next_line()
                    .await
                    .unwrap()
                    .is_some_and(|line| !line.is_empty())
                {}
                stream.write_all(b"HTTP/1.1 206 Partial Content\r\nContent-Length: 3\r\nConnection: close\r\n\r\nx").await.unwrap();
                stream.shutdown().await.unwrap();
            }
        });
        let mut dst = [0; 3];
        let (owned, buffer, length) = tokio::join!(
            fs.inner.read_range(&url, 0, 3),
            fs.inner.read_range_into(&url, 0, &mut dst),
            fs.inner.get_length(&url)
        );
        for (err, message) in [
            (owned.unwrap_err(), "read range response body failed"),
            (buffer.unwrap_err(), "read range response body failed"),
            (length.unwrap_err(), "read length response body failed"),
        ] {
            assert_eq!(err.to_string(), message);
            assert_failure(&err, "registry_blob_read_failed", None);
        }
        truncate.abort();
        registry.abort();
    }

    #[tokio::test]
    async fn cold_registry_connection_refusal_is_a_lookup_failure() {
        // Bind without listening so the address stays reserved and refuses connections.
        let socket = tokio::net::TcpSocket::new_v4().unwrap();
        socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let url = format!(
            "http://{}/v2/test/blobs/digest",
            socket.local_addr().unwrap()
        );
        let fs = RegistryFsV2::with_options(RegistryFsV2Options {
            retry_count: 0,
            ..Default::default()
        })
        .unwrap();
        let err = fs.open_file(url).await.unwrap_err();
        assert!(format!("{err:#}").contains("challenge request failed"));
        assert_failure(&err, "registry_blob_lookup_failed", None);
    }

    #[tokio::test]
    async fn a_bare_denial_keeps_the_lookup_status_only_for_reads() {
        for status in [StatusCode::UNAUTHORIZED, StatusCode::FORBIDDEN] {
            let (base, server) = spawn_server(
                Router::new()
                    .route("/v2/", get(|| async { StatusCode::OK }))
                    .route("/v2/test/blobs/digest", any(move || async move { status })),
            )
            .await;
            let fs = RegistryFsV2::with_options(RegistryFsV2Options {
                retry_count: 0,
                accelerate_address: base.clone(),
                ..Default::default()
            })
            .unwrap();
            let url = format!("{base}/v2/test/blobs/digest");
            let err = fs.open_file(&url).await.unwrap_err();
            assert_eq!(err.to_string(), "no WWW-Authenticate in response");
            assert_failure(&err, "registry_blob_lookup_failed", Some(status.as_u16()));
            let err = fs.inner.get_scope_auth_for(&url, true).await.unwrap_err();
            assert_eq!(err.to_string(), "no WWW-Authenticate in response");
            assert_eq!(RegistryReadFailure::from_error(&err), None);
            server.abort();
        }
    }

    #[tokio::test]
    async fn a_read_deadline_reports_the_operation_that_was_waiting() {
        // Leave less time for the last request than its own reqwest timeout.
        let ping = || async {
            tokio::time::sleep(Duration::from_millis(30)).await;
            StatusCode::OK
        };
        let hang = || std::future::pending::<StatusCode>();
        let (base, server) = spawn_server(
            Router::new()
                .route("/v2/", get(ping))
                .route("/v2/token/blobs/d", get(handle_refresh_blob))
                .route("/token", get(hang))
                .route("/v2/lookup/blobs/d", get(hang))
                .route(
                    "/v2/read/blobs/d",
                    get(|headers: HttpHeaderMap| async move {
                        let host = headers["host"].to_str().unwrap();
                        axum::response::Redirect::temporary(&format!("http://{host}/data"))
                    }),
                )
                .route("/data", get(hang)),
        )
        .await;
        let fs = RegistryFsV2::with_options(RegistryFsV2Options {
            timeout: Duration::from_millis(300),
            retry_count: 0,
            ..Default::default()
        })
        .unwrap();
        // All three share one Tokio task and one registry client.
        let token = format!("{base}/v2/token/blobs/d");
        let lookup = format!("{base}/v2/lookup/blobs/d");
        let read = format!("{base}/v2/read/blobs/d");
        let mut dst = [0u8; 1];
        let (token, lookup, read) = tokio::join!(
            fs.inner.get_length(&token),
            fs.inner.read_range(&lookup, 0, 1),
            fs.inner.read_range_into(&read, 0, &mut dst)
        );
        for (err, reason) in [
            (token.unwrap_err(), "registry_token_request_failed"),
            (lookup.unwrap_err(), "registry_blob_lookup_failed"),
            (read.unwrap_err(), "registry_blob_read_failed"),
        ] {
            assert!(err.is::<tokio::time::error::Elapsed>(), "{err:#}");
            assert_failure(&err, reason, None);
        }
        server.abort();
    }

    #[tokio::test]
    async fn an_oversized_range_has_a_reason_but_no_http_error_status() {
        let (base, server) = spawn_server(
            Router::new()
                .route("/v2/", get(|| async { StatusCode::OK }))
                .route("/v2/test/blobs/digest", get(|| async { "two" })),
        )
        .await;
        let fs = RegistryFsV2::new();
        let url = format!("{base}/v2/test/blobs/digest");
        let err = fs
            .inner
            .read_range_into(&url, 0, &mut [0; 1])
            .await
            .unwrap_err();
        assert_eq!(
            err.to_string(),
            format!("range response larger than requested for {url} at 0")
        );
        assert_failure(&err, "registry_blob_read_failed", None);
        server.abort();
    }

    #[tokio::test]
    async fn a_failed_attempt_gets_the_right_next_step() {
        let later = Instant::now() + DEFAULT_TIMEOUT;
        let lookup = |status| lookup_error("blob", status, false);
        // A transport failure: the listener is gone, so no connection is made.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let closed = format!("http://{}/", listener.local_addr().unwrap());
        drop(listener);
        let client = Client::new();
        let no_answer = client.get(closed).send().await.unwrap_err();
        let no_answer = anyhow::Error::from(no_answer).context("range request failed");
        // A request that cannot be built, and an answer that cannot be used.
        let bad_url = anyhow::Error::from(client.get("blob").send().await.unwrap_err());
        let malformed = anyhow::anyhow!("redirect without Location");

        // A refused URL and a refused token each get a new one at once, also
        // when `download.tryCnt` allows no retry. The second refusal ends the
        // read.
        let url_refused = anyhow::anyhow!("403").context(UrlRefused(StatusCode::FORBIDDEN));
        let token_refused = lookup_error("blob", StatusCode::UNAUTHORIZED, true);
        let mut retry = ReadRetry::new(0, later);
        assert!(retry.try_again(&url_refused).await);
        assert!(retry.try_again(&token_refused).await);
        assert!(!retry.try_again(&url_refused).await);
        assert!(!retry.try_again(&token_refused).await);
        // A definite failure ends the read. A refusal with no new token to get
        // is one of them.
        let mut retry = ReadRetry::new(5, later);
        assert!(!retry.try_again(&lookup(StatusCode::NOT_FOUND)).await);
        assert!(!retry.try_again(&lookup(StatusCode::UNAUTHORIZED)).await);
        assert!(!retry.try_again(&malformed).await);
        assert!(!retry.try_again(&bad_url).await);

        // A busy answer and a transport failure get a wait: one for each retry
        // of `download.tryCnt`, and only when the wait fits in the time that
        // the read has left.
        let busy_answer = lookup(StatusCode::TOO_MANY_REQUESTS);
        let mut retry = ReadRetry::new(2, later);
        assert!(retry.try_again(&busy_answer).await);
        assert!(retry.try_again(&no_answer).await);
        assert!(!retry.try_again(&no_answer).await);
        let mut retry = ReadRetry::new(1, Instant::now());
        assert!(!retry.try_again(&no_answer).await);
        // With no time left, a refused URL gets no new attempt either.
        assert!(!retry.try_again(&url_refused).await);
        // Some time is left, but less than the wait.
        let mut retry = ReadRetry::new(1, Instant::now() + RETRY_DELAY / 2);
        assert_eq!(
            futures_util::FutureExt::now_or_never(retry.try_again(&no_answer)),
            Some(false)
        );

        // backon gives each wait its jitter.
        let waits: Vec<_> = ReadRetry::new(100, later).waits.collect();
        assert_eq!(waits.len(), 100);
        let range = RETRY_DELAY..=RETRY_DELAY * 2;
        assert!(waits.iter().all(|wait| range.contains(wait)), "{waits:?}");
        assert!(waits.iter().any(|wait| *wait > RETRY_DELAY), "{waits:?}");
    }

    #[tokio::test]
    async fn a_failing_lookup_is_tried_again_only_when_the_registry_is_busy() {
        // `download.tryCnt` is 5 by default: one attempt and five retries. A
        // definite failure ends the read at the first attempt.
        // The last word is the status that the read metrics give to the read.
        let redirect = StatusCode::TEMPORARY_REDIRECT;
        for (status, expected_lookups, text, read_status) in [
            (
                StatusCode::TOO_MANY_REQUESTS,
                6,
                "http status 429",
                "rate_limited",
            ),
            (StatusCode::NOT_FOUND, 1, "http status 404", "error"),
            // The registry sends this redirect with no `Location`.
            (redirect, 1, "redirect without Location", "error"),
        ] {
            let hits = Arc::new(AtomicUsize::new(0));
            let seen = hits.clone();
            let app = Router::new()
                .route("/v2/", get(|| async { StatusCode::OK }))
                .route(
                    "/v2/test/blobs/digest",
                    get(move || {
                        seen.fetch_add(1, Ordering::Relaxed);
                        async move { status }
                    }),
                );
            let (base, server) = spawn_server(app).await;
            let fs = RegistryFsV2::with_options(RegistryFsV2Options {
                retry_count: 5,
                ..Default::default()
            })
            .unwrap();
            let recorder = DebuggingRecorder::new();
            let _guard = metrics::set_default_local_recorder(&recorder);
            let err = fs
                .open_file(format!("{base}/v2/test/blobs/digest"))
                .await
                .unwrap_err();
            assert!(err.to_string().contains(text), "{err:#}");
            assert_eq!(hits.load(Ordering::Relaxed), expected_lookups, "{status}");
            // Each lookup is counted with its status, and each new attempt as
            // a retry.
            let counters = recorded(&recorder);
            let lookup = [("endpoint", "lookup"), ("status_code", status.as_str())];
            let counted_lookups = counted(&counters, HTTP_RESPONSES, &lookup);
            assert_eq!(counted_lookups, expected_lookups as u64, "{status}");
            let retries = counted(&counters, READ_RETRIES, &[("operation", "get_length")]);
            assert_eq!(retries, expected_lookups as u64 - 1, "{status}");
            let read = [("status", read_status)];
            assert_eq!(counted(&counters, METADATA_SECONDS, &read), 1, "{status}");
            server.abort();
        }
    }

    #[tokio::test]
    async fn a_token_answer_that_is_not_json_ends_the_read() {
        let hits = Arc::new(AtomicUsize::new(0));
        let seen = hits.clone();
        let app = Router::new()
            .route("/v2/blob", get(handle_refresh_blob))
            .route(
                "/token",
                get(move || {
                    seen.fetch_add(1, Ordering::Relaxed);
                    async { "{not json" }
                }),
            );
        let (base, server) = spawn_server(app).await;
        let fs = RegistryFsV2::with_options(RegistryFsV2Options {
            retry_count: 5,
            ..Default::default()
        })
        .unwrap();
        let err = fs.open_file(format!("{base}/v2/blob")).await.unwrap_err();
        let text = "parse token response json failed";
        assert!(err.to_string().contains(text), "{err:#}");
        // The answer arrived in full, so one more request gets the same.
        assert_eq!(hits.load(Ordering::Relaxed), 1);
        server.abort();
    }

    #[tokio::test]
    async fn a_lookup_that_stays_refused_is_not_asked_a_second_time() {
        fn refuse(bearer: bool, headers: &HttpHeaderMap) -> Response<Body> {
            let host = headers
                .get("host")
                .and_then(|x| x.to_str().ok())
                .unwrap_or_default();
            let challenge = if bearer {
                bearer_challenge(host, "repository:test:pull")
            } else {
                r#"Basic realm="registry.test""#.to_string()
            };
            Response::builder()
                .status(HttpStatusCode::UNAUTHORIZED)
                .header(WWW_AUTHENTICATE, challenge)
                .body(Body::empty())
                .unwrap()
        }

        // The registry refuses the blob with each bearer token, or it uses
        // basic auth and has no token to give. One more lookup cannot pass.
        for (bearer, expected_blob_requests, expected_tokens) in [(true, 4, 3), (false, 3, 0)] {
            let blob_requests = Arc::new(AtomicUsize::new(0));
            let tokens = Arc::new(AtomicUsize::new(0));
            let (seen_blob, seen_token) = (blob_requests.clone(), tokens.clone());
            let app = Router::new()
                .route(
                    "/v2/",
                    get(move |headers: HttpHeaderMap| async move { refuse(bearer, &headers) }),
                )
                .route(
                    "/v2/test/blobs/digest",
                    get(move |headers: HttpHeaderMap| {
                        seen_blob.fetch_add(1, Ordering::Relaxed);
                        async move { refuse(bearer, &headers) }
                    }),
                )
                .route(
                    "/token",
                    get(move || {
                        let n = seen_token.fetch_add(1, Ordering::Relaxed);
                        async move { Json(json!({ "token": format!("token-{n}") })) }
                    }),
                );
            let (base, server) = spawn_server(app).await;
            let fs = RegistryFsV2::with_options(RegistryFsV2Options {
                retry_count: 5,
                ..Default::default()
            })
            .unwrap();
            let err = fs
                .open_file(format!("{base}/v2/test/blobs/digest"))
                .await
                .unwrap_err();
            assert!(err.to_string().contains("http status 401"), "{err:#}");
            // One lookup: its own new token and its per-URL probe, no more.
            let case = format!("bearer: {bearer}");
            let blob_requests = blob_requests.load(Ordering::Relaxed);
            assert_eq!(blob_requests, expected_blob_requests, "{case}");
            assert_eq!(tokens.load(Ordering::Relaxed), expected_tokens, "{case}");
            server.abort();
        }
    }

    #[tokio::test]
    async fn a_url_that_cannot_be_requested_ends_the_read_and_stays() {
        use axum::response::Redirect;

        let lookups = Arc::new(AtomicUsize::new(0));
        let seen = lookups.clone();
        // A redirect with a relative `Location`. No request can be built from it.
        let registry = Router::new().route("/v2/", get(|| async { "" })).route(
            "/v2/test/blobs/digest",
            get(move || {
                seen.fetch_add(1, Ordering::Relaxed);
                async { Redirect::temporary("/blob") }
            }),
        );
        let (base, server) = spawn_server(registry).await;
        let fs = RegistryFsV2::new();
        let file = fs.open_file_with_size_hint(format!("{base}/v2/test/blobs/digest"), Some(7));
        let recorder = DebuggingRecorder::new();
        let _guard = metrics::set_default_local_recorder(&recorder);
        for _ in 0..2 {
            let err = file.read_at(4, 3).await.unwrap_err();
            assert!(!err.is::<UrlRefused>(), "{err:#}");
        }
        // The failure says nothing about the URL: no new lookup and no retry.
        assert_eq!(lookups.load(Ordering::Relaxed), 1);
        assert_eq!(counted(&recorded(&recorder), READ_RETRIES, &[]), 0);
        server.abort();
    }

    #[tokio::test]
    async fn a_failed_read_keeps_the_url_only_when_storage_is_busy() {
        use axum::response::{IntoResponse, Redirect};

        // Storage gives the status one time, or each time. The request goes
        // to storage, or to storage through the P2P proxy.
        for (status, each_time, p2p, expected_lookups) in [
            (StatusCode::SERVICE_UNAVAILABLE, false, false, 1),
            (StatusCode::TOO_MANY_REQUESTS, false, false, 1),
            (StatusCode::INTERNAL_SERVER_ERROR, false, false, 1),
            (StatusCode::FORBIDDEN, false, false, 2),
            // Object stores answer 400 for an expired signing token.
            (StatusCode::BAD_REQUEST, false, false, 2),
            (StatusCode::NOT_FOUND, false, false, 2),
            // The read asks for one new URL. The second refusal ends it.
            (StatusCode::FORBIDDEN, true, false, 2),
            (StatusCode::SERVICE_UNAVAILABLE, false, true, 1),
            (StatusCode::FORBIDDEN, false, true, 2),
        ] {
            let reads = Arc::new(AtomicUsize::new(0));
            let hits = reads.clone();
            // One server is storage and, for the P2P rows, the proxy also.
            let data = Router::new().route(
                "/{*path}",
                get(move || {
                    let fail = hits.fetch_add(1, Ordering::Relaxed) == 0 || each_time;
                    async move {
                        if fail {
                            status.into_response()
                        } else {
                            (StatusCode::PARTIAL_CONTENT, "xyz").into_response()
                        }
                    }
                }),
            );
            let (storage, data_server) = spawn_server(data).await;
            let accelerate_address = if p2p { storage.clone() } else { String::new() };
            let lookups = Arc::new(AtomicUsize::new(0));
            let seen = lookups.clone();
            let registry = Router::new().route("/v2/", get(|| async { "" })).route(
                "/v2/test/blobs/digest",
                get(move || {
                    seen.fetch_add(1, Ordering::Relaxed);
                    let redirect = Redirect::temporary(&format!("{storage}/blob"));
                    async move { redirect }
                }),
            );
            let (base, registry_server) = spawn_server(registry).await;
            let fs = RegistryFsV2::with_options(RegistryFsV2Options {
                accelerate_address,
                ..Default::default()
            })
            .unwrap();
            let file = fs.open_file_with_size_hint(format!("{base}/v2/test/blobs/digest"), Some(7));
            let recorder = DebuggingRecorder::new();
            let _guard = metrics::set_default_local_recorder(&recorder);
            let read = file.read_at(4, 3).await;
            if each_time {
                let err = read.unwrap_err();
                assert!(err.is::<UrlRefused>(), "{err:#}");
            } else {
                assert_eq!(read.unwrap().as_ref(), b"xyz");
            }
            let case = format!("{status}, each time: {each_time}, P2P: {p2p}");
            assert_eq!(lookups.load(Ordering::Relaxed), expected_lookups, "{case}");
            assert_eq!(reads.load(Ordering::Relaxed), 2, "{case}");

            // The counters say the same: one retry, the lookups that went to
            // the registry, and apart from them the range requests.
            let counters = recorded(&recorder);
            let read_at = [("operation", "read_range")];
            assert_eq!(counted(&counters, READ_RETRIES, &read_at), 1, "{case}");
            let lookup = [("endpoint", "lookup"), ("status_code", "307")];
            let counted_lookups = counted(&counters, HTTP_RESPONSES, &lookup);
            assert_eq!(counted_lookups, expected_lookups as u64, "{case}");
            let target = if p2p { "p2p" } else { "storage" };
            let failed = [("endpoint", target), ("status_code", status.as_str())];
            let expected_failed = if each_time { 2 } else { 1 };
            let counted_failed = counted(&counters, HTTP_RESPONSES, &failed);
            assert_eq!(counted_failed, expected_failed, "{case}");
            let range_requests = counted(&counters, HTTP_RESPONSES, &[("endpoint", target)]);
            assert_eq!(range_requests, 2, "{case}");
            registry_server.abort();
            data_server.abort();
        }
    }

    #[tokio::test]
    async fn a_failed_refresh_drops_the_url_only_when_the_registry_refuses() {
        use axum::response::{IntoResponse, Redirect};
        use std::sync::atomic::{AtomicBool, AtomicU16};

        // The status that the registry answers with. 0: it gives the URL.
        let answer = Arc::new(AtomicU16::new(0));
        let refused = Arc::new(AtomicBool::new(false));
        let storage_refuses = refused.clone();
        let data = Router::new().route(
            "/blob",
            get(move || {
                let refuse = storage_refuses.load(Ordering::Relaxed);
                async move {
                    if refuse {
                        StatusCode::FORBIDDEN.into_response()
                    } else {
                        (StatusCode::PARTIAL_CONTENT, "xyz").into_response()
                    }
                }
            }),
        );
        let (storage, data_server) = spawn_server(data).await;
        let lookups = Arc::new(AtomicUsize::new(0));
        let (seen, registry_answer) = (lookups.clone(), answer.clone());
        let registry = Router::new().route("/v2/", get(|| async { "" })).route(
            "/v2/test/blobs/digest",
            get(move || {
                seen.fetch_add(1, Ordering::Relaxed);
                let status = StatusCode::from_u16(registry_answer.load(Ordering::Relaxed));
                let target = format!("{storage}/blob");
                async move {
                    match status {
                        Ok(status) => status.into_response(),
                        Err(_) => Redirect::temporary(&target).into_response(),
                    }
                }
            }),
        );
        let (base, registry_server) = spawn_server(registry).await;
        // No retry after a wait, so each count below is exact.
        let fs = RegistryFsV2::with_options(RegistryFsV2Options {
            retry_count: 0,
            ..Default::default()
        })
        .unwrap();
        let url = format!("{base}/v2/test/blobs/digest");
        let file = fs.open_file_with_size_hint(&url, Some(7));
        assert!(file.read_at(4, 3).await.is_ok());
        assert_eq!(lookups.load(Ordering::Relaxed), 1);

        // The URL reaches its refresh age while the registry throttles. The
        // refresh fails, and the read continues with the URL it has.
        answer.store(429, Ordering::Relaxed);
        fs.inner.url_infos.get_mut(&url).unwrap().expire_at = Instant::now();
        assert!(file.read_at(4, 3).await.is_ok());
        assert_eq!(lookups.load(Ordering::Relaxed), 2);
        // The next read does not ask the busy registry again.
        assert!(file.read_at(4, 3).await.is_ok());
        assert_eq!(lookups.load(Ordering::Relaxed), 2);
        // An answer that cannot be used (a redirect with no `Location`) says
        // nothing about the blob. The read continues in the same way.
        answer.store(307, Ordering::Relaxed);
        fs.inner.url_infos.get_mut(&url).unwrap().expire_at = Instant::now();
        assert!(file.read_at(4, 3).await.is_ok());
        assert_eq!(lookups.load(Ordering::Relaxed), 3);

        // A refresh that the registry refuses ends the read, although storage
        // still accepts the URL that the reader has.
        answer.store(404, Ordering::Relaxed);
        fs.inner.url_infos.get_mut(&url).unwrap().expire_at = Instant::now();
        let err = file.read_at(4, 3).await.unwrap_err();
        assert!(err.to_string().contains("http status 404"), "{err:#}");
        assert_eq!(lookups.load(Ordering::Relaxed), 4);
        // The refused URL does not come back when the registry is busy again.
        answer.store(503, Ordering::Relaxed);
        let err = file.read_at(4, 3).await.unwrap_err();
        assert!(err.to_string().contains("http status 503"), "{err:#}");
        assert_eq!(lookups.load(Ordering::Relaxed), 5);

        // The reader gets a new URL. Then the registry is busy and storage
        // refuses that URL. That drops it, and the read asks the registry for
        // a new one at once. The read ends with the answer of the registry.
        answer.store(0, Ordering::Relaxed);
        assert!(file.read_at(4, 3).await.is_ok());
        answer.store(429, Ordering::Relaxed);
        refused.store(true, Ordering::Relaxed);
        let err = file.read_at(4, 3).await.unwrap_err();
        assert!(err.to_string().contains("http status 429"), "{err:#}");
        assert_eq!(lookups.load(Ordering::Relaxed), 7);
        registry_server.abort();
        data_server.abort();
    }

    #[tokio::test]
    async fn a_body_that_breaks_is_read_again() {
        use axum::response::{IntoResponse, Redirect};
        use futures_util::stream;

        // The two read paths: owned bytes, and a buffer of the caller.
        for into_buffer in [false, true] {
            let reads = Arc::new(AtomicUsize::new(0));
            let hits = reads.clone();
            let data = Router::new().route(
                "/blob",
                get(move || {
                    let first = hits.fetch_add(1, Ordering::Relaxed) == 0;
                    async move {
                        if first {
                            // One byte arrives, then the connection breaks.
                            let broken = stream::iter([
                                Ok(Bytes::from_static(b"x")),
                                Err(std::io::Error::other("connection lost")),
                            ]);
                            (StatusCode::PARTIAL_CONTENT, Body::from_stream(broken)).into_response()
                        } else {
                            (StatusCode::PARTIAL_CONTENT, "xyz").into_response()
                        }
                    }
                }),
            );
            let (storage, data_server) = spawn_server(data).await;
            let lookups = Arc::new(AtomicUsize::new(0));
            let seen = lookups.clone();
            let registry = Router::new().route("/v2/", get(|| async { "" })).route(
                "/v2/test/blobs/digest",
                get(move || {
                    seen.fetch_add(1, Ordering::Relaxed);
                    let redirect = Redirect::temporary(&format!("{storage}/blob"));
                    async move { redirect }
                }),
            );
            let (base, registry_server) = spawn_server(registry).await;
            let fs = RegistryFsV2::new();
            let file = fs.open_file_with_size_hint(format!("{base}/v2/test/blobs/digest"), Some(7));
            let recorder = DebuggingRecorder::new();
            let _guard = metrics::set_default_local_recorder(&recorder);
            if into_buffer {
                let mut buffer = [0u8; 3];
                assert_eq!(file.read_at_into(4, &mut buffer).await.unwrap(), 3);
                assert_eq!(&buffer, b"xyz");
            } else {
                assert_eq!(file.read_at(4, 3).await.unwrap().as_ref(), b"xyz");
            }
            assert_eq!(reads.load(Ordering::Relaxed), 2);
            // A broken body says nothing about the URL, so the URL stays.
            assert_eq!(lookups.load(Ordering::Relaxed), 1);
            let operation = if into_buffer {
                "read_range_into"
            } else {
                "read_range"
            };
            let retried = [("operation", operation)];
            assert_eq!(counted(&recorded(&recorder), READ_RETRIES, &retried), 1);
            registry_server.abort();
            data_server.abort();
        }
    }

    #[tokio::test]
    async fn a_stalled_body_exhausts_the_read_deadline_without_a_retry() {
        use axum::response::Redirect;
        use futures_util::{stream, StreamExt};

        let storage = Router::new().route(
            "/blob",
            get(|| async {
                let first = Ok::<_, std::io::Error>(Bytes::from_static(b"x"));
                let body = stream::iter([first]).chain(stream::pending());
                (StatusCode::PARTIAL_CONTENT, Body::from_stream(body))
            }),
        );
        let (storage, data_server) = spawn_server(storage).await;
        let target = format!("{storage}/blob");
        let registry = Router::new().route("/v2/", get(|| async { "" })).route(
            "/v2/test/blobs/digest",
            get(move || std::future::ready(Redirect::temporary(&target))),
        );
        let (base, registry_server) = spawn_server(registry).await;
        let fs = RegistryFsV2::with_options(RegistryFsV2Options {
            timeout: Duration::from_secs(1),
            ..registry_test_options()
        })
        .unwrap();
        let file = fs.open_file_with_size_hint(format!("{base}/v2/test/blobs/digest"), Some(3));
        let recorder = DebuggingRecorder::new();
        let _guard = metrics::set_default_local_recorder(&recorder);

        file.read_at(0, 3).await.unwrap_err();
        let metrics = recorded(&recorder);
        let storage_response = [("endpoint", "storage"), ("status_code", "206")];
        assert_eq!(counted(&metrics, HTTP_RESPONSES, &storage_response), 1);
        assert_eq!(counted(&metrics, READ_RETRIES, &[]), 0);
        assert_eq!(
            counted(
                &metrics,
                "agentenv_overlaybd_remote_read_duration_seconds",
                &[("operation", "read_range"), ("status", "timeout")]
            ),
            1
        );
        registry_server.abort();
        data_server.abort();
    }

    #[tokio::test]
    async fn test_registry_read_with_redirect() {
        let read_state = ReadTestState {
            blob: Arc::new(b"hello-registryfs-v2".to_vec()),
            data_hits: Arc::new(AtomicUsize::new(0)),
            token_hits: Arc::new(AtomicUsize::new(0)),
        };
        let source_app = Router::new()
            .route("/v2/blob", get(handle_read_blob))
            .route("/data", get(handle_read_data))
            .route("/token", get(handle_token))
            .with_state(read_state.clone());
        let (source_base, source_handle) = spawn_server(source_app).await;

        let backend = RegistryFsV2::with_static_credentials(
            RegistryFsV2Options {
                timeout: Duration::from_secs(3),
                retry_count: 2,
                user_agent: "registry-test".to_string(),
                credential: CredentialConfig::default(),
                accelerate_address: String::new(),
                cert_file: String::new(),
                key_file: String::new(),
            },
            "user",
            "password",
        )
        .expect("backend");
        let blob_url = format!("{source_base}/v2/blob");
        let file = backend.open_file(blob_url).await.expect("open remote file");
        let got = file.read_at(0, 5).await.expect("read remote data");
        let size = file.size().await.expect("size");

        source_handle.abort();

        assert_eq!(got.as_ref(), b"hello");
        assert_eq!(size, read_state.blob.len() as u64);
        assert!(read_state.data_hits.load(Ordering::Relaxed) > 0);
        assert!(read_state.token_hits.load(Ordering::Relaxed) > 0);
    }

    #[tokio::test]
    async fn test_registry_token_fetch_is_coalesced_per_scope() {
        let read_state = ReadTestState {
            blob: Arc::new(b"hello-registryfs-v2".to_vec()),
            data_hits: Arc::new(AtomicUsize::new(0)),
            token_hits: Arc::new(AtomicUsize::new(0)),
        };
        let source_app = Router::new()
            .route("/v2/blob-a", get(handle_read_blob))
            .route("/v2/blob-b", get(handle_read_blob))
            .route("/data", get(handle_read_data))
            .route("/token", get(handle_token))
            .with_state(read_state.clone());
        let (source_base, source_handle) = spawn_server(source_app).await;

        let backend = RegistryFsV2::with_static_credentials(
            RegistryFsV2Options {
                timeout: Duration::from_secs(3),
                retry_count: 2,
                user_agent: "registry-test".to_string(),
                credential: CredentialConfig::default(),
                accelerate_address: String::new(),
                cert_file: String::new(),
                key_file: String::new(),
            },
            "user",
            "password",
        )
        .expect("backend");
        let blob_a = format!("{source_base}/v2/blob-a");
        let blob_b = format!("{source_base}/v2/blob-b");

        let (file_a, file_b) =
            tokio::try_join!(backend.open_file(blob_a), backend.open_file(blob_b))
                .expect("open files concurrently");
        let (got_a, got_b) = tokio::try_join!(file_a.read_at(0, 5), file_b.read_at(0, 5))
            .expect("read from both files");

        source_handle.abort();

        assert_eq!(got_a.as_ref(), b"hello");
        assert_eq!(got_b.as_ref(), b"hello");
        assert_eq!(read_state.token_hits.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn test_registry_challenge_ping_is_cached_per_origin() {
        let state = PingCacheState {
            blob: Arc::new(b"hello-registryfs-v2".to_vec()),
            data_hits: Arc::new(AtomicUsize::new(0)),
            ping_hits: Arc::new(AtomicUsize::new(0)),
            token_hits: Arc::new(AtomicUsize::new(0)),
            unauth_blob_hits: Arc::new(AtomicUsize::new(0)),
        };
        let app = Router::new()
            .route("/v2/", get(handle_counting_ping_cache_v2))
            .route("/v2/ns/repo/blobs/{digest}", get(handle_ping_cache_blob))
            .route("/data", get(handle_ping_cache_data))
            .route("/token", get(handle_ping_cache_token))
            .with_state(state.clone());
        let (base, handle) = spawn_server(app).await;

        let backend =
            RegistryFsV2::with_static_credentials(registry_test_options(), "user", "password")
                .expect("backend");
        let blob_a = format!("{base}/v2/ns/repo/blobs/sha256:a");
        let blob_b = format!("{base}/v2/ns/repo/blobs/sha256:b");

        let (file_a, file_b) =
            tokio::try_join!(backend.open_file(blob_a), backend.open_file(blob_b))
                .expect("open files concurrently");
        let (got_a, got_b) = tokio::try_join!(file_a.read_at(0, 5), file_b.read_at(0, 5))
            .expect("read from both files");

        handle.abort();

        assert_eq!(got_a.as_ref(), b"hello");
        assert_eq!(got_b.as_ref(), b"hello");
        assert_eq!(state.ping_hits.load(Ordering::Relaxed), 1);
        assert_eq!(state.token_hits.load(Ordering::Relaxed), 1);
        assert_eq!(state.unauth_blob_hits.load(Ordering::Relaxed), 0);
        assert!(state.data_hits.load(Ordering::Relaxed) > 0);
    }

    #[tokio::test]
    async fn test_registry_bad_ping_falls_back_to_per_url_probe() {
        let state = PingCacheState {
            blob: Arc::new(b"hello-registryfs-v2".to_vec()),
            data_hits: Arc::new(AtomicUsize::new(0)),
            ping_hits: Arc::new(AtomicUsize::new(0)),
            token_hits: Arc::new(AtomicUsize::new(0)),
            unauth_blob_hits: Arc::new(AtomicUsize::new(0)),
        };
        let app = Router::new()
            .route("/v2/", get(handle_bad_ping_v2))
            .route("/v2/ns/repo/blobs/{digest}", get(handle_ping_cache_blob))
            .route("/data", get(handle_ping_cache_data))
            .route("/token", get(handle_ping_cache_token))
            .with_state(state.clone());
        let (base, handle) = spawn_server(app).await;

        let backend =
            RegistryFsV2::with_static_credentials(registry_test_options(), "user", "password")
                .expect("backend");
        let blob_a = format!("{base}/v2/ns/repo/blobs/sha256:a");
        let blob_b = format!("{base}/v2/ns/repo/blobs/sha256:b");

        let file_a = backend.open_file(blob_a).await.expect("open first file");
        let got_a = file_a.read_at(0, 5).await.expect("read first file");
        let file_b = backend.open_file(blob_b).await.expect("open second file");
        let got_b = file_b.read_at(0, 5).await.expect("read second file");

        handle.abort();

        assert_eq!(got_a.as_ref(), b"hello");
        assert_eq!(got_b.as_ref(), b"hello");
        assert_eq!(state.ping_hits.load(Ordering::Relaxed), 1);
        assert_eq!(state.token_hits.load(Ordering::Relaxed), 1);
        assert_eq!(
            state.unauth_blob_hits.load(Ordering::Relaxed),
            2,
            "legacy fallback should probe each blob URL after /v2/ is marked unusable"
        );
        assert!(state.data_hits.load(Ordering::Relaxed) > 0);
    }

    #[tokio::test]
    async fn test_registry_open_with_size_hint_skips_length_probe() {
        let read_state = ReadTestState {
            blob: Arc::new(b"hello-registryfs-v2".to_vec()),
            data_hits: Arc::new(AtomicUsize::new(0)),
            token_hits: Arc::new(AtomicUsize::new(0)),
        };
        let source_app = Router::new()
            .route("/v2/blob", get(handle_read_blob))
            .route("/data", get(handle_read_data))
            .route("/token", get(handle_token))
            .with_state(read_state.clone());
        let (source_base, source_handle) = spawn_server(source_app).await;

        let backend = RegistryFsV2::with_static_credentials(
            RegistryFsV2Options {
                timeout: Duration::from_secs(3),
                retry_count: 2,
                user_agent: "registry-test".to_string(),
                credential: CredentialConfig::default(),
                accelerate_address: String::new(),
                cert_file: String::new(),
                key_file: String::new(),
            },
            "user",
            "password",
        )
        .expect("backend");
        let blob_url = format!("{source_base}/v2/blob");
        let file = backend.open_file_with_size_hint(blob_url, Some(read_state.blob.len() as u64));

        assert_eq!(
            file.size().await.expect("size from hint"),
            read_state.blob.len() as u64
        );
        assert_eq!(
            read_state.data_hits.load(Ordering::Relaxed),
            0,
            "open with a known size should not probe remote data before the first read"
        );
        assert_eq!(
            read_state.token_hits.load(Ordering::Relaxed),
            0,
            "open with a known size should not challenge auth before the first read"
        );

        let got = file.read_at(0, 5).await.expect("read remote data");
        source_handle.abort();

        assert_eq!(got.as_ref(), b"hello");
        assert!(read_state.data_hits.load(Ordering::Relaxed) > 0);
        assert!(read_state.token_hits.load(Ordering::Relaxed) > 0);
    }

    #[test]
    fn test_range_response_allows_empty_chunk_after_dst_full() {
        let mut dst = [0u8; 5];
        let mut filled = 0usize;

        for chunk in [Bytes::from_static(b"hello"), Bytes::new()] {
            let received = filled + chunk.len();
            assert!(received <= dst.len());

            dst[filled..received].copy_from_slice(&chunk);
            filled = received;
        }

        assert_eq!(filled, dst.len());
        assert_eq!(&dst, b"hello");
    }

    #[tokio::test]
    async fn test_registry_read_with_accelerate_error_no_fallback() {
        let read_state = ReadTestState {
            blob: Arc::new(b"hello-registryfs-v2".to_vec()),
            data_hits: Arc::new(AtomicUsize::new(0)),
            token_hits: Arc::new(AtomicUsize::new(0)),
        };
        let source_app = Router::new()
            .route("/v2/blob", get(handle_read_blob))
            .route("/data", get(handle_read_data))
            .route("/token", get(handle_token))
            .with_state(read_state.clone());
        let (source_base, source_handle) = spawn_server(source_app).await;

        #[derive(Clone, Debug)]
        struct AccelerateState {
            hits: Arc<AtomicUsize>,
        }
        async fn handle_accelerate(
            State(state): State<AccelerateState>,
            _: Method,
        ) -> Response<Body> {
            state.hits.fetch_add(1, Ordering::Relaxed);
            Response::builder()
                .status(HttpStatusCode::BAD_GATEWAY)
                .body(Body::empty())
                .expect("502 response")
        }

        let accel_state = AccelerateState {
            hits: Arc::new(AtomicUsize::new(0)),
        };
        let accel_app = Router::new()
            .route("/{*path}", any(handle_accelerate))
            .with_state(accel_state.clone());
        let (accel_base, accel_handle) = spawn_server(accel_app).await;

        let backend = RegistryFsV2::with_static_credentials(
            RegistryFsV2Options {
                timeout: Duration::from_secs(3),
                retry_count: 2,
                user_agent: "registry-test".to_string(),
                credential: CredentialConfig::default(),
                accelerate_address: accel_base,
                cert_file: String::new(),
                key_file: String::new(),
            },
            "user",
            "password",
        )
        .expect("backend");
        let blob_url = format!("{source_base}/v2/blob");
        let err = backend
            .open_file(blob_url)
            .await
            .expect_err("accelerate error should fail");

        assert_eq!(RegistryReadFailure::from_error(&err), None);
        source_handle.abort();
        accel_handle.abort();

        assert!(
            format!("{err:?}").to_lowercase().contains("http status"),
            "error should mention http status"
        );
        assert!(accel_state.hits.load(Ordering::Relaxed) > 0);
        assert_eq!(read_state.data_hits.load(Ordering::Relaxed), 0);
        assert!(read_state.token_hits.load(Ordering::Relaxed) > 0);
    }

    /// The cap that the tests give to the download QoS controller.
    const BACKGROUND_CAP: usize = 16;

    /// How many background downloads the download QoS controller admits for
    /// `domain` now. A rate limit or a timeout that is reported to it halves
    /// the number, but only once in each `EVAL_INTERVAL`.
    fn background_limit(domain: &QosDomain) -> usize {
        let qos = crate::download_gate::global_qos();
        let admit = || qos.try_admit(domain, QosTier::Background, BACKGROUND_CAP);
        // All permits are held until the count is done.
        std::iter::from_fn(admit).collect::<Vec<_>>().len()
    }

    async fn handle_redirect_to_data(headers: HttpHeaderMap) -> Response<Body> {
        let host = headers
            .get("host")
            .and_then(|x| x.to_str().ok())
            .unwrap_or_default();
        Response::builder()
            .status(HttpStatusCode::FOUND)
            .header(LOCATION, format!("http://{host}/data"))
            .body(Body::empty())
            .expect("302 response")
    }

    /// Opens a blob of a registry that redirects each read to `storage` on the
    /// same server. The reader reaches the server by the name `registry`.
    ///
    /// The process has one download QoS controller, which keys its state by
    /// the registry host. A test that reads that state gives its registry a
    /// name that no other test uses. With the address of the test server as
    /// the host, a port that the system gives out a second time would bring
    /// the state that an earlier server left.
    async fn open_blob_of(
        registry: &str,
        storage: axum::routing::MethodRouter,
        size_hint: Option<u64>,
    ) -> (Arc<RegistryFileImplV2>, tokio::task::JoinHandle<()>) {
        let app = Router::new()
            .route("/blob", get(handle_redirect_to_data))
            .route("/data", storage);
        let (base, server) = spawn_server(app).await;
        let port = Url::parse(&base).expect("server url").port().expect("port");
        let client = Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .no_proxy()
            .resolve(registry, ([127, 0, 0, 1], port).into())
            .build()
            .expect("client");
        let mut fs = RegistryFsV2::with_options(registry_test_options()).expect("backend");
        Arc::get_mut(&mut fs.inner).expect("one owner").client = client;
        let url = format!("http://{registry}:{port}/blob");
        let file = fs.open_file_with_size_hint(url, size_hint);
        let own = QosDomain::RegistryDirect(format!("{registry}:{port}"));
        assert_eq!(file.remote_qos_domain(), Some(own));
        (file, server)
    }

    /// What a test asks of the blob. Each one has a retry loop of its own.
    #[derive(Clone, Copy, Debug)]
    enum BlobRead {
        Bytes,
        IntoBuffer,
        Size,
    }

    #[tokio::test]
    async fn test_registry_refused_attempt_is_reported_to_download_qos() {
        use axum::response::IntoResponse;
        use std::sync::OnceLock;

        const BUSY: StatusCode = StatusCode::TOO_MANY_REQUESTS;
        const UNAVAILABLE: StatusCode = StatusCode::SERVICE_UNAVAILABLE;
        // Storage gives the statuses to the first range requests, in order,
        // and the retry after them passes. The last number is the background
        // limit that follows.
        let half = BACKGROUND_CAP / 2;
        let cases: [(&[StatusCode], BlobRead, usize); 7] = [
            (&[BUSY], BlobRead::Bytes, half),
            (&[BUSY], BlobRead::IntoBuffer, half),
            (&[BUSY], BlobRead::Size, half),
            // The controller takes a 504 as a timeout.
            (&[StatusCode::GATEWAY_TIMEOUT], BlobRead::Bytes, half),
            // Busy, but not a signal that the controller acts on.
            (&[UNAVAILABLE], BlobRead::Bytes, BACKGROUND_CAP),
            // An attempt that is not such a signal leaves the report unused.
            (&[UNAVAILABLE, BUSY], BlobRead::Bytes, half),
            // No request is refused.
            (&[], BlobRead::Bytes, BACKGROUND_CAP),
        ];
        for (number, (refusals, read, expected_limit)) in cases.into_iter().enumerate() {
            let requests = Arc::new(AtomicUsize::new(0));
            let domain = Arc::new(OnceLock::new());
            let limit_at_request = Arc::new(AtomicUsize::new(0));
            let (hits, read_domain, seen_limit) =
                (requests.clone(), domain.clone(), limit_at_request.clone());
            let storage = get(move || {
                let refusal = refusals.get(hits.fetch_add(1, Ordering::Relaxed));
                let limit = background_limit(read_domain.get().expect("domain"));
                seen_limit.store(limit, Ordering::Relaxed);
                async move {
                    match refusal {
                        Some(status) => status.into_response(),
                        None => (StatusCode::PARTIAL_CONTENT, "xyz").into_response(),
                    }
                }
            });
            let registry = format!("refused-attempt-{number}.test");
            // With a size hint, a read sends no size request before its own.
            let size_hint = (!matches!(read, BlobRead::Size)).then_some(7);
            let (file, server) = open_blob_of(&registry, storage, size_hint).await;
            let case = format!("{refusals:?}, {read:?}");
            let qos_domain = file.remote_qos_domain().expect("domain");
            assert_eq!(background_limit(&qos_domain), BACKGROUND_CAP, "{case}");
            domain.set(qos_domain.clone()).unwrap();
            match read {
                BlobRead::Bytes => {
                    let bytes = file.read_at(4, 3).await.unwrap();
                    assert_eq!(bytes.as_ref(), b"xyz", "{case}");
                }
                BlobRead::IntoBuffer => {
                    let mut buffer = [0u8; 3];
                    assert_eq!(file.read_at_into(4, &mut buffer).await.unwrap(), 3);
                    assert_eq!(&buffer, b"xyz", "{case}");
                }
                // The answer names no total, so the size is that of its body.
                BlobRead::Size => assert_eq!(file.size().await.unwrap(), 3, "{case}"),
            }
            let seen_requests = requests.load(Ordering::Relaxed);
            assert_eq!(seen_requests, refusals.len() + 1, "{case}");
            // The last request is the attempt that passes. The refusal was
            // reported by then, so before the read ended.
            let at_last_request = limit_at_request.load(Ordering::Relaxed);
            assert_eq!(at_last_request, expected_limit, "{case}");
            assert_eq!(background_limit(&qos_domain), expected_limit, "{case}");
            server.abort();
        }
    }

    #[tokio::test]
    async fn test_registry_read_reports_hard_congestion_once() {
        // Storage refuses each range request. After the first one it answers
        // late, so the refusals are `EVAL_INTERVAL` apart and the controller
        // does not merge them. A report for each refusal would then halve the
        // limit each time.
        let requests = Arc::new(AtomicUsize::new(0));
        let hits = requests.clone();
        let storage = get(move || {
            let first = hits.fetch_add(1, Ordering::Relaxed) == 0;
            async move {
                if !first {
                    tokio::time::sleep(EVAL_INTERVAL).await;
                }
                StatusCode::TOO_MANY_REQUESTS
            }
        });
        let (file, server) = open_blob_of("reports-once.test", storage, Some(7)).await;
        let domain = file.remote_qos_domain().expect("domain");
        assert_eq!(background_limit(&domain), BACKGROUND_CAP);
        let err = file.read_at(4, 3).await.unwrap_err();
        let status = err.chain().find_map(|cause| {
            let cause = cause.downcast_ref::<reqwest::Error>()?;
            cause.status()
        });
        assert_eq!(status, Some(StatusCode::TOO_MANY_REQUESTS), "{err:#}");
        // `retry_count` is 2: one attempt and two retries.
        assert_eq!(requests.load(Ordering::Relaxed), 3);
        assert_eq!(background_limit(&domain), BACKGROUND_CAP / 2);
        server.abort();
    }

    #[derive(Clone, Debug)]
    struct RefreshState {
        blob: Arc<Vec<u8>>,
        token_hits: Arc<AtomicUsize>,
    }

    async fn handle_refresh_blob(headers: HttpHeaderMap) -> Response<Body> {
        let host = headers
            .get("host")
            .and_then(|x| x.to_str().ok())
            .unwrap_or_default();
        let challenge = bearer_challenge(host, "repository:ns/repo:pull");
        let auth = headers
            .get(AUTHORIZATION_RAW)
            .and_then(|x| x.to_str().ok())
            .unwrap_or_default();
        if auth.is_empty() {
            return Response::builder()
                .status(HttpStatusCode::UNAUTHORIZED)
                .header(WWW_AUTHENTICATE, challenge)
                .body(Body::empty())
                .expect("401 challenge response");
        }
        if auth == "Bearer old-token" {
            return Response::builder()
                .status(HttpStatusCode::UNAUTHORIZED)
                .body(Body::empty())
                .expect("401 old token response");
        }
        let location = format!("http://{host}/refresh-data");
        Response::builder()
            .status(HttpStatusCode::FOUND)
            .header(LOCATION, location)
            .body(Body::empty())
            .expect("302 response")
    }

    #[tokio::test]
    async fn full_cache_preserves_registry_failure() {
        use crate::backend::cache::{FileCacheBackend, FileCacheBackendOptions};
        let dir = tempfile::tempdir().unwrap();
        let cache = FileCacheBackend::with_options(FileCacheBackendOptions {
            cache_dir: dir.path().join("cache"),
            capacity_bytes: 4096,
            block_size: 4096,
            ..Default::default()
        })
        .await
        .unwrap();
        let path = dir.path().join("filler");
        std::fs::write(&path, [0u8; 4096]).unwrap();
        let filler = cache
            .open_file("filler", Arc::new(LocalFile::open_ro(&path).unwrap()))
            .await
            .unwrap();
        filler.read_at(0, 4096).await.unwrap();

        let app = Router::new()
            .route("/v2/", get(|| async { StatusCode::OK }))
            .route(
                "/v2/test/blobs/digest",
                get(|| async { StatusCode::TOO_MANY_REQUESTS }),
            );
        let (base, server) = spawn_server(app).await;
        let fs = RegistryFsV2::with_options(RegistryFsV2Options {
            retry_count: 0,
            ..Default::default()
        })
        .unwrap();
        let remote =
            fs.open_file_with_size_hint(format!("{base}/v2/test/blobs/digest"), Some(4096));
        let file = cache.open_file("miss", remote).await.unwrap();
        let err = file.read_at(0, 4096).await.unwrap_err();
        let failure = RegistryReadFailure::from_error(&err).unwrap();
        assert_eq!(failure.reason, "registry_blob_lookup_failed");
        assert_eq!(failure.upstream_status, Some(429));
        assert!(format!("{err:#}").contains("http status 429"));
        server.abort();
    }

    #[tokio::test]
    async fn registry_token_failure_carries_only_an_http_error_status() {
        for (status, expected_status, message) in [
            (
                StatusCode::SERVICE_UNAVAILABLE,
                Some(503),
                "token request returned non-200",
            ),
            (StatusCode::OK, None, "parse token response json failed"),
        ] {
            let app = Router::new()
                .route("/v2/blob", get(handle_refresh_blob))
                .route("/token", get(move || async move { (status, "no token") }));
            let (base, server) = spawn_server(app).await;
            let fs = RegistryFsV2::with_options(RegistryFsV2Options {
                retry_count: 0,
                ..Default::default()
            })
            .unwrap();
            let err = fs.open_file(format!("{base}/v2/blob")).await.unwrap_err();
            let failure = RegistryReadFailure::from_error(&err).unwrap();
            assert_eq!(failure.reason, "registry_token_request_failed");
            assert_eq!(failure.upstream_status, expected_status);
            assert!(format!("{err:#}").contains(message));
            server.abort();
        }
    }

    #[tokio::test]
    async fn redirected_blob_failure_carries_storage_status() {
        let app = Router::new().route("/data", get(|| async { StatusCode::SERVICE_UNAVAILABLE }));
        let (base, server) = spawn_server(app).await;
        // The registry supplies an absolute Location for the storage endpoint.
        let location = format!("{base}/data");
        let registry = Router::new().route(
            "/v2/test/blobs/digest",
            get(move || async move { axum::response::Redirect::temporary(&location) }),
        );
        let (registry_url, registry_server) = spawn_server(registry).await;
        let fs = RegistryFsV2::with_options(RegistryFsV2Options {
            retry_count: 0,
            ..Default::default()
        })
        .unwrap();
        let file =
            fs.open_file_with_size_hint(format!("{registry_url}/v2/test/blobs/digest"), Some(4096));
        let err = file.read_at(0, 1).await.unwrap_err();
        let failure = RegistryReadFailure::from_error(&err).unwrap();
        assert_eq!(failure.reason, "registry_blob_read_failed");
        assert_eq!(failure.upstream_status, Some(503));
        assert!(format!("{err:#}").contains("range request returned non-2xx"));
        registry_server.abort();
        server.abort();
    }

    async fn handle_refresh_data(
        State(state): State<RefreshState>,
        headers: HttpHeaderMap,
    ) -> Response<Body> {
        let (start, end) = parse_request_range(&headers).expect("range header");
        let len = state.blob.len() as u64;
        let start = start.min(len.saturating_sub(1));
        let end = end.min(len.saturating_sub(1));
        let body = state.blob[start as usize..=end as usize].to_vec();
        Response::builder()
            .status(HttpStatusCode::PARTIAL_CONTENT)
            .header(CONTENT_RANGE_RAW, format!("bytes {start}-{end}/{len}"))
            .header(CONTENT_LENGTH, body.len().to_string())
            .body(Body::from(body))
            .expect("206 response")
    }

    async fn handle_refresh_token(State(state): State<RefreshState>) -> Json<Value> {
        let n = state.token_hits.fetch_add(1, Ordering::Relaxed);
        if n == 0 {
            Json(json!({"token": "old-token"}))
        } else {
            Json(json!({"token": "new-token"}))
        }
    }

    #[tokio::test]
    async fn test_registry_refresh_token_after_401() {
        let state = RefreshState {
            blob: Arc::new(b"token-refresh-success".to_vec()),
            token_hits: Arc::new(AtomicUsize::new(0)),
        };
        let app = Router::new()
            .route("/v2/blob", get(handle_refresh_blob))
            .route("/refresh-data", get(handle_refresh_data))
            .route("/token", get(handle_refresh_token))
            .with_state(state.clone());
        let (base, handle) = spawn_server(app).await;

        let backend = RegistryFsV2::with_static_credentials(
            RegistryFsV2Options {
                timeout: Duration::from_secs(3),
                retry_count: 3,
                user_agent: "registry-test".to_string(),
                credential: CredentialConfig::default(),
                accelerate_address: String::new(),
                cert_file: String::new(),
                key_file: String::new(),
            },
            "user",
            "password",
        )
        .expect("backend");
        let blob_url = format!("{base}/v2/blob");
        let file = backend.open_file(blob_url).await.expect("open remote file");
        let got = file.read_at(0, 5).await.expect("read data");

        handle.abort();

        assert_eq!(got.as_ref(), b"token");
        assert!(state.token_hits.load(Ordering::Relaxed) >= 2);
    }

    #[derive(Clone, Debug)]
    struct UploadState {
        patch_bytes: Arc<AsyncMutex<Vec<u8>>>,
        complete_digest: Arc<AsyncMutex<Option<String>>>,
        token_hits: Arc<AtomicUsize>,
    }

    async fn handle_upload_token(State(state): State<UploadState>) -> Json<Value> {
        state.token_hits.fetch_add(1, Ordering::Relaxed);
        Json(json!({"token": "upload-token"}))
    }

    async fn handle_upload_init(headers: HttpHeaderMap) -> Response<Body> {
        let host = headers
            .get("host")
            .and_then(|x| x.to_str().ok())
            .unwrap_or_default();
        let challenge = bearer_challenge(host, "repository:ns/repo:push,pull");
        let auth = headers
            .get(AUTHORIZATION_RAW)
            .and_then(|x| x.to_str().ok())
            .unwrap_or_default();

        if auth != "Bearer upload-token" {
            return Response::builder()
                .status(HttpStatusCode::UNAUTHORIZED)
                .header(WWW_AUTHENTICATE, challenge)
                .body(Body::empty())
                .expect("401 response");
        }
        let location = format!("http://{host}/upload/session");
        Response::builder()
            .status(HttpStatusCode::ACCEPTED)
            .header(LOCATION, location)
            .body(Body::empty())
            .expect("202 response")
    }

    async fn handle_upload_patch(
        State(state): State<UploadState>,
        headers: HttpHeaderMap,
        body: axum::body::Bytes,
    ) -> Response<Body> {
        let auth = headers
            .get(AUTHORIZATION_RAW)
            .and_then(|x| x.to_str().ok())
            .unwrap_or_default();
        if auth != "Bearer upload-token" {
            return Response::builder()
                .status(HttpStatusCode::UNAUTHORIZED)
                .body(Body::empty())
                .expect("401 response");
        }
        let content_range = headers
            .get(CONTENT_RANGE_RAW)
            .and_then(|x| x.to_str().ok())
            .unwrap_or_default()
            .to_string();
        let (_, end) = content_range
            .split_once('-')
            .and_then(|(s, e)| Some((s.parse::<u64>().ok()?, e.parse::<u64>().ok()?)))
            .expect("content-range format");

        {
            let mut guard = state.patch_bytes.lock().await;
            guard.extend_from_slice(&body);
        }
        let host = headers
            .get("host")
            .and_then(|x| x.to_str().ok())
            .unwrap_or_default();
        let location = format!("http://{host}/upload/session");
        Response::builder()
            .status(HttpStatusCode::ACCEPTED)
            .header(RANGE, format!("0-{end}"))
            .header(LOCATION, location)
            .body(Body::empty())
            .expect("202 patch response")
    }

    async fn handle_upload_complete(
        State(state): State<UploadState>,
        Query(query): Query<HashMap<String, String>>,
        headers: HttpHeaderMap,
    ) -> Response<Body> {
        let auth = headers
            .get(AUTHORIZATION_RAW)
            .and_then(|x| x.to_str().ok())
            .unwrap_or_default();
        if auth != "Bearer upload-token" {
            return Response::builder()
                .status(HttpStatusCode::UNAUTHORIZED)
                .body(Body::empty())
                .expect("401 response");
        }
        let digest = query.get("digest").cloned().unwrap_or_default();
        {
            let mut guard = state.complete_digest.lock().await;
            *guard = Some(digest.clone());
        }
        Response::builder()
            .status(HttpStatusCode::CREATED)
            .header("Docker-Content-Digest", digest)
            .body(Body::empty())
            .expect("201 put response")
    }

    #[tokio::test]
    async fn test_registry_uploader_end_to_end() {
        let upload_state = UploadState {
            patch_bytes: Arc::new(AsyncMutex::new(Vec::new())),
            complete_digest: Arc::new(AsyncMutex::new(None)),
            token_hits: Arc::new(AtomicUsize::new(0)),
        };
        let app = Router::new()
            .route("/token", get(handle_upload_token))
            .route("/v2/upload", post(handle_upload_init))
            .route("/upload/session", patch(handle_upload_patch))
            .route("/upload/session", put(handle_upload_complete))
            .with_state(upload_state.clone());
        let (base, handle) = spawn_server(app).await;

        let tmp = tempdir().expect("tempdir");
        let path = tmp.path().join("uploader.data");
        let local =
            Arc::new(LocalFile::open_rw(&path, true).expect("open local upload staging file"));
        let mut uploader = RegistryUploader::new(
            local,
            RegistryUploaderOptions {
                upload_url: format!("{base}/v2/upload"),
                username: "user".to_string(),
                password: "pass".to_string(),
                timeout: Duration::from_secs(3),
                upload_chunk_size: 4,
                cert_file: String::new(),
                key_file: String::new(),
                user_agent: "registry-test".to_string(),
            },
        )
        .await
        .expect("new uploader");

        uploader.write(b"hello ").await.expect("write 1");
        uploader.write(b"world").await.expect("write 2");
        let digest = uploader.finish().await.expect("finish upload");
        let expected = digest_of(b"hello world");

        handle.abort();

        let uploaded = upload_state.patch_bytes.lock().await.clone();
        let complete = upload_state.complete_digest.lock().await.clone();

        assert_eq!(uploaded.as_slice(), b"hello world");
        assert_eq!(digest, expected);
        assert_eq!(complete, Some(expected));
        assert!(upload_state.token_hits.load(Ordering::Relaxed) > 0);
    }

    #[test]
    fn test_parse_auth_challenge_bearer() {
        let line = r#"Bearer realm="https://auth.example/token",service="registry.example",scope="repository:ns/repo:pull""#;
        let challenge = parse_auth_challenge(line).expect("parse");
        match challenge {
            AuthChallenge::Bearer { auth_url } => {
                assert_eq!(
                    auth_url.as_str(),
                    "https://auth.example/token?service=registry.example&scope=repository%3Ans%2Frepo%3Apull"
                );
            }
            _ => panic!("unexpected auth type"),
        }
    }

    #[test]
    fn test_parse_auth_challenge_basic() {
        let line = r#"Basic realm="registry.example""#;
        let challenge = parse_auth_challenge(line).expect("parse");
        assert!(matches!(challenge, AuthChallenge::Basic));
    }

    #[test]
    fn test_blob_auth_context_for_nested_repo_with_port_and_query() {
        let ctx = blob_auth_context(
            "https://registry.example.com:5000/v2/ns/team/repo/blobs/sha256:abc?download=1",
        )
        .expect("blob auth context");

        assert_eq!(ctx.origin, "https://registry.example.com:5000");
        assert_eq!(
            ctx.ping_url.as_str(),
            "https://registry.example.com:5000/v2/"
        );
        assert_eq!(ctx.scope, "repository:ns/team/repo:pull");
    }

    #[test]
    fn test_blob_auth_context_for_single_segment_repo() {
        let ctx = blob_auth_context("https://registry.example.com/v2/ubuntu/blobs/sha256:abc")
            .expect("blob auth context");

        assert_eq!(ctx.origin, "https://registry.example.com");
        assert_eq!(ctx.ping_url.as_str(), "https://registry.example.com/v2/");
        assert_eq!(ctx.scope, "repository:ubuntu:pull");
    }

    #[test]
    fn test_blob_auth_context_rejects_non_blob_url() {
        assert!(
            blob_auth_context("https://registry.example.com/v2/ns/repo/manifests/latest").is_none()
        );
        assert!(blob_auth_context("s3://bucket/v2/ns/repo/blobs/sha256:abc").is_none());
    }

    #[test]
    fn test_parse_auths_select_prefix_entry() {
        let auths = json!({
            "registry.example.com/ns/repo": {
                "username": "u1",
                "password": "p1"
            },
            "registry.example.com": {
                "username": "u2",
                "password": "p2"
            }
        });

        let (u, p) = parse_auths(
            &auths,
            "https://registry.example.com/v2/ns/repo/blobs/sha256:abc",
        );
        assert_eq!(u, "u1");
        assert_eq!(p, "p1");
    }

    #[test]
    fn test_parse_auths_use_first_match_in_order() {
        let auths = json!({
            "registry.example.com": {
                "username": "u-first",
                "password": "p-first"
            },
            "registry.example.com/ns/repo": {
                "username": "u-second",
                "password": "p-second"
            }
        });

        let (u, p) = parse_auths(
            &auths,
            "https://registry.example.com/v2/ns/repo/blobs/sha256:abc",
        );
        assert_eq!(u, "u-first");
        assert_eq!(p, "p-first");
    }

    #[test]
    fn test_parse_auths_base64() {
        let encoded = BASE64_STANDARD.encode("alice:secret");
        let auths = json!({
            "registry.example.com/ns/repo": {
                "auth": encoded
            }
        });

        let (u, p) = parse_auths(
            &auths,
            "https://registry.example.com/v2/ns/repo/blobs/sha256:abc",
        );
        assert_eq!(u, "alice");
        assert_eq!(p, "secret");
    }

    #[test]
    fn test_parse_content_range_total() {
        let mut headers = reqwest::header::HeaderMap::new();
        headers.insert(
            CONTENT_RANGE,
            "bytes 0-0/12345".parse().expect("header value"),
        );
        assert_eq!(parse_content_range_total(&headers), Some(12345));
    }
}
