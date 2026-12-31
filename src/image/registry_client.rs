//! Looks image manifests up in the server process, on connections that stay
//! open. Without it every lookup starts a `regctl` process, which opens a
//! connection of its own. It also fetches image configs, which are small
//! blobs.
//!
//! The client answers only the simple case: a registry that asks for no
//! login, or for a Basic login that the `auths` of the node's Docker
//! configuration hold. Its caller runs `regctl` for every lookup that the
//! client does not answer, and for every registry that `regctl` has settings
//! of its own for.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use base64::Engine;
use reqwest::header::{HeaderMap, HeaderValue, ACCEPT, AUTHORIZATION, LOCATION, WWW_AUTHENTICATE};
use reqwest::StatusCode;
use tracing::info;

use super::docker_auths::{docker_config_candidates, read_docker_auth};
use super::oci_image::parse_image_ref;
use crate::digest;

const MANIFEST_MEDIA_TYPES: &str = "application/vnd.oci.image.manifest.v1+json, \
     application/vnd.oci.image.index.v1+json, \
     application/vnd.docker.distribution.manifest.v2+json, \
     application/vnd.docker.distribution.manifest.list.v2+json";
const MAX_BODY_BYTES: usize = 8 * 1024 * 1024;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
/// For one lookup, the answer to a login challenge included.
const LOOKUP_TIMEOUT: Duration = Duration::from_secs(15);
/// How long the lookups of a registry go straight to `regctl` after the
/// client could not answer for it.
const REGCTL_PERIOD: Duration = Duration::from_secs(300);
/// Registry hosts come from image references, so the client forgets what it
/// learned when it knows this many.
const MAX_KNOWN_REGISTRIES: usize = 256;

pub(crate) struct RegistryClient {
    http: reqwest::Client,
    docker_configs: Vec<PathBuf>,
    /// The file in which `regctl` keeps settings for registries.
    regctl_config: Option<PathBuf>,
    regctl_period: Duration,
    lookup_timeout: Duration,
    /// For tests: reach a registry on a loopback address without TLS.
    plain_http_on_loopback: bool,
    registries: Mutex<HashMap<String, Registry>>,
}

/// What the client learned about one registry host.
#[derive(Clone, Copy)]
enum Registry {
    /// It asks for a Basic login, so a request carries one from the start.
    Basic,
    /// The client cannot answer for it before this instant.
    Regctl(Instant),
    /// That time is over and one lookup is asking it again. The other
    /// lookups stay with `regctl` until this instant.
    Probing(Instant),
}

/// What a registry answered a request with.
enum Answer {
    Body(Vec<u8>),
    /// The blob is at this address of the registry's object storage.
    Stored(url::Url),
}

/// Why the client did not answer a lookup.
enum Unanswered {
    /// The registry does not have the image, or refuses the login for it.
    /// Says nothing about the next lookup.
    Lookup,
    /// The client cannot answer for this registry now, for this reason.
    Registry(String),
}

impl RegistryClient {
    /// The client that every resolver of this process shares, so that they
    /// share its connections.
    pub(crate) fn shared() -> Arc<Self> {
        static SHARED: OnceLock<Arc<RegistryClient>> = OnceLock::new();
        Arc::clone(SHARED.get_or_init(|| {
            Arc::new(Self::new(
                docker_config_candidates(),
                regctl_config_path(),
                REGCTL_PERIOD,
                false,
            ))
        }))
    }

    fn new(
        docker_configs: Vec<PathBuf>,
        regctl_config: Option<PathBuf>,
        regctl_period: Duration,
        plain_http_on_loopback: bool,
    ) -> Self {
        let http = reqwest::Client::builder()
            .connect_timeout(CONNECT_TIMEOUT)
            // A redirect is an answer that the client does not give.
            .redirect(reqwest::redirect::Policy::none())
            // One lookup is one request, two with the answer to a challenge.
            // A blob takes one more, at the storage of the registry.
            .retry(reqwest::retry::never())
            .user_agent(concat!("agentenv/", env!("CARGO_PKG_VERSION")))
            .build()
            .expect("registry HTTP client configuration is valid");
        Self {
            http,
            docker_configs,
            regctl_config,
            regctl_period,
            lookup_timeout: LOOKUP_TIMEOUT,
            plain_http_on_loopback,
            registries: Mutex::default(),
        }
    }

    /// The manifest or index that `image_ref` names, a fully-qualified
    /// reference such as `host/repository:tag`, as text and as JSON. `None`
    /// when `regctl` has to answer the lookup.
    pub(crate) async fn manifest(&self, image_ref: &str) -> Option<(String, serde_json::Value)> {
        let (host, repository) = parse_image_ref(image_ref).ok()?;
        let leaf = image_ref.rsplit_once('/')?.1;
        let (reference, digest) = match leaf.split_once('@') {
            Some((_, digest)) => (digest, Some(digest)),
            None => (leaf.split_once(':').map_or("latest", |(_, tag)| tag), None),
        };
        // The names go into a URL as they are, so `regctl` gets every
        // reference with a name outside the grammar of the registry API.
        let reference_is_valid = digest.map_or_else(|| is_tag(reference), is_sha256_digest);
        if !is_host(&host) || !is_repository(&repository) || !reference_is_valid {
            return None;
        }
        let path = format!("{repository}/manifests/{reference}");
        let body = self
            .fetch(&host, &path, digest, MANIFEST_MEDIA_TYPES, false)
            .await?;
        let manifest = String::from_utf8(body).ok().and_then(|raw| {
            let json: serde_json::Value = serde_json::from_str(&raw).ok()?;
            is_manifest_or_index(&json).then_some((raw, json))
        });
        if manifest.is_none() {
            // Such as the error page of a proxy in front of the registry.
            self.leave_to_regctl(&host, "it answers with something that is no manifest");
        }
        manifest
    }

    /// The blob `digest` of the repository of `image_ref`, such as an image
    /// config. `None` when `regctl` has to fetch it.
    pub(crate) async fn blob(&self, image_ref: &str, digest: &str) -> Option<Vec<u8>> {
        let (host, repository) = parse_image_ref(image_ref).ok()?;
        if !is_host(&host) || !is_repository(&repository) || !is_sha256_digest(digest) {
            return None;
        }
        let path = format!("{repository}/blobs/{digest}");
        self.fetch(&host, &path, Some(digest), "*/*", true).await
    }

    /// The bytes at `path` of the registry `host`, which must hash to
    /// `digest` when there is one. Only a blob may come through a redirect.
    async fn fetch(
        &self,
        host: &str,
        path: &str,
        digest: Option<&str>,
        accept: &'static str,
        redirect: bool,
    ) -> Option<Vec<u8>> {
        if self.regctl_has_settings(host).await || !self.may_ask(host) {
            return None;
        }
        let plain_http = self.plain_http_on_loopback && is_loopback(host);
        let scheme = if plain_http { "http" } else { "https" };
        let url = format!("{scheme}://{host}/v2/{path}");
        let deadline = tokio::time::Instant::now() + self.lookup_timeout;
        let mut asks_basic = false;
        let request = self.get(host, &url, accept, redirect, &mut asks_basic);
        let answer = tokio::time::timeout_at(deadline, request)
            .await
            .unwrap_or_else(|_| Err(Unanswered::Registry("it did not answer in time".into())));
        if let Err(Unanswered::Registry(reason)) = &answer {
            self.leave_to_regctl(host, reason);
            return None;
        }
        self.answered(host, asks_basic);
        let body = match answer.ok()? {
            Answer::Body(body) => body,
            // The storage gets the time that is left. What happens there
            // says nothing about the registry and ends this lookup only.
            Answer::Stored(target) => tokio::time::timeout_at(deadline, self.stored(target))
                .await
                .ok()??,
        };
        digest
            .is_none_or(|digest| digest::sha256_digest(&body) == digest)
            .then_some(body)
    }

    /// The bytes at the address of its object storage that a registry
    /// redirected a blob request to. The address is signed for that request,
    /// so this one carries no login and the address is never logged.
    async fn stored(&self, target: url::Url) -> Option<Vec<u8>> {
        let stored = self.http.get(target).send().await.ok()?;
        if stored.status() != StatusCode::OK {
            return None;
        }
        read_body(stored).await.ok()
    }

    /// Whether `regctl` has settings of its own for `host`, such as a
    /// mirror, a certificate, disabled Docker credentials or no TLS. The
    /// client knows none of them, so `regctl` answers for such a registry.
    /// A file that cannot be read or is no JSON counts as settings, because
    /// `regctl` is the one to report it.
    async fn regctl_has_settings(&self, host: &str) -> bool {
        let Some(path) = &self.regctl_config else {
            return false;
        };
        let raw = match tokio::fs::read(path).await {
            Ok(raw) => raw,
            Err(error) => return error.kind() != std::io::ErrorKind::NotFound,
        };
        let Ok(config) = serde_json::from_slice::<serde_json::Value>(&raw) else {
            return true;
        };
        let for_every_registry = config.get("hostDefault").is_some_and(|all| !all.is_null());
        let docker_creds_disabled = config
            .get("dockerCreds")
            .and_then(serde_json::Value::as_bool)
            == Some(false);
        for_every_registry
            || docker_creds_disabled
            || config
                .get("hosts")
                .and_then(|hosts| hosts.get(host))
                .is_some()
    }

    /// Sends the lookups at `host` to `regctl` for a while.
    fn leave_to_regctl(&self, host: &str, reason: &str) {
        let until = Instant::now() + self.regctl_period;
        let before = remember(&mut self.lock(), host, Registry::Regctl(until));
        // Lookups that were on their way end here together. One line says it.
        if !matches!(before, Some(Registry::Regctl(_))) {
            info!(
                registry = host,
                reason, "the registry client cannot answer for this registry; regctl does"
            );
        }
    }

    /// Asks the registry. Sets `asks_basic` when the registry asked for a
    /// Basic login on the way.
    async fn get(
        &self,
        host: &str,
        url: &str,
        accept: &'static str,
        redirect: bool,
        asks_basic: &mut bool,
    ) -> Result<Answer, Unanswered> {
        let mut login = match self.known(host) {
            Some(Registry::Basic) => Some(self.login(host).await?),
            _ => None,
        };
        loop {
            let mut request = self.http.get(url).header(ACCEPT, accept);
            if let Some(login) = &login {
                request = request.header(AUTHORIZATION, login);
            }
            let response = request
                .send()
                .await
                .map_err(|error| Unanswered::Registry(error.without_url().to_string()))?;
            let challenge = asks_for_basic(response.headers());
            match response.status() {
                StatusCode::OK => return read_body(response).await.map(Answer::Body),
                // A login goes to a registry only after it asked for one.
                // The other lookups learn of it when this one has its answer.
                StatusCode::UNAUTHORIZED if challenge && login.is_none() => {
                    login = Some(self.login(host).await?);
                    *asks_basic = true;
                }
                StatusCode::UNAUTHORIZED if challenge => {
                    let reason = "it refuses the login of the node's Docker configuration";
                    return Err(Unanswered::Registry(reason.into()));
                }
                // It asks for a token, or for fewer requests.
                status @ (StatusCode::UNAUTHORIZED | StatusCode::TOO_MANY_REQUESTS) => {
                    return Err(Unanswered::Registry(format!("it answered {status}")))
                }
                // Such as an image that it does not have.
                status if status.is_client_error() => return Err(Unanswered::Lookup),
                // A registry keeps blobs in object storage and redirects to it.
                status if redirect && status.is_redirection() => {
                    let plain_http = self.plain_http_on_loopback && is_loopback(host);
                    return redirect_target(&response, plain_http)
                        .map(Answer::Stored)
                        .ok_or(Unanswered::Lookup);
                }
                status => return Err(Unanswered::Registry(format!("it answered {status}"))),
            }
        }
    }

    /// The `Authorization` value for `host` from the node's Docker
    /// configuration, read again for each lookup.
    async fn login(&self, host: &str) -> Result<HeaderValue, Unanswered> {
        let no_login = || {
            Unanswered::Registry(
                "it asks for a login that the Docker configuration of the node does not hold"
                    .into(),
            )
        };
        let credentials = read_docker_auth(&self.docker_configs, host)
            .await
            .ok_or_else(no_login)?;
        let basic =
            BASE64_STANDARD.encode(format!("{}:{}", credentials.username, credentials.password));
        let mut value = HeaderValue::from_str(&format!("Basic {basic}")).map_err(|_| no_login())?;
        value.set_sensitive(true);
        Ok(value)
    }

    /// Whether a lookup at `host` may use the client now.
    fn may_ask(&self, host: &str) -> bool {
        let mut registries = self.lock();
        match registries.get(host) {
            Some(Registry::Regctl(until) | Registry::Probing(until)) if Instant::now() < *until => {
                false
            }
            Some(Registry::Regctl(_) | Registry::Probing(_)) => {
                let until = Instant::now() + self.lookup_timeout;
                registries.insert(host.to_owned(), Registry::Probing(until));
                true
            }
            _ => true,
        }
    }

    /// Notes that `host` answered a lookup, and whether it asked for a
    /// Basic login on the way. This ends the wait of the other lookups for
    /// the one that asked again. A `regctl` time that began meanwhile stays:
    /// a lookup that started before it ends none.
    fn answered(&self, host: &str, asks_basic: bool) {
        let mut registries = self.lock();
        match registries.get(host) {
            Some(Registry::Regctl(_)) => {}
            _ if asks_basic => {
                remember(&mut registries, host, Registry::Basic);
            }
            Some(Registry::Probing(_)) => {
                registries.remove(host);
            }
            _ => {}
        }
    }

    fn known(&self, host: &str) -> Option<Registry> {
        self.lock().get(host).copied()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<String, Registry>> {
        self.registries
            .lock()
            .expect("registry client lock poisoned")
    }
}

/// Notes `registry` for `host` and returns what was known before.
fn remember(
    registries: &mut HashMap<String, Registry>,
    host: &str,
    registry: Registry,
) -> Option<Registry> {
    if registries.len() >= MAX_KNOWN_REGISTRIES && !registries.contains_key(host) {
        registries.clear();
    }
    registries.insert(host.to_owned(), registry)
}

/// Where `regctl` keeps its settings for registries.
fn regctl_config_path() -> Option<PathBuf> {
    std::env::var_os("REGCTL_CONFIG")
        .map(PathBuf::from)
        .or_else(|| {
            let home = std::env::var_os("HOME")?;
            Some(PathBuf::from(home).join(".regctl/config.json"))
        })
}

/// Whether `json` has the shape of a schema-2 image manifest or index.
fn is_manifest_or_index(json: &serde_json::Value) -> bool {
    let is_schema_v2 = json
        .get("schemaVersion")
        .and_then(serde_json::Value::as_u64)
        == Some(2);
    let is_index = json
        .get("manifests")
        .is_some_and(serde_json::Value::is_array);
    let is_manifest = json.get("config").is_some_and(serde_json::Value::is_object)
        && json.get("layers").is_some_and(serde_json::Value::is_array);
    is_schema_v2 && (is_index || is_manifest)
}

/// Whether one of the challenges in `headers` is for the Basic scheme.
fn asks_for_basic(headers: &HeaderMap) -> bool {
    headers
        .get_all(WWW_AUTHENTICATE)
        .iter()
        .filter_map(|challenge| challenge.to_str().ok())
        .filter_map(|challenge| challenge.split_whitespace().next())
        .any(|scheme| scheme.eq_ignore_ascii_case("basic"))
}

/// Where a registry redirects a blob request to, when the client may follow.
fn redirect_target(response: &reqwest::Response, plain_http: bool) -> Option<url::Url> {
    let location = response.headers().get(LOCATION)?.to_str().ok()?;
    let target = response.url().join(location).ok()?;
    may_redirect_to(&target, plain_http).then_some(target)
}

/// A redirect stays on HTTPS. An address with a login in it would make the
/// request carry that login.
fn may_redirect_to(target: &url::Url, plain_http: bool) -> bool {
    (target.scheme() == "https" || plain_http)
        && target.username().is_empty()
        && target.password().is_none()
}

/// Whether `host` can go into a URL as it is: a name or an address, with a
/// port or without.
fn is_host(host: &str) -> bool {
    !host.is_empty()
        && host
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b':' | b'[' | b']'))
}

/// Whether `name` is a repository of the registry API: parts of lowercase
/// letters and digits, with `.`, `_` and `-` only inside a part.
fn is_repository(name: &str) -> bool {
    let alphanumeric = |b: &u8| b.is_ascii_lowercase() || b.is_ascii_digit();
    name.split('/').all(|part| {
        let part = part.as_bytes();
        part.first().is_some_and(alphanumeric)
            && part.last().is_some_and(alphanumeric)
            && part
                .iter()
                .all(|b| alphanumeric(b) || matches!(b, b'.' | b'_' | b'-'))
    })
}

fn is_tag(tag: &str) -> bool {
    let word = |b: u8| b.is_ascii_alphanumeric() || b == b'_';
    tag.len() <= 128
        && tag.bytes().next().is_some_and(word)
        && tag.bytes().all(|b| word(b) || matches!(b, b'.' | b'-'))
}

fn is_sha256_digest(digest: &str) -> bool {
    digest.strip_prefix("sha256:").is_some_and(|hex| {
        hex.len() == 64 && hex.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
    })
}

fn is_loopback(host: &str) -> bool {
    match url::Url::parse(&format!("http://{host}/"))
        .ok()
        .as_ref()
        .and_then(url::Url::host)
    {
        Some(url::Host::Domain(name)) => name == "localhost",
        Some(url::Host::Ipv4(address)) => address.is_loopback(),
        Some(url::Host::Ipv6(address)) => address.is_loopback(),
        None => false,
    }
}

async fn read_body(mut response: reqwest::Response) -> Result<Vec<u8>, Unanswered> {
    let expected = response
        .content_length()
        .unwrap_or(0)
        .min(MAX_BODY_BYTES as u64);
    let mut body = Vec::with_capacity(expected as usize);
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|error| Unanswered::Registry(error.without_url().to_string()))?
    {
        if body.len() + chunk.len() > MAX_BODY_BYTES {
            return Err(Unanswered::Lookup);
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

#[cfg(test)]
pub(crate) mod test_support {
    use super::*;

    /// A client that reads logins from `docker_config` and returns to a
    /// registry `regctl_period` after it could not answer for it. It reaches
    /// a registry on a loopback address without TLS.
    pub(crate) fn client(
        docker_config: Option<PathBuf>,
        regctl_period: Duration,
    ) -> Arc<RegistryClient> {
        Arc::new(RegistryClient::new(
            docker_config.into_iter().collect(),
            None,
            regctl_period,
            true,
        ))
    }
}

#[cfg(test)]
mod tests;
