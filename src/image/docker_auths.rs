//! The `auths` entries of a Docker configuration file: the registry logins
//! that a node holds without running a credential helper.

use std::path::PathBuf;

use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use base64::Engine;
use url::Url;

/// A registry login. Its `Debug` form leaves the password out.
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct DockerRegistryCredentials {
    pub(crate) username: String,
    pub(crate) password: String,
}

impl std::fmt::Debug for DockerRegistryCredentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DockerRegistryCredentials")
            .field("username", &self.username)
            .finish_non_exhaustive()
    }
}

/// The login for `registry` in the `auths` of the first of `config_files`
/// that holds one. The files are read at each call, so a login that another
/// process renews takes effect at once.
pub(crate) async fn read_docker_auth(
    config_files: &[PathBuf],
    registry: &str,
) -> Option<DockerRegistryCredentials> {
    for path in config_files {
        let Ok(bytes) = tokio::fs::read(path).await else {
            continue;
        };
        let Ok(config) = serde_json::from_slice::<serde_json::Value>(&bytes) else {
            continue;
        };
        if let Some(credentials) = parse_docker_auths(&config["auths"], registry) {
            return Some(credentials);
        }
    }
    None
}

pub(crate) fn docker_config_candidates() -> Vec<PathBuf> {
    [
        std::env::var_os("DOCKER_CONFIG")
            .map(PathBuf::from)
            .map(|path| path.join("config.json")),
        std::env::var_os("HOME")
            .map(PathBuf::from)
            .map(|path| path.join(".docker/config.json")),
    ]
    .into_iter()
    .flatten()
    .collect()
}

pub(crate) fn parse_docker_auths(
    auths: &serde_json::Value,
    registry: &str,
) -> Option<DockerRegistryCredentials> {
    let obj = auths.as_object()?;
    for (address, value) in obj {
        if !docker_auth_address_matches(address, registry) {
            continue;
        }
        if let Some(auth) = value.get("auth").and_then(serde_json::Value::as_str) {
            if let Ok(decoded) = BASE64_STANDARD.decode(auth) {
                if let Ok(decoded) = String::from_utf8(decoded) {
                    if let Some((username, password)) = decoded.split_once(':') {
                        return Some(DockerRegistryCredentials {
                            username: username.to_string(),
                            password: password.to_string(),
                        });
                    }
                }
            }
        }
        if let (Some(username), Some(password)) = (
            value.get("username").and_then(serde_json::Value::as_str),
            value.get("password").and_then(serde_json::Value::as_str),
        ) {
            return Some(DockerRegistryCredentials {
                username: username.to_string(),
                password: password.to_string(),
            });
        }
    }
    None
}

pub(crate) fn docker_auth_address_matches(address: &str, registry: &str) -> bool {
    let trimmed = address
        .trim()
        .trim_end_matches('/')
        .trim_end_matches("/v1")
        .trim_end_matches("/v2");
    if trimmed == registry {
        return true;
    }
    Url::parse(trimmed)
        .ok()
        .and_then(|url| {
            let host = url.host_str()?;
            Some(match url.port() {
                Some(port) => format!("{host}:{port}"),
                None => host.to_string(),
            })
        })
        .as_deref()
        == Some(registry)
}
