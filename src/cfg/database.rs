use std::fmt;
use std::path::{Path, PathBuf};

use anyhow::{bail, ensure, Result};
use confique::Config;

use super::{impl_config_default, resolve_path};

pub const DEFAULT_SQLITE_URL: &str = "sqlite://$AENV_HOME/metadata.sqlite3";
const SQLITE_SCHEME: &str = "sqlite://";

/// Validated metadata store target derived from `[database].url`.
#[derive(Clone)]
pub enum MetadataStoreConfig {
    Remote { address: String },
    Embedded(agentenv_metadata::DatabaseConfig),
}

impl fmt::Debug for MetadataStoreConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Remote { address } => {
                let display = redact_url_for_debug(address);
                f.debug_struct("Remote").field("address", &display).finish()
            }
            Self::Embedded(agentenv_metadata::DatabaseConfig::Sqlite { path }) => f
                .debug_struct("EmbeddedSqlite")
                .field("path", path)
                .finish(),
            Self::Embedded(agentenv_metadata::DatabaseConfig::Postgres { .. }) => f
                .debug_struct("EmbeddedPostgres")
                .field("url", &"<redacted>")
                .finish(),
        }
    }
}

fn redact_url_for_debug(raw: &str) -> &str {
    let trimmed = raw.trim();
    if trimmed.starts_with("postgres://")
        || trimmed.starts_with("postgresql://")
        || url::Url::parse(trimmed).is_ok_and(|parsed| parsed.password().is_some())
    {
        "<redacted>"
    } else {
        trimmed
    }
}

#[derive(Clone, Config)]
pub struct DatabaseConfig {
    /// Unified metadata database target URL:
    /// - `sqlite://<path>` (default `sqlite://$AENV_HOME/metadata.sqlite3`): embedded SQLite
    /// - `postgres://...` or `postgresql://...`: embedded PostgreSQL
    /// - `http://...` or `https://...`: standalone `server metadata serve` endpoint
    #[config(
        default = "sqlite://$AENV_HOME/metadata.sqlite3",
        env = "AENV_DATABASE_URL"
    )]
    pub url: String,
}

impl_config_default!(DatabaseConfig);

impl fmt::Debug for DatabaseConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DatabaseConfig")
            .field("url", &redact_url_for_debug(&self.url))
            .finish()
    }
}

impl DatabaseConfig {
    pub(super) fn normalize(&mut self, home: &Path, config_dir: &Path) -> Result<()> {
        let trimmed = self.url.trim();
        if trimmed.is_empty() {
            self.url = DEFAULT_SQLITE_URL.to_owned();
        } else if trimmed.len() != self.url.len() {
            self.url = trimmed.to_owned();
        }
        if let Some(raw_path) = self.url.strip_prefix(SQLITE_SCHEME) {
            if !raw_path.is_empty() {
                let resolved = resolve_path(home, config_dir, Path::new(raw_path));
                self.url = format!("{SQLITE_SCHEME}{}", resolved.display());
            }
        }
        Ok(())
    }

    /// Applies an explicit CLI `--database-url` override and normalizes any SQLite path.
    pub fn apply_override(&mut self, url: &str, home: &Path, base_dir: &Path) -> Result<()> {
        self.url = url.to_owned();
        self.normalize(home, base_dir)
    }

    pub fn validate(&self) -> Result<()> {
        self.store_config().map(|_| ())
    }

    pub fn embedded_sqlite_path(&self) -> Option<&Path> {
        self.url
            .trim()
            .strip_prefix(SQLITE_SCHEME)
            .filter(|path| !path.is_empty())
            .map(Path::new)
    }

    /// Parses `[database].url` into its embedded database or remote metadata service target.
    pub fn store_config(&self) -> Result<MetadataStoreConfig> {
        let trimmed = self.url.trim();
        ensure!(!trimmed.is_empty(), "database.url must not be empty");
        if let Some(raw_path) = trimmed.strip_prefix(SQLITE_SCHEME) {
            ensure!(
                !raw_path.is_empty(),
                "database.url sqlite:// path must not be empty"
            );
            return Ok(MetadataStoreConfig::Embedded(
                agentenv_metadata::DatabaseConfig::Sqlite {
                    path: PathBuf::from(raw_path),
                },
            ));
        }
        let parsed = url::Url::parse(trimmed).map_err(|_| {
            anyhow::anyhow!(
                "database.url must be a sqlite://, postgres://, postgresql://, http://, or https:// URL"
            )
        })?;
        match parsed.scheme() {
            "postgres" | "postgresql" => {
                ensure!(
                    parsed.has_host(),
                    "database.url PostgreSQL URL must include a host"
                );
                Ok(MetadataStoreConfig::Embedded(
                    agentenv_metadata::DatabaseConfig::Postgres {
                        url: trimmed.to_owned(),
                    },
                ))
            }
            "http" | "https" => {
                ensure!(
                    parsed.has_host(),
                    "database.url metadata service URL must include a host"
                );
                Ok(MetadataStoreConfig::Remote {
                    address: trimmed.trim_end_matches('/').to_owned(),
                })
            }
            _ => bail!(
                "database.url must use sqlite://, postgres://, postgresql://, http://, or https://"
            ),
        }
    }
}
