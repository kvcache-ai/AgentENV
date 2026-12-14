use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{bail, Result};
use confique::Config;
use overlaybd::config::lexically_normalize_path;

const IMAGE_CACHE_COMMIT_DIR: &str = "commits";
const IMAGE_CACHE_REMOTE_BLOCKS_DIR: &str = "remote-blocks";
const BYTES_PER_GIB: u64 = 1024 * 1024 * 1024;
const MIN_REFILL_SIZE: u32 = 4096;

#[derive(Debug, Config, Clone)]
pub struct ImageConfig {
    #[config(nested)]
    pub resolver: ImageResolverConfig,
    #[config(nested)]
    pub cache: ImageCacheConfig,
}

#[derive(Debug, Config, Clone)]
pub struct ImageResolverConfig {
    #[config(default = "ubuntu:24.04")]
    pub default_image: String,
    #[config(default = ["docker.io", "ghcr.io"])]
    pub search_registries: Vec<String>,
    /// Allow AgentENV to convert standard OCI tar layers into local overlaybd
    /// commits. When false, non-overlaybd OCI images fail unless an
    /// overlaybd-native referrer is selected first.
    #[config(default = true)]
    pub convert_standard_oci: bool,
    /// Whitelist of registry hosts (e.g. `docker.io`, `ghcr.io`,
    /// `registry.example.com:5000`). `None` (key omitted) imposes no
    /// restriction; an explicit empty list `[]` rejects every registry.
    /// Otherwise only image references whose registry host is in this list are
    /// resolvable; anything else is rejected with an `ImageError::InvalidReference`.
    /// This gate is applied to both fully-qualified references and the
    /// candidates produced by expanding short references via
    /// `search_registries`.
    pub allowed_registries: Option<Vec<String>>,
    /// Reference prefixes for which standard OCI images are checked for OCI
    /// referrers with an overlaybd-native artifact before falling back to local
    /// layer conversion. Prefixes are matched with `starts_with`; include the
    /// trailing slash yourself, e.g. `registry.example.com/` or
    /// `registry.example.com/team/`.
    #[config(default = [])]
    pub try_referrers_overlaybd_prefixes: Vec<String>,
    /// Publish pulled standard OCI images to the repository in the background
    /// as `aenv/<host>/<path>:<tag>`.
    #[config(default = true)]
    pub publish_pulled_images: bool,
    /// Registry hosts whose pulled images `publish_pulled_images` publishes.
    /// An empty list allows every registry.
    #[config(default = [])]
    pub publish_pulled_registries: Vec<String>,
    /// Seconds one regctl call for metadata (a manifest, an index, the
    /// referrers) may take before it is killed and retried, and a background
    /// image copy may go without progress.
    #[config(default = 60u64)]
    pub regctl_timeout_secs: u64,
    /// Seconds one blob transfer through regctl (an image export) may take.
    #[config(default = 1800u64)]
    pub regctl_blob_timeout_secs: u64,
}

#[derive(Debug, Config, Clone)]
pub struct ImageCacheConfig {
    #[config(default = "$AENV_HOME/image-cache")]
    pub root_dir: PathBuf,
    /// Budget for capacity-driven eviction of local commit bytes. Enforced only
    /// when `[image.cache.gc].enabled` is set: the GC evicts least-recently-used
    /// source configs once usage crosses the high watermark. Unset = no cap.
    pub capacity_gb: Option<u64>,
    #[config(nested)]
    pub remote_blocks: ImageRemoteBlocksCacheConfig,
    #[config(nested)]
    pub gc: ImageCacheGcConfig,
}

#[derive(Debug, Config, Clone)]
pub struct ImageRemoteBlocksCacheConfig {
    #[config(default = 100u32)]
    pub max_size_gb: u32,
    /// Idle age in seconds after which a cache entry held open by a running
    /// sandbox may have its cached blocks reclaimed under capacity pressure.
    /// The entry is kept and refills on demand; 0 disables open-entry
    /// eviction. Written to generated overlaybd `cacheConfig.openEvictIdleSecs`
    /// for both the remote-blocks and memory-blocks caches.
    #[config(default = 600u64)]
    pub open_evict_idle_secs: u64,
    /// Bytes fetched from the registry for each cache miss, which is also the
    /// cache's block size. A power of two of at least 4096. Written to
    /// generated overlaybd `cacheConfig.refillSize` for the remote-blocks
    /// cache only; the memory-blocks cache keeps 256 KiB.
    #[config(default = 262144u32)]
    pub refill_size: u32,
}

/// Background image-cache GC scheduling. When enabled it evicts eligible
/// source configs and reclaims unreferenced local commits on each interval.
#[derive(Debug, Config, Clone)]
pub struct ImageCacheGcConfig {
    #[config(default = true)]
    pub enabled: bool,
    #[config(default = 1800u64)]
    pub interval_secs: u64,
    /// Min time since last use before a source config is eligible for
    /// capacity-driven eviction (the LRU floor).
    #[config(default = 600u64)]
    pub min_age_secs: u64,
    /// Start evicting when local commit bytes exceed `capacity_gb` * this ratio.
    #[config(default = 0.95)]
    pub high_watermark_ratio: f64,
    /// Evict down to `capacity_gb` * this ratio once the high watermark trips.
    #[config(default = 0.70)]
    pub low_watermark_ratio: f64,
}

/// Derived image-cache paths and limits used by runtime components.
#[derive(Clone, Debug)]
pub struct ResolvedImageCacheConfig {
    pub root_dir: PathBuf,
    pub commit_store: PathBuf,
    pub remote_blocks_dir: PathBuf,
    pub remote_blocks_size_gb: u32,
    pub capacity_bytes: Option<u64>,
    pub open_evict_idle_secs: u64,
    pub remote_blocks_refill_size: u32,
}

/// Resolved background image-cache GC schedule.
#[derive(Clone, Debug)]
pub struct ResolvedImageCacheGcConfig {
    pub enabled: bool,
    pub interval: Duration,
    pub min_age: Duration,
    /// Validated to `0 < low_watermark_ratio <= high_watermark_ratio <= 1`.
    pub high_watermark_ratio: f64,
    pub low_watermark_ratio: f64,
}

impl ResolvedImageCacheGcConfig {
    /// Watermark byte budgets derived from the cache `capacity_bytes`. `None`
    /// when capacity is unset (capacity-driven eviction is then disabled).
    pub(crate) fn watermark_bytes(&self, capacity_bytes: Option<u64>) -> Option<(u64, u64)> {
        let capacity = capacity_bytes? as f64;
        let high = (capacity * self.high_watermark_ratio) as u64;
        let low = (capacity * self.low_watermark_ratio) as u64;
        Some((high, low))
    }
}

impl ImageConfig {
    pub(crate) fn normalize(config: &mut Self, config_dir: &Path, home_path: &Path) {
        config.resolver.normalize();
        config.cache.gc.normalize();
        let raw = super::resolve_path(home_path, config_dir, &config.cache.root_dir);
        config.cache.root_dir = lexically_normalize_path(&raw);
    }
}

impl ImageCacheConfig {
    pub(crate) fn layout(&self) -> ResolvedImageCacheConfig {
        let root_dir = lexically_normalize_path(&self.root_dir);
        let remote_blocks_size_gb = self.remote_blocks.max_size_gb;
        let capacity_bytes = self.capacity_gb.map(|gb| gb.saturating_mul(BYTES_PER_GIB));
        ResolvedImageCacheConfig {
            commit_store: root_dir.join(IMAGE_CACHE_COMMIT_DIR),
            remote_blocks_dir: root_dir.join(IMAGE_CACHE_REMOTE_BLOCKS_DIR),
            root_dir,
            remote_blocks_size_gb,
            capacity_bytes,
            open_evict_idle_secs: self.remote_blocks.open_evict_idle_secs,
            remote_blocks_refill_size: self.remote_blocks.refill_size,
        }
    }

    pub(crate) fn gc_schedule(&self) -> ResolvedImageCacheGcConfig {
        ResolvedImageCacheGcConfig {
            enabled: self.gc.enabled,
            interval: Duration::from_secs(self.gc.interval_secs),
            min_age: Duration::from_secs(self.gc.min_age_secs),
            high_watermark_ratio: self.gc.high_watermark_ratio,
            low_watermark_ratio: self.gc.low_watermark_ratio,
        }
    }
}

impl ImageCacheGcConfig {
    fn normalize(&mut self) {
        if self.interval_secs == 0 {
            self.interval_secs = Self::default().interval_secs;
        }
    }

    pub(crate) fn validate(&self) -> Result<()> {
        validate_ratio(
            "image.cache.gc.high_watermark_ratio",
            self.high_watermark_ratio,
        )?;
        validate_ratio(
            "image.cache.gc.low_watermark_ratio",
            self.low_watermark_ratio,
        )?;
        if self.low_watermark_ratio > self.high_watermark_ratio {
            bail!(
                "image.cache.gc.low_watermark_ratio ({}) must be <= image.cache.gc.high_watermark_ratio ({})",
                self.low_watermark_ratio,
                self.high_watermark_ratio
            );
        }
        Ok(())
    }
}

impl ImageRemoteBlocksCacheConfig {
    /// OverlayBD accepts only a power of two that is a multiple of 4 KiB, and
    /// otherwise fails when the ublk daemon opens the cache. Checking here
    /// fails at startup with the key's name.
    pub(crate) fn validate(&self) -> Result<()> {
        if self.refill_size < MIN_REFILL_SIZE || !self.refill_size.is_power_of_two() {
            bail!(
                "image.cache.remote_blocks.refill_size must be a power of two >= {MIN_REFILL_SIZE}, got {}",
                self.refill_size
            );
        }
        Ok(())
    }
}

fn validate_ratio(name: &str, value: f64) -> Result<()> {
    if !value.is_finite() || value <= 0.0 || value > 1.0 {
        bail!("{name} must be > 0 and <= 1, got {value}");
    }
    Ok(())
}

super::impl_config_default!(
    ImageConfig,
    ImageResolverConfig,
    ImageCacheConfig,
    ImageRemoteBlocksCacheConfig,
    ImageCacheGcConfig,
);

impl ImageResolverConfig {
    pub(crate) fn regctl_timeout(&self) -> Duration {
        Duration::from_secs(self.regctl_timeout_secs.max(1))
    }

    pub(crate) fn regctl_blob_timeout(&self) -> Duration {
        Duration::from_secs(self.regctl_blob_timeout_secs.max(1))
    }

    fn normalize(&mut self) {
        self.default_image = self.default_image.trim().to_string();
        if self.default_image.is_empty() {
            self.default_image = Self::default().default_image;
        }
        self.search_registries = self
            .search_registries
            .iter()
            .map(|registry| registry.trim().trim_end_matches('/').to_string())
            .collect();
        self.publish_pulled_registries = self
            .publish_pulled_registries
            .iter()
            .map(|registry| registry.trim().trim_end_matches('/').to_string())
            .collect();
        // Keep `None` (unset = no restriction) distinct from `Some([])`
        // (explicit empty list = deny all). Only trim/drop empty entries.
        self.allowed_registries = self.allowed_registries.as_ref().map(|registries| {
            registries
                .iter()
                .filter_map(|registry| {
                    let host = registry.trim().trim_end_matches('/');
                    (!host.is_empty()).then(|| host.to_string())
                })
                .collect()
        });
        self.try_referrers_overlaybd_prefixes = self
            .try_referrers_overlaybd_prefixes
            .iter()
            .filter_map(|prefix| {
                let prefix = prefix.trim();
                (!prefix.is_empty()).then(|| prefix.to_string())
            })
            .collect();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn layout_carries_open_evict_idle_secs() {
        let mut config = ImageCacheConfig::default();
        config.remote_blocks.open_evict_idle_secs = 120;
        assert_eq!(config.layout().open_evict_idle_secs, 120);
        assert_eq!(
            ImageCacheConfig::default().layout().open_evict_idle_secs,
            600
        );
    }

    #[test]
    fn layout_carries_remote_blocks_refill_size() {
        let mut config = ImageCacheConfig::default();
        config.remote_blocks.refill_size = 1024 * 1024;
        assert_eq!(config.layout().remote_blocks_refill_size, 1024 * 1024);
        assert_eq!(
            ImageCacheConfig::default()
                .layout()
                .remote_blocks_refill_size,
            262144
        );
    }

    #[test]
    fn validate_rejects_invalid_gc_watermarks() {
        let cases = [
            (
                ImageCacheGcConfig {
                    high_watermark_ratio: 1.2,
                    ..Default::default()
                },
                "high_watermark_ratio",
            ),
            (
                ImageCacheGcConfig {
                    high_watermark_ratio: 0.5,
                    low_watermark_ratio: 0.7,
                    ..Default::default()
                },
                "low_watermark_ratio",
            ),
        ];

        for (config, expected_error) in cases {
            let err = config.validate().unwrap_err();
            assert!(
                err.to_string().contains(expected_error),
                "expected error containing {expected_error:?}, got: {err}"
            );
        }
    }

    #[test]
    fn resolver_regctl_timeouts_default_and_clamp_zero() {
        let mut config = ImageResolverConfig::default();
        assert_eq!(config.regctl_timeout(), Duration::from_secs(60));
        assert_eq!(config.regctl_blob_timeout(), Duration::from_secs(1800));

        config.regctl_timeout_secs = 0;
        config.regctl_blob_timeout_secs = 0;
        assert_eq!(config.regctl_timeout(), Duration::from_secs(1));
        assert_eq!(config.regctl_blob_timeout(), Duration::from_secs(1));
    }
}
