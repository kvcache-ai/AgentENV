use std::collections::{BTreeSet, HashMap};
use std::path::PathBuf;
use std::time::Duration;

use anyhow::{Context, Result};
use tracing::{debug, info, warn};

use super::service::{unix_now_secs, ImageCacheService};
use super::state::ImageCacheState;
use crate::image::commit_index::{self, CommitIndex, OVERLAYBD_COMMIT_FILE, QCOW2_CACHE_FILE};

impl ImageCacheState {
    pub(super) fn plan_capacity_eviction(
        &self,
        high_watermark_bytes: u64,
        low_watermark_bytes: u64,
        evictable_before: u64,
    ) -> Vec<(String, u64)> {
        let live_bytes: u64 = self
            .commits
            .values()
            .filter(|e| !e.is_deleting() && (!e.config_refs.is_empty() || e.pins > 0))
            .filter_map(|e| e.size)
            .sum();
        if live_bytes <= high_watermark_bytes {
            return Vec::new();
        }

        let mut evictable: Vec<(u64, String)> = self
            .configs
            .iter()
            .filter(|(_, e)| !e.commits.is_empty() && e.last_used <= evictable_before)
            .map(|(name, e)| (e.last_used, name.clone()))
            .collect();
        evictable.sort();

        let mut remaining_refs: HashMap<&str, usize> = HashMap::new();
        let mut estimated_freed_bytes = 0u64;
        let mut candidates = Vec::new();

        for (last_used, filename) in evictable {
            if live_bytes.saturating_sub(estimated_freed_bytes) <= low_watermark_bytes {
                break;
            }
            if let Some(cfg) = self.configs.get(&filename) {
                for (slug, _) in &cfg.commits {
                    if let Some(commit) = self
                        .commits
                        .get(slug)
                        .filter(|c| !c.is_deleting() && c.pins == 0)
                    {
                        if let Some(commit_size) = commit.size.filter(|&sz| sz > 0) {
                            let rem = remaining_refs
                                .entry(slug.as_str())
                                .or_insert(commit.config_refs.len());
                            *rem = rem.saturating_sub(1);
                            if *rem == 0 {
                                estimated_freed_bytes += commit_size;
                            }
                        }
                    }
                }
            }
            candidates.push((filename, last_used));
        }
        candidates.retain(|(filename, _)| {
            self.configs.get(filename).is_some_and(|cfg| {
                cfg.commits
                    .iter()
                    .any(|(slug, _)| remaining_refs.get(slug.as_str()) == Some(&0))
            })
        });
        candidates
    }

    pub(super) fn collectable_commits(&self) -> Vec<String> {
        let mut candidates: Vec<String> = self
            .commits
            .iter()
            .filter(|(_, e)| !e.is_deleting() && e.config_refs.is_empty() && e.pins == 0)
            .map(|(slug, _)| slug.clone())
            .collect();
        candidates.sort();
        candidates
    }
}

impl ImageCacheService {
    pub(super) async fn run_maintenance(
        &self,
        watermark: Option<(u64, u64)>,
        min_age: Duration,
    ) -> Result<(usize, u64, usize)> {
        self.ensure_initialized().await?;

        if let Some((high, low)) = watermark {
            let cutoff = unix_now_secs().saturating_sub(min_age.as_secs());
            let candidates = self.lock_state().plan_capacity_eviction(high, low, cutoff);
            // A reference record must not outlive its image: the image can come
            // back through another reference, and the record would then answer
            // for a reference that the registry was not asked about again. So
            // the records go before the images. A candidate that stays after
            // all costs one registry lookup.
            let leaving: BTreeSet<PathBuf> = candidates
                .iter()
                .map(|(filename, _)| self.config_dir.join(filename))
                .collect();
            if !leaving.is_empty() {
                match self.prune_image_references(&leaving).await {
                    Ok(_) => self.evict_source_configs(&candidates, cutoff).await,
                    Err(error) => warn!(
                        error = %format_args!("{error:#}"),
                        "failed to remove the image reference records of eviction candidates; skipping source config eviction"
                    ),
                }
            }
        }
        let (collected, freed_bytes) = self.sweep_unreferenced_commits().await;
        match self.prune_image_references(&BTreeSet::new()).await {
            Ok(0) => {}
            Ok(removed) => debug!(removed, "pruned stale image reference records"),
            Err(error) => warn!(
                error = %format_args!("{error:#}"),
                "failed to prune image reference records"
            ),
        }
        let retained = self
            .lock_state()
            .commits
            .values()
            .filter(|e| e.size.is_some())
            .count();
        Ok((collected, freed_bytes, retained))
    }

    async fn evict_source_configs(&self, candidates: &[(String, u64)], evictable_before: u64) {
        for (filename, expected_last_used) in candidates {
            let Ok(_lock) = self.config_mutex(filename).try_lock_owned() else {
                continue;
            };
            if !self.lock_state().configs.get(filename).is_some_and(|e| {
                e.last_used == *expected_last_used && e.last_used <= evictable_before
            }) {
                continue;
            }
            let config_path = self.config_path(filename);
            if let Err(error) = tokio::fs::remove_file(&config_path).await {
                if error.kind() != std::io::ErrorKind::NotFound {
                    warn!(config = %config_path.display(), error = %error, "failed to evict source image config");
                    continue;
                }
            }
            self.lock_state().unroot_config(filename);
            let _ = tokio::fs::remove_file(config_path.with_extension("metadata.json")).await;
        }
    }

    async fn sweep_unreferenced_commits(&self) -> (usize, u64) {
        let candidates = self.lock_state().collectable_commits();
        let mut collected = 0usize;
        let mut freed_bytes = 0u64;

        for slug in candidates {
            let Some(expected_size) = self.lock_state().claim_deleting(&slug) else {
                continue;
            };
            let dir = self.commit_store.join(&slug);
            match tokio::fs::symlink_metadata(&dir).await {
                Ok(meta) if meta.file_type().is_dir() => {}
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                    self.lock_state().complete_delete(&slug);
                    continue;
                }
                Ok(_) => {
                    warn!(slug = %slug, path = %dir.display(), "skipping non-directory image cache commit entry during GC");
                    self.lock_state().abort_delete(&slug);
                    continue;
                }
                Err(err) => {
                    warn!(slug = %slug, error = %err, "failed to stat image cache commit dir during GC");
                    self.lock_state().abort_delete(&slug);
                    continue;
                }
            }

            let mut file = dir.join(OVERLAYBD_COMMIT_FILE);
            let mut metadata = tokio::fs::symlink_metadata(&file).await;
            if metadata
                .as_ref()
                .is_err_and(|error| error.kind() == std::io::ErrorKind::NotFound)
            {
                file = dir.join(QCOW2_CACHE_FILE);
                metadata = tokio::fs::symlink_metadata(&file).await;
            }
            let size = match (metadata, expected_size) {
                (Err(err), _) if err.kind() == std::io::ErrorKind::NotFound => {
                    let _ = tokio::fs::remove_dir(&dir).await;
                    self.lock_state().complete_delete(&slug);
                    continue;
                }
                (Ok(meta), Some(sz)) if meta.file_type().is_file() && meta.len() == sz => sz,
                (Ok(_), _) => {
                    debug!(slug = %slug, "skipping unverifiable image cache commit during GC");
                    self.lock_state().abort_delete(&slug);
                    continue;
                }
                (Err(err), _) => {
                    warn!(slug = %slug, error = %err, "failed to stat image cache commit file during GC");
                    self.lock_state().abort_delete(&slug);
                    continue;
                }
            };

            match tokio::fs::remove_file(&file).await {
                Ok(()) => {
                    let _ = tokio::fs::remove_dir(&dir).await;
                    info!(slug = %slug, size, "image cache reclaimed unreferenced commit");
                    collected += 1;
                    freed_bytes += size;
                    self.lock_state().complete_delete(&slug);
                }
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                    let _ = tokio::fs::remove_dir(&dir).await;
                    self.lock_state().complete_delete(&slug);
                }
                Err(err) => {
                    warn!(slug = %slug, error = %err, "failed to delete collectable image cache commit");
                    self.lock_state().abort_delete(&slug);
                }
            }
        }

        match self.reclaim_stale_indexes().await {
            Ok(n) if n > 0 => {
                info!(
                    stale_indexes = n,
                    "image cache reclaimed stale conversion indexes"
                );
            }
            Ok(_) => {}
            Err(error) => warn!(error = %error, "image cache stale-index reclaim failed"),
        }
        (collected, freed_bytes)
    }

    async fn reclaim_stale_indexes(&self) -> Result<usize> {
        let mut digest_dirs = match tokio::fs::read_dir(&self.index_dir).await {
            Ok(dirs) => dirs,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(0),
            Err(err) => return Err(err).context("read image cache index dir"),
        };
        let mut removed = 0usize;
        while let Some(digest_dir) = digest_dirs.next_entry().await? {
            if !digest_dir.file_type().await?.is_dir() {
                continue;
            }
            let dir_path = digest_dir.path();
            let mut files = tokio::fs::read_dir(&dir_path).await?;
            let mut remaining = 0usize;
            while let Some(file) = files.next_entry().await? {
                let path = file.path();
                if path.extension().and_then(|e| e.to_str()) != Some("json") {
                    remaining += 1;
                    continue;
                }
                let stale = match CommitIndex::read(&path).await {
                    Ok(Some(idx)) => !self
                        .lock_state()
                        .commits
                        .contains_key(&commit_index::digest_slug(&idx.commit_digest)),
                    Ok(None) => true,
                    Err(error) => {
                        warn!(index = %path.display(), error = %error, "failed to read image cache index; keeping it");
                        false
                    }
                };
                if stale && tokio::fs::remove_file(&path).await.is_ok() {
                    removed += 1;
                } else if !stale {
                    remaining += 1;
                }
            }
            if remaining == 0 {
                let _ = tokio::fs::remove_dir(&dir_path).await;
            }
        }
        Ok(removed)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex as StdMutex};

    use super::*;
    use crate::image::ImageResolutionMetadata;

    fn commits(items: &[(&str, u64)]) -> Vec<(String, u64)> {
        items.iter().map(|(s, sz)| ((*s).into(), *sz)).collect()
    }

    #[test]
    fn exact_refs_eviction_plans_and_mtime_debounce() {
        let mut state = ImageCacheState::default();
        let meta = ImageResolutionMetadata::default();
        state
            .root_config("remote-image.json".into(), commits(&[]), meta.clone(), 5, 5)
            .unwrap();
        state
            .root_config(
                "a-image.json".into(),
                commits(&[("sha256-shared", 500), ("sha256-a-only", 50)]),
                meta.clone(),
                10,
                10,
            )
            .unwrap();
        state
            .root_config(
                "b-image.json".into(),
                commits(&[("sha256-other", 300), ("sha256-shared", 500)]),
                meta,
                20,
                20,
            )
            .unwrap();

        assert_eq!(
            state.plan_capacity_eviction(800, 400, 100),
            vec![("a-image.json".into(), 10), ("b-image.json".into(), 20)]
        );
        assert!(!state.touch_config("a-image.json", 50, 60));
        assert!(state.touch_config("a-image.json", 70, 60));
        assert!(!state.touch_config("a-image.json", 129, 60));
        assert!(state.touch_config("a-image.json", 130, 60));

        state.unroot_config("a-image.json");
        assert_eq!(state.collectable_commits(), vec!["sha256-a-only"]);
    }

    #[test]
    fn capacity_eviction_ignores_pinned_bytes_and_skips_zero_gain_configs() {
        let state = Arc::new(StdMutex::new(ImageCacheState::default()));
        let meta = ImageResolutionMetadata::default();
        {
            let mut g = state.lock().unwrap();
            g.root_config(
                "pinned-only-image.json".into(),
                commits(&[("sha256-pinned", 600)]),
                meta.clone(),
                5,
                5,
            )
            .unwrap();
            g.root_config(
                "shared-with-fresh-old-image.json".into(),
                commits(&[("sha256-fresh-shared", 200)]),
                meta.clone(),
                8,
                8,
            )
            .unwrap();
            g.root_config(
                "shared-with-fresh-new-image.json".into(),
                commits(&[("sha256-fresh-shared", 200)]),
                meta.clone(),
                200,
                200,
            )
            .unwrap();
            g.root_config(
                "mixed-image.json".into(),
                commits(&[("sha256-pinned", 600), ("sha256-mixed-leaf", 250)]),
                meta.clone(),
                10,
                10,
            )
            .unwrap();
            g.root_config(
                "unpinned-image.json".into(),
                commits(&[("sha256-unpinned", 300)]),
                meta,
                20,
                20,
            )
            .unwrap();
        }

        let _pin = ImageCacheState::try_pin(&state, &["sha256-pinned".to_string()]).expect("pin");

        let plan = state.lock().unwrap().plan_capacity_eviction(1200, 850, 100);
        assert_eq!(
            plan,
            vec![
                ("mixed-image.json".into(), 10),
                ("unpinned-image.json".into(), 20),
            ]
        );
    }

    #[test]
    fn capacity_eviction_excludes_collectable_orphan_bytes() {
        let state = Arc::new(StdMutex::new(ImageCacheState::default()));
        let meta = ImageResolutionMetadata::default();
        {
            let mut g = state.lock().unwrap();
            g.confirm_commits(&commits(&[("sha256-orphan", 8192)]));
            g.root_config(
                "aged-image.json".into(),
                commits(&[("sha256-aged", 4096)]),
                meta.clone(),
                10,
                10,
            )
            .unwrap();
            // 12 KiB on disk, but 8 KiB is already collectable by orphan sweep -> 4 KiB live.
            assert!(g.plan_capacity_eviction(10240, 4096, 100).is_empty());
        }

        // A pinned unrooted commit (e.g. in-flight conversion) is still live, so aged config evicts.
        let pin = ImageCacheState::try_pin(&state, &["sha256-orphan".to_string()]).expect("pin");
        assert_eq!(
            state
                .lock()
                .unwrap()
                .plan_capacity_eviction(10240, 4096, 100),
            vec![("aged-image.json".into(), 10)]
        );
        drop(pin);

        // Partial orphan deduction: 3 KiB orphan + 3 * 4 KiB configs -> 12 KiB live, evicts 2 not 3.
        let mut g = state.lock().unwrap();
        g.confirm_commits(&commits(&[("sha256-orphan", 3072)]));
        g.root_config(
            "older-image.json".into(),
            commits(&[("sha256-older", 4096)]),
            meta.clone(),
            5,
            5,
        )
        .unwrap();
        g.root_config(
            "newer-image.json".into(),
            commits(&[("sha256-newer", 4096)]),
            meta,
            20,
            20,
        )
        .unwrap();
        assert_eq!(
            g.plan_capacity_eviction(10240, 4096, 100),
            vec![
                ("older-image.json".into(), 5),
                ("aged-image.json".into(), 10),
            ]
        );
    }
}
