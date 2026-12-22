use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, Mutex as StdMutex};

use anyhow::{bail, Result};
use tokio::sync::{futures::OwnedNotified, Notify};

use crate::image::ImageResolutionMetadata;

#[derive(Clone, Debug, Default)]
pub(super) enum CommitState {
    #[default]
    Available,
    Deleting(Arc<Notify>),
}

#[derive(Debug, Default)]
pub(super) struct CommitEntry {
    pub(super) config_refs: BTreeSet<String>,
    pub(super) pins: usize,
    /// Confirmed physical byte size on disk (`None` until disk check or write completes).
    pub(super) size: Option<u64>,
    pub(super) state: CommitState,
}

impl CommitEntry {
    pub(super) fn is_deleting(&self) -> bool {
        matches!(self.state, CommitState::Deleting(_))
    }
}

#[derive(Debug)]
pub(super) struct ConfigEntry {
    pub(super) commits: Vec<(String, u64)>,
    pub(super) metadata: ImageResolutionMetadata,
    pub(super) last_used: u64,
    pub(super) persisted_mtime: u64,
}

/// RAII lease keeping referenced commit-store layers alive in memory.
#[derive(Debug, Default)]
pub(super) struct RuntimeImagePin {
    state: Option<Arc<StdMutex<ImageCacheState>>>,
    commits: BTreeSet<String>,
}

impl Drop for RuntimeImagePin {
    fn drop(&mut self) {
        let Some(state) = self.state.take() else {
            return;
        };
        let mut guard = state.lock().expect("image cache state poisoned");
        for slug in &self.commits {
            if let Some(entry) = guard.commits.get_mut(slug) {
                entry.pins = entry.pins.saturating_sub(1);
            }
        }
    }
}

/// Authoritative in-memory reference table keyed by commit-store directory slug
/// (`<commit_store>/<slug>/overlaybd.commit`) and source config filename.
#[derive(Debug, Default)]
pub(super) struct ImageCacheState {
    pub(super) commits: HashMap<String, CommitEntry>,
    pub(super) configs: BTreeMap<String, ConfigEntry>,
}

impl ImageCacheState {
    pub(super) fn confirm_commits(&mut self, commits: &[(String, u64)]) {
        for (slug, size) in commits {
            if self.commits.get(slug).is_some_and(CommitEntry::is_deleting) {
                continue;
            }
            self.commits.entry(slug.clone()).or_default().size = Some(*size);
        }
    }

    pub(super) fn try_pin(
        state: &Arc<StdMutex<Self>>,
        slugs: &[String],
    ) -> std::result::Result<RuntimeImagePin, OwnedNotified> {
        if slugs.is_empty() {
            return Ok(RuntimeImagePin::default());
        }
        let mut guard = state.lock().expect("image cache state poisoned");
        for slug in slugs {
            if let Some(CommitState::Deleting(notify)) = guard.commits.get(slug).map(|e| &e.state) {
                return Err(Arc::clone(notify).notified_owned());
            }
        }
        let commits: BTreeSet<String> = slugs.iter().cloned().collect();
        for slug in &commits {
            guard.commits.entry(slug.clone()).or_default().pins += 1;
        }
        Ok(RuntimeImagePin {
            state: Some(Arc::clone(state)),
            commits,
        })
    }

    pub(super) async fn pin_waiting(
        state: &Arc<StdMutex<Self>>,
        slugs: &[String],
    ) -> RuntimeImagePin {
        loop {
            match Self::try_pin(state, slugs) {
                Ok(pin) => return pin,
                Err(waiter) => waiter.await,
            }
        }
    }

    pub(super) fn root_config(
        &mut self,
        filename: String,
        commits: Vec<(String, u64)>,
        metadata: ImageResolutionMetadata,
        last_used: u64,
        persisted_mtime: u64,
    ) -> Result<()> {
        if let Some((slug, _)) = commits
            .iter()
            .find(|(s, _)| self.commits.get(s).is_some_and(CommitEntry::is_deleting))
        {
            bail!("commit {slug} is being reclaimed by GC");
        }
        self.unroot_config(&filename);
        self.confirm_commits(&commits);
        for (slug, _) in &commits {
            self.commits
                .get_mut(slug)
                .expect("confirmed config commit must exist")
                .config_refs
                .insert(filename.clone());
        }
        self.configs.insert(
            filename,
            ConfigEntry {
                commits,
                metadata,
                last_used,
                persisted_mtime,
            },
        );
        Ok(())
    }

    pub(super) fn unroot_config(&mut self, filename: &str) {
        if let Some(removed) = self.configs.remove(filename) {
            for (slug, _) in &removed.commits {
                if let Some(entry) = self.commits.get_mut(slug) {
                    entry.config_refs.remove(filename);
                }
            }
        }
    }

    pub(super) fn lookup_config(
        &self,
        filename: &str,
    ) -> Option<(Vec<(String, u64)>, ImageResolutionMetadata)> {
        let entry = self.configs.get(filename)?;
        if entry
            .commits
            .iter()
            .any(|(slug, _)| self.commits.get(slug).is_none_or(CommitEntry::is_deleting))
        {
            return None;
        }
        Some((entry.commits.clone(), entry.metadata.clone()))
    }

    pub(super) fn touch_config(&mut self, filename: &str, now: u64, debounce_secs: u64) -> bool {
        let Some(entry) = self.configs.get_mut(filename) else {
            return false;
        };
        entry.last_used = now;
        if now.saturating_sub(entry.persisted_mtime) >= debounce_secs {
            entry.persisted_mtime = now;
            true
        } else {
            false
        }
    }

    pub(super) fn claim_deleting(&mut self, slug: &str) -> Option<Option<u64>> {
        let entry = self
            .commits
            .get_mut(slug)
            .filter(|e| !e.is_deleting() && e.config_refs.is_empty() && e.pins == 0)?;
        entry.state = CommitState::Deleting(Arc::new(Notify::new()));
        Some(entry.size)
    }

    pub(super) fn complete_delete(&mut self, slug: &str) {
        if let Some(CommitState::Deleting(notify)) = self.commits.remove(slug).map(|e| e.state) {
            notify.notify_waiters();
        }
    }

    pub(super) fn abort_delete(&mut self, slug: &str) {
        if let Some(entry) = self.commits.get_mut(slug) {
            if let CommitState::Deleting(notify) =
                std::mem::replace(&mut entry.state, CommitState::Available)
            {
                notify.notify_waiters();
            }
        }
    }
}
