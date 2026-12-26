//! Cached resolution of team API keys to the team they authenticate as.

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use agentenv_domain::{ApiKeyHash, ApiKeyIdentity};
use agentenv_metadata::{MetaClient, MetaResult};

/// Revoked keys, bans, and changes to a team's admin status take effect within this interval.
const POSITIVE_TTL: Duration = Duration::from_secs(60);
const NEGATIVE_TTL: Duration = Duration::from_secs(10);
/// `last_used_at` is written at most once per key per interval.
const TOUCH_INTERVAL: Duration = Duration::from_secs(60);
/// Bounds memory when clients present many unknown keys.
const MAX_ENTRIES: usize = 10_000;

struct CachedKey {
    identity: Option<ApiKeyIdentity>,
    fetched: Instant,
    touched: Option<Instant>,
}

impl CachedKey {
    fn is_fresh(&self, now: Instant) -> bool {
        let ttl = if self.identity.is_some() {
            POSITIVE_TTL
        } else {
            NEGATIVE_TTL
        };
        now.saturating_duration_since(self.fetched) < ttl
    }
}

pub(crate) struct TeamKeyResolver {
    meta: MetaClient,
    cache: Mutex<HashMap<ApiKeyHash, CachedKey>>,
}

impl TeamKeyResolver {
    pub(crate) fn new(meta: MetaClient) -> Self {
        Self {
            meta,
            cache: Mutex::new(HashMap::new()),
        }
    }

    /// Returns the team `raw_key` authenticates as, or `None` for an unknown key.
    pub(crate) async fn resolve(&self, raw_key: &str) -> MetaResult<Option<ApiKeyIdentity>> {
        self.resolve_at(raw_key, Instant::now()).await
    }

    async fn resolve_at(&self, raw_key: &str, now: Instant) -> MetaResult<Option<ApiKeyIdentity>> {
        let hash = ApiKeyHash::of(raw_key);
        let cached = self
            .cache
            .lock()
            .unwrap()
            .get(&hash)
            .filter(|entry| entry.is_fresh(now))
            .map(|entry| entry.identity.clone());
        let identity = match cached {
            Some(identity) => identity,
            None => {
                let identity = self.meta.resolve_api_key(hash.clone()).await?;
                let mut cache = self.cache.lock().unwrap();
                if cache.len() >= MAX_ENTRIES {
                    cache.retain(|_, entry| entry.is_fresh(now));
                    if cache.len() >= MAX_ENTRIES {
                        cache.clear();
                    }
                }
                let touched = cache.get(&hash).and_then(|entry| entry.touched);
                cache.insert(
                    hash.clone(),
                    CachedKey {
                        identity: identity.clone(),
                        fetched: now,
                        touched,
                    },
                );
                identity
            }
        };
        if let Some(identity) = &identity {
            self.touch(&hash, identity, now);
        }
        Ok(identity)
    }

    fn touch(&self, hash: &ApiKeyHash, identity: &ApiKeyIdentity, now: Instant) {
        {
            let mut cache = self.cache.lock().unwrap();
            let Some(entry) = cache.get_mut(hash) else {
                return;
            };
            if entry
                .touched
                .is_some_and(|touched| now.saturating_duration_since(touched) < TOUCH_INTERVAL)
            {
                return;
            }
            entry.touched = Some(now);
        }
        let meta = self.meta.clone();
        let key_id = identity.key_id;
        let used_at = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |elapsed| elapsed.as_millis() as i64);
        tokio::spawn(async move {
            if let Err(error) = meta.touch_api_key(key_id, used_at).await {
                tracing::debug!(%key_id, %error, "failed to record API key use");
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use agentenv_domain::{NewApiKey, TeamId, TeamSlug};
    use uuid::Uuid;

    use super::*;

    async fn issue_key(meta: &MetaClient, team: TeamId, raw: &str) -> anyhow::Result<NewApiKey> {
        let value = raw.strip_prefix("aenv_").unwrap();
        let key = NewApiKey {
            id: Uuid::now_v7(),
            team_id: team,
            name: "test".into(),
            hash: ApiKeyHash::of(raw),
            mask_prefix: value[..2].into(),
            mask_suffix: value[value.len() - 4..].into(),
            value_length: value.len() as u32,
        };
        meta.create_api_key(key.clone()).await?;
        Ok(key)
    }

    #[tokio::test]
    async fn caches_hits_and_misses_until_their_ttl() -> anyhow::Result<()> {
        let root = tempfile::tempdir()?;
        let (_server, meta) = crate::metadata::test_meta(root.path()).await;
        let team = meta
            .create_team(TeamSlug::parse("cache-team")?, "Cache".into())
            .await?;
        let raw = format!("aenv_{}", "a".repeat(40));
        let key = issue_key(&meta, team.id, &raw).await?;
        let resolver = TeamKeyResolver::new(meta.clone());
        let start = Instant::now();

        let identity = resolver.resolve_at(&raw, start).await?.unwrap();
        assert_eq!((identity.key_id, identity.team), (key.id, team.team_ref()));
        assert!(resolver.resolve_at("aenv_unknown", start).await?.is_none());

        // A revoked key keeps working from the cache until the positive TTL ends.
        assert!(meta.delete_api_key(team.id, key.id).await?);
        assert!(resolver
            .resolve_at(&raw, start + POSITIVE_TTL / 2)
            .await?
            .is_some());
        assert!(resolver
            .resolve_at(&raw, start + POSITIVE_TTL)
            .await?
            .is_none());

        // A key issued after a miss is found once the negative TTL ends.
        let late = format!("aenv_{}", "b".repeat(40));
        assert!(resolver.resolve_at(&late, start).await?.is_none());
        issue_key(&meta, team.id, &late).await?;
        assert!(resolver
            .resolve_at(&late, start + NEGATIVE_TTL / 2)
            .await?
            .is_none());
        assert!(resolver
            .resolve_at(&late, start + NEGATIVE_TTL)
            .await?
            .is_some());
        Ok(())
    }
}
