use std::path::PathBuf;
use std::time::{Duration, SystemTime};

use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::{Mutex, OnceCell};
use tracing::{debug, warn};

use crate::local_store::{LocalKvStore, LocalStoreDurability};

const RECORD_VERSION: u32 = 1;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum RecordState {
    InProgress,
    Completed,
    Failed,
}

/// Durable record of one idempotent sandbox creation attempt, keyed by the
/// client's `Idempotency-Key` header value.
#[derive(Clone, Debug, Serialize, Deserialize)]
struct IdempotencyRecord {
    version: u32,
    state: RecordState,
    /// Fingerprint of the creation request the key was first used with.
    fingerprint: String,
    /// Set once the creation succeeded; the replay answer reuses this ID.
    sandbox_id: Option<String>,
    created_at: SystemTime,
    expires_at: SystemTime,
    /// Serialized `models::Sandbox` answer of the completed creation.
    response: Option<Value>,
}

/// Outcome of reserving an idempotency key for a sandbox creation.
#[derive(Debug)]
pub enum CreateReservation {
    /// The key was free (unused, expired, or its previous attempt failed) and
    /// is now reserved; the caller may proceed with the creation.
    Reserved,
    /// The same key and fingerprint completed earlier; the caller replays the
    /// stored answer instead of creating again.
    Completed { sandbox_id: String, response: Value },
    /// The same key and fingerprint are currently in flight; the caller
    /// answers 409 so the client retries or polls instead of duplicating.
    InProgress,
    /// The key was already used with different request parameters.
    FingerprintMismatch { sandbox_id: Option<String> },
}

/// File-backed store for sandbox-creation idempotency records.
///
/// Records survive an API-server restart so a client that retries after a
/// server crash still receives the original sandbox answer. Expired records
/// are purged lazily while a key is reserved.
pub struct IdempotencyRecordStore {
    root: PathBuf,
    ttl: Duration,
    durability: LocalStoreDurability,
    db: OnceCell<LocalKvStore>,
    /// Serializes every check-and-write of a record, so two concurrent
    /// requests with the same key cannot both observe an empty store.
    changes: Mutex<()>,
}

impl IdempotencyRecordStore {
    pub fn new(root: PathBuf, ttl: Duration) -> Self {
        Self {
            root,
            ttl,
            durability: LocalStoreDurability::Sync,
            db: OnceCell::new(),
            changes: Mutex::new(()),
        }
    }

    #[cfg(test)]
    pub(crate) fn with_durability(mut self, durability: LocalStoreDurability) -> Self {
        self.durability = durability;
        self
    }

    fn db_path(&self) -> PathBuf {
        self.root.join("records.db")
    }

    async fn db(&self) -> anyhow::Result<LocalKvStore> {
        self.db
            .get_or_try_init(|| async { LocalKvStore::open(self.db_path(), self.durability).await })
            .await
            .cloned()
    }

    /// Reserve `key` for a creation attempt whose request serializes to
    /// `fingerprint`. Returns what the caller should answer with.
    pub async fn reserve(
        &self,
        key: &str,
        fingerprint: &str,
        now: SystemTime,
    ) -> anyhow::Result<CreateReservation> {
        let _changes = self.changes.lock().await;
        let db = self.db().await?;
        self.purge_expired(&db, now).await?;

        let record = self.read_record(&db, key).await?;
        if let Some(record) = record.filter(|record| record.expires_at > now) {
            if record.fingerprint != fingerprint {
                return Ok(CreateReservation::FingerprintMismatch {
                    sandbox_id: record.sandbox_id,
                });
            }
            match record.state {
                RecordState::InProgress => return Ok(CreateReservation::InProgress),
                RecordState::Completed
                    if record.sandbox_id.is_some() && record.response.is_some() =>
                {
                    return Ok(CreateReservation::Completed {
                        sandbox_id: record.sandbox_id.expect("checked above"),
                        response: record.response.expect("checked above"),
                    });
                }
                // A completed record without its answer, or a failed attempt,
                // cannot be replayed; fall through and allow a retry.
                _ => {
                    debug!(key, "replacing unusable idempotency record with a retry");
                }
            }
        }

        let record = IdempotencyRecord {
            version: RECORD_VERSION,
            state: RecordState::InProgress,
            fingerprint: fingerprint.to_string(),
            sandbox_id: None,
            created_at: now,
            expires_at: now + self.ttl,
            response: None,
        };
        self.write_record(&db, key, &record).await?;
        Ok(CreateReservation::Reserved)
    }

    /// Mark the creation behind `key` as completed and store the answer that
    /// later requests with the same key replay.
    pub async fn complete(
        &self,
        key: &str,
        sandbox_id: &str,
        response: Value,
        now: SystemTime,
    ) -> anyhow::Result<()> {
        let _changes = self.changes.lock().await;
        let db = self.db().await?;
        let Some(mut record) = self.read_record(&db, key).await? else {
            warn!(key, "completed sandbox creation has no idempotency record");
            return Ok(());
        };
        record.state = RecordState::Completed;
        record.sandbox_id = Some(sandbox_id.to_string());
        record.response = Some(response);
        // The retention window restarts so the client has the full period to
        // replay the answer of the completed creation.
        record.expires_at = now + self.ttl;
        self.write_record(&db, key, &record).await
    }

    /// Mark the creation behind `key` as failed so a retry with the same key
    /// and fingerprint is allowed.
    pub async fn fail(&self, key: &str, now: SystemTime) -> anyhow::Result<()> {
        let _changes = self.changes.lock().await;
        let db = self.db().await?;
        let Some(mut record) = self.read_record(&db, key).await? else {
            return Ok(());
        };
        record.state = RecordState::Failed;
        record.response = None;
        record.expires_at = now + self.ttl;
        self.write_record(&db, key, &record).await
    }

    /// Read and decode the record for `key`. A corrupt record is dropped so
    /// the next reserve starts fresh instead of failing forever.
    async fn read_record(
        &self,
        db: &LocalKvStore,
        key: &str,
    ) -> anyhow::Result<Option<IdempotencyRecord>> {
        let Some(bytes) = db.get(key).await? else {
            return Ok(None);
        };
        match serde_json::from_slice::<IdempotencyRecord>(&bytes) {
            Ok(record) if record.version == RECORD_VERSION => Ok(Some(record)),
            Ok(record) => {
                warn!(
                    key,
                    version = record.version,
                    "unsupported idempotency record version"
                );
                db.delete(key).await?;
                Ok(None)
            }
            Err(error) => {
                warn!(key, %error, "discarding corrupt idempotency record");
                db.delete(key).await?;
                Ok(None)
            }
        }
    }

    async fn write_record(
        &self,
        db: &LocalKvStore,
        key: &str,
        record: &IdempotencyRecord,
    ) -> anyhow::Result<()> {
        let bytes = serde_json::to_vec(record)?;
        db.put(key, bytes).await
    }

    /// Remove records whose retention window has passed, plus any entry that
    /// cannot be decoded.
    async fn purge_expired(&self, db: &LocalKvStore, now: SystemTime) -> anyhow::Result<()> {
        let expired = db
            .entries()
            .await?
            .into_iter()
            .filter_map(
                |(key, bytes)| match serde_json::from_slice::<IdempotencyRecord>(&bytes) {
                    Ok(record) if record.expires_at > now => None,
                    Ok(_) => Some(String::from_utf8(key).ok()),
                    Err(error) => {
                        warn!(%error, "discarding corrupt idempotency record during purge");
                        Some(String::from_utf8(key).ok())
                    }
                },
            )
            .flatten()
            .collect::<Vec<_>>();
        for key in expired {
            debug!(%key, "purging expired idempotency record");
            db.delete(key).await?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::SandboxId;
    use serde_json::json;
    use tempfile::TempDir;

    fn test_store(root: &std::path::Path) -> IdempotencyRecordStore {
        IdempotencyRecordStore::new(root.to_path_buf(), Duration::from_secs(3600))
            .with_durability(LocalStoreDurability::Memory)
    }

    fn at(secs: u64) -> SystemTime {
        SystemTime::UNIX_EPOCH + Duration::from_secs(secs)
    }

    #[tokio::test]
    async fn reserve_replay_and_retry_follow_the_record_state() -> anyhow::Result<()> {
        let temp = TempDir::new()?;
        let store = test_store(temp.path());
        let now = at(1_800_000_000);

        assert!(matches!(
            store.reserve("key", "fp", now).await?,
            CreateReservation::Reserved
        ));
        // A concurrent request with the same key must not start a second
        // creation.
        assert!(matches!(
            store.reserve("key", "fp", now).await?,
            CreateReservation::InProgress
        ));
        // The same key with different parameters conflicts.
        assert!(matches!(
            store.reserve("key", "other", now).await?,
            CreateReservation::FingerprintMismatch { .. }
        ));

        let sandbox_id = SandboxId::new().to_string();
        store
            .complete("key", &sandbox_id, json!({"sandboxID": sandbox_id}), now)
            .await?;
        let CreateReservation::Completed {
            sandbox_id: replayed,
            response,
        } = store.reserve("key", "fp", now).await?
        else {
            panic!("completed record must replay");
        };
        assert_eq!(replayed, sandbox_id);
        assert_eq!(response, json!({"sandboxID": sandbox_id}));

        // A failed attempt allows a retry with the same key and fingerprint.
        store.fail("key", now).await?;
        assert!(matches!(
            store.reserve("key", "fp", now).await?,
            CreateReservation::Reserved
        ));
        Ok(())
    }

    #[tokio::test]
    async fn expired_records_are_purged_and_the_key_is_reusable() -> anyhow::Result<()> {
        let temp = TempDir::new()?;
        let now = at(1_800_000_000);

        {
            let store = test_store(temp.path());
            store.reserve("key", "fp", now).await?;
            // Far beyond the one-hour retention the record is gone and the key
            // is free again, even with the same fingerprint.
            let later = now + Duration::from_secs(7200);
            assert!(matches!(
                store.reserve("key", "fp", later).await?,
                CreateReservation::Reserved
            ));
        }
        // The purge above deleted the expired record from the shared store.
        let reopened = test_store(temp.path());
        reopened
            .reserve("key", "fp", now + Duration::from_secs(7200))
            .await?;
        let remaining = reopened.db().await?.entries().await?;
        assert_eq!(remaining.len(), 1);
        Ok(())
    }

    #[tokio::test]
    async fn records_survive_a_store_reopen() -> anyhow::Result<()> {
        let temp = TempDir::new()?;
        let now = at(1_800_000_000);
        let sandbox_id = SandboxId::new().to_string();
        {
            let store = test_store(temp.path());
            store.reserve("key", "fp", now).await?;
            store
                .complete("key", &sandbox_id, json!({"sandboxID": sandbox_id}), now)
                .await?;
        }
        let reopened = test_store(temp.path());
        let CreateReservation::Completed {
            sandbox_id: replayed,
            ..
        } = reopened.reserve("key", "fp", now).await?
        else {
            panic!("completed record must survive a reopen");
        };
        assert_eq!(replayed, sandbox_id);
        Ok(())
    }

    #[tokio::test]
    async fn completing_or_failing_an_unknown_key_is_not_an_error() -> anyhow::Result<()> {
        let temp = TempDir::new()?;
        let store = test_store(temp.path());
        let now = at(1_800_000_000);
        store
            .complete("missing", &SandboxId::new().to_string(), json!({}), now)
            .await?;
        store.fail("missing", now).await?;
        assert!(store.db().await?.entries().await?.is_empty());
        Ok(())
    }
}
