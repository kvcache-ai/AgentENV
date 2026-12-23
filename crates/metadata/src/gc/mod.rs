mod sweep;
#[cfg(test)]
mod tests;

use std::collections::hash_map::RandomState;
use std::hash::BuildHasher;
use std::time::Duration;

use agentenv_domain::SnapshotId;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::db::{DatabasePool, DbConn};
use crate::MetaServer;

// Held between scheduled sweeps. Manual GC only competes for the per-sweep lock.
const SCHEDULER_LOCK_KEY: i64 = 0x6165_6e76_6763_0002;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct GcReport {
    pub reaped_snapshots: usize,
    pub reaped_heads: usize,
    pub deleted_layers: usize,
}

#[async_trait]
pub trait GcStorage: Send + Sync {
    async fn delete_snapshot(&self, id: &SnapshotId) -> anyhow::Result<()>;

    /// Delete a batch of layer digests, returning one result per input digest in order.
    async fn delete_layers(&self, digests: &[String]) -> Vec<anyhow::Result<()>>;
}

/// Worker-local keyset cursors preserved across sweeps so persistent head failures
/// cannot starve later healthy items while backoff pauses the stalled phase.
#[derive(Default, Clone, Debug, PartialEq, Eq)]
pub(crate) struct GcCursor {
    after_layer: Option<Uuid>,
    after_snapshot: Option<Uuid>,
    after_head: Option<(String, String, Uuid)>,
}

fn gc_jitter(interval: Duration) -> Duration {
    let cap_ms = (interval.as_millis() / 10).min(30_000) as u64;
    if cap_ms == 0 {
        return Duration::ZERO;
    }
    Duration::from_millis(RandomState::new().hash_one(std::process::id()) % cap_ms)
}

impl MetaServer {
    async fn wait_for_gc_turn(&self, interval: Duration, scheduler: &mut Option<DbConn>) {
        let postgres = matches!(self.database, DatabasePool::Postgres(_));
        loop {
            if postgres && scheduler.is_none() {
                match self.database.try_gc_scheduler(SCHEDULER_LOCK_KEY).await {
                    Ok(conn) => *scheduler = conn,
                    Err(error) => tracing::warn!(%error, "snapshot GC scheduler election failed"),
                }
            }
            // A new scheduler also waits a full interval before its first sweep.
            tokio::time::sleep(interval.saturating_add(gc_jitter(interval))).await;
            if !postgres || scheduler.is_some() {
                return;
            }
        }
    }

    /// Spawns a periodic background GC loop that exits cleanly once `stop` becomes `true`.
    pub fn spawn_background_gc(
        &self,
        interval: Duration,
        limit: u32,
        mut stop: tokio::sync::watch::Receiver<bool>,
    ) -> tokio::task::JoinHandle<()> {
        let server = self.clone();
        tracing::info!(
            interval_secs = interval.as_secs(),
            batch_limit = limit,
            "background snapshot GC enabled"
        );
        tokio::spawn(async move {
            let mut scheduler = None;
            loop {
                tokio::select! {
                    biased;
                    _ = stop.wait_for(|stopped| *stopped) => break,
                    _ = server.wait_for_gc_turn(interval, &mut scheduler) => {}
                }
                if *stop.borrow() {
                    break;
                }
                match server.collect_garbage_on(limit, scheduler.as_mut()).await {
                    Ok(report) if report != GcReport::default() => {
                        tracing::info!(
                            reaped_snapshots = report.reaped_snapshots,
                            reaped_heads = report.reaped_heads,
                            deleted_layers = report.deleted_layers,
                            "background snapshot GC completed sweep"
                        );
                    }
                    Ok(_) => {}
                    Err(error) => {
                        scheduler = None;
                        tracing::warn!(error = %error, "background snapshot GC sweep failed");
                    }
                }
            }
        })
    }
}
