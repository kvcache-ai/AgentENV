use super::{SnapshotId, SnapshotSourceKind};

/// Descending keyset cursor (`created_at DESC, snapshot_id ASC`) for snapshot listing.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SnapshotListCursor {
    pub created_at_unix_ms: i64,
    pub snapshot_id: SnapshotId,
}

/// Snapshot record list filter.
///
/// When multiple fields are present they combine with AND semantics.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SnapshotListFilter {
    /// Match an exact snapshot alias (never falls back to snapshot ID lookup).
    #[serde(default)]
    pub alias: Option<String>,
    /// Restrict results to a single snapshot id or exact alias.
    pub snapshot_id_or_alias: Option<String>,
    /// Restrict results to snapshots captured from this source sandbox id.
    ///
    /// This only matches records whose source is [`SnapshotSourceKind::Sandbox`].
    pub source_sandbox_id: Option<String>,
    /// Restrict results to records with these source kinds.
    pub sources: Option<Vec<SnapshotSourceKind>>,
    /// Optional exclusive keyset cursor returning rows strictly after `(created_at DESC, snapshot_id ASC)`.
    #[serde(default)]
    pub cursor: Option<SnapshotListCursor>,
    /// Optional maximum number of rows returned.
    #[serde(default)]
    pub limit: Option<u32>,
}

impl SnapshotListFilter {
    pub fn templates() -> Self {
        Self {
            sources: Some(vec![SnapshotSourceKind::Template]),
            ..Self::default()
        }
    }

    pub fn sandbox_snapshots(
        source_sandbox_id: Option<String>,
        snapshot_id_or_alias: Option<String>,
    ) -> Self {
        Self {
            sources: Some(vec![SnapshotSourceKind::Sandbox]),
            source_sandbox_id,
            snapshot_id_or_alias,
            ..Self::default()
        }
    }
}
