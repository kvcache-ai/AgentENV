use std::collections::BTreeMap;

use super::graph::{HardCommitId, ImageCacheHoldOwner};

pub(crate) type ImageCacheLiveRuntimeRefs = BTreeMap<HardCommitId, Vec<ImageCacheHoldOwner>>;

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct ImageCacheGcReport {
    pub(crate) collected: usize,
    pub(crate) freed_bytes: u64,
    pub(crate) blocked: Vec<ImageCacheGcBlocked>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct ImageCacheGcBlocked {
    pub(crate) digest: HardCommitId,
    pub(crate) reason: ImageCacheGcBlockedReason,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum ImageCacheGcBlockedReason {
    RootedByConfig {
        configs: Vec<String>,
    },
    Held {
        owners: Vec<ImageCacheHoldOwner>,
    },
    LiveRuntime {
        owners: Vec<ImageCacheHoldOwner>,
    },
    /// Fail-closed: the candidate could not be verified safe to delete (missing
    /// or changed file, path outside the commit store, missing object record,
    /// failed stat, ...), so it is kept. The string carries the specific cause
    /// for logs; these causes are only ever surfaced as a blocked count.
    Unverifiable(String),
    /// Deletion was attempted but the file removal failed.
    DeleteFailed(String),
}
