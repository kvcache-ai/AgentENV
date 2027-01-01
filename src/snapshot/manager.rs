use std::collections::HashSet;
use std::sync::Arc;

use agentenv_domain::{Scope, TeamId, TeamRef};
use agentenv_metadata::{MetaClient, SnapshotEntry};
use anyhow::Context;
use dashmap::DashMap;
use futures::{stream, StreamExt};
use tracing::warn;

use super::p2p::SnapshotP2pArtifact;
use super::regctl::Regctl;
use super::store;
use super::{now_unix_ms, RepositoryRuntimeResolver, SnapshotListFilter};
use crate::metadata::{NodePins, SnapshotPinner};
use crate::p2p::P2pTransport;
use crate::repository::{LayerUploads, Repository, RepositoryError, SnapshotFile};
use crate::snapshot::{
    LayerRef, SnapshotAlias, SnapshotConfig, SnapshotHandle, SnapshotId, SnapshotPlacement,
    SnapshotRecord, SnapshotRuntimeManifest, SnapshotSourceKind,
};

/// Concurrency limit for publishing snapshot artifacts to P2P after commit.
const SNAPSHOT_P2P_PUBLISH_CONCURRENCY: usize = 8;

fn managed_layer_uuids(layers: &[LayerRef]) -> HashSet<String> {
    layers
        .iter()
        .filter_map(|layer| match layer {
            LayerRef::Managed(managed) => managed.uuid.clone(),
            LayerRef::External(_) => None,
        })
        .collect()
}

/// Every layer digest the committed record references for one snapshot
/// subject (rootfs or one attached drive), managed and external alike.
fn committed_layer_digests(layers: &[LayerRef]) -> HashSet<String> {
    layers
        .iter()
        .map(|layer| match layer {
            LayerRef::Managed(managed) => managed.digest.clone(),
            LayerRef::External(external) => external.digest.clone(),
        })
        .collect()
}

#[derive(Clone)]
struct LocalSnapshot {
    handle: Arc<SnapshotHandle>,
    config: SnapshotConfig,
}

#[derive(Clone)]
/// Coordinates committed snapshot lifecycle operations over repository-backed state.
///
/// Durable reachability of committed snapshots is owned entirely by the
/// [`Repository`] (PosixFS `managed-layers/`, OSS object storage, or the
/// source registry). The node-local overlaybd layer cache (`image-cache/commits/`)
/// is reclaimable - committed snapshots never pin it - so this manager records no
/// local image ref pins.
pub struct SnapshotManager {
    meta: MetaClient,
    pins: Option<Arc<NodePins>>,
    repository: Arc<dyn Repository>,
    regctl: Regctl,
    runtime_resolver: Arc<RepositoryRuntimeResolver>,
    local_snapshots: Arc<DashMap<SnapshotId, LocalSnapshot>>,
    pub(super) node_id: String,
    p2p_transport: Option<Arc<dyn P2pTransport>>,
    mutation_locks: Arc<DashMap<SnapshotId, Arc<tokio::sync::Mutex<()>>>>,
}

struct SnapshotMutationGuard<'a> {
    locks: &'a DashMap<SnapshotId, Arc<tokio::sync::Mutex<()>>>,
    id: SnapshotId,
    lock: Option<Arc<tokio::sync::Mutex<()>>>,
    guard: Option<tokio::sync::OwnedMutexGuard<()>>,
}

impl Drop for SnapshotMutationGuard<'_> {
    fn drop(&mut self) {
        drop(self.guard.take());
        drop(self.lock.take());
        self.locks
            .remove_if(&self.id, |_, lock| Arc::strong_count(lock) == 1);
    }
}

impl SnapshotManager {
    /// Builds a Node manager with the configured artifact backend, SQL directory,
    /// and local `pins.db` ledger under `snapshot.local_root`.
    pub async fn with_metadata(
        config: &crate::cfg::AppConfig,
        node_id: String,
        meta: MetaClient,
        p2p_transport: Option<Arc<dyn P2pTransport>>,
    ) -> anyhow::Result<Self> {
        let (repository, runtime_resolver) =
            super::build_snapshot_storage_from_config(config, p2p_transport.clone())?;
        let pins = Arc::new(
            NodePins::open(meta.clone(), &config.snapshot.local_root, node_id.clone()).await?,
        );
        let mut manager = Self::from_parts(meta, repository, runtime_resolver, p2p_transport);
        manager.regctl = Regctl::new(config.resolved_regctl_binary());
        manager.pins = Some(pins);
        manager.node_id = node_id;
        Ok(manager)
    }

    /// Builds a manager from the given components.
    pub fn from_parts(
        meta: MetaClient,
        repository: Arc<dyn Repository>,
        runtime_resolver: Arc<RepositoryRuntimeResolver>,
        p2p_transport: Option<Arc<dyn P2pTransport>>,
    ) -> Self {
        Self {
            meta,
            pins: None,
            repository,
            regctl: Regctl::new("regctl"),
            runtime_resolver,
            local_snapshots: Arc::new(DashMap::new()),
            node_id: String::new(),
            p2p_transport,
            mutation_locks: Arc::new(DashMap::new()),
        }
    }

    /// Assigns a node identity to a manually constructed manager (e.g. in tests).
    pub fn with_node_id(mut self, node_id: impl Into<String>) -> Self {
        self.node_id = node_id.into();
        self
    }

    /// Returns the node identity associated with this manager.
    pub fn node_id(&self) -> &str {
        &self.node_id
    }

    /// Returns the underlying SQL metadata client.
    pub fn meta(&self) -> &MetaClient {
        &self.meta
    }

    /// Returns the shared snapshot GC pinner so sibling services (such as the
    /// Orchestrator) share the same node-local pin ledger.
    pub fn pinner(&self) -> Option<Arc<dyn SnapshotPinner>> {
        self.pins
            .as_ref()
            .map(|pins| Arc::clone(pins) as Arc<dyn SnapshotPinner>)
    }

    /// Returns the configured durable repository so sibling resource services
    /// can share the same PosixFS/OSS source of truth.
    pub fn repository(&self) -> Arc<dyn Repository> {
        Arc::clone(&self.repository)
    }

    pub fn release_orphan_pins(&self) {
        if let Some(pins) = &self.pins {
            pins.release_orphans();
        }
    }

    async fn lock_snapshot_mutation(&self, id: SnapshotId) -> SnapshotMutationGuard<'_> {
        let lock = Arc::clone(
            self.mutation_locks
                .entry(id.clone())
                .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
                .value(),
        );
        let mut lease = SnapshotMutationGuard {
            locks: &self.mutation_locks,
            id,
            lock: Some(Arc::clone(&lock)),
            guard: None,
        };
        // Construct the lease before waiting so cancellation also releases its key.
        lease.guard = Some(lock.lock_owned().await);
        lease
    }

    async fn resolve_snapshot_id(
        &self,
        scope: Scope,
        reference: &str,
    ) -> crate::repository::RepositoryResult<Option<SnapshotId>> {
        Ok(store::get_snapshot_metadata(&self.meta, scope, reference)
            .await?
            .map(|entry| entry.id))
    }

    /// Publishes into the repository and metadata directory, then performs
    /// best-effort P2P publication. A failed publish drops `recording`, whose
    /// recorder keeps its own capture lease.
    #[tracing::instrument(skip(self, alias, config, manifest, recording), fields(snapshot_id = %id))]
    pub async fn publish(
        &self,
        owner: TeamId,
        id: SnapshotId,
        alias: Option<SnapshotAlias>,
        config: SnapshotConfig,
        manifest: SnapshotRuntimeManifest,
        recording: Option<crate::snapshot::StartupRecording>,
    ) -> crate::repository::RepositoryResult<SnapshotRecord> {
        self.publish_with_promotion(owner, id, alias, config, manifest, recording, None)
            .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn publish_with_promotion(
        &self,
        owner: TeamId,
        id: SnapshotId,
        alias: Option<SnapshotAlias>,
        config: SnapshotConfig,
        manifest: SnapshotRuntimeManifest,
        recording: Option<crate::snapshot::StartupRecording>,
        promoting: Option<&SnapshotEntry>,
    ) -> crate::repository::RepositoryResult<SnapshotRecord> {
        let (record, local_layers) = super::publish_snapshot(
            &self.meta,
            self.repository.as_ref(),
            &self.regctl,
            owner,
            id,
            alias,
            config,
            manifest.clone(),
            recording,
            promoting,
        )
        .await?;
        self.publish_p2p_artifacts(&record, &local_layers, &manifest)
            .await;
        Ok(record)
    }

    /// Publication outlives caller cancellation so all readers retain their files.
    /// Local publication expects a fresh ID; API retries capture a new snapshot.
    #[tracing::instrument(skip(self, snapshot, alias, config), fields(snapshot_id = %snapshot.id()))]
    pub async fn publish_snapshot(
        &self,
        owner: TeamId,
        snapshot: Arc<SnapshotHandle>,
        placement: SnapshotPlacement,
        alias: Option<SnapshotAlias>,
        config: SnapshotConfig,
    ) -> crate::repository::RepositoryResult<SnapshotRecord> {
        let manager = self.clone();
        tokio::spawn(async move {
            if placement == SnapshotPlacement::Local {
                return manager.publish_local(owner, snapshot, alias, config).await;
            }
            let recording = snapshot.take_startup_recording();
            manager
                .publish(
                    owner,
                    snapshot.id().clone(),
                    alias,
                    config,
                    snapshot.runtime_manifest().clone(),
                    recording,
                )
                .await
        })
        .await
        .map_err(|error| RepositoryError::backend("finish snapshot publication", error))?
    }

    async fn publish_local(
        &self,
        owner: TeamId,
        snapshot: Arc<SnapshotHandle>,
        alias: Option<SnapshotAlias>,
        config: SnapshotConfig,
    ) -> crate::repository::RepositoryResult<SnapshotRecord> {
        if self.node_id.is_empty() {
            return Err(RepositoryError::Unsupported {
                feature: "Local publication without a node identity".to_string(),
            });
        }
        let id = snapshot.id().clone();
        let mut record = SnapshotRecord::new(
            id.clone(),
            SnapshotPlacement::Local,
            alias,
            config.clone(),
            None,
            now_unix_ms(),
        );
        record.owner_node_id = Some(self.node_id.clone());
        record
            .validate()
            .map_err(|reason| RepositoryError::InvalidRequest { reason })?;
        let _mutation_guard = self.lock_snapshot_mutation(id.clone()).await;
        match self.local_snapshots.entry(id.clone()) {
            dashmap::mapref::entry::Entry::Vacant(entry) => {
                entry.insert(LocalSnapshot {
                    handle: Arc::clone(&snapshot),
                    config,
                });
            }
            dashmap::mapref::entry::Entry::Occupied(_) => {
                return Err(RepositoryError::InvalidRequest {
                    reason: format!("snapshot {id} is already registered"),
                })
            }
        }
        match store::commit_local(&self.meta, owner, record).await {
            Ok(record) => Ok(record),
            Err(error) => {
                // A failed response may follow a successful catalog write.
                if matches!(
                    store::get_snapshot_metadata_by_id(&self.meta, &id.to_string()).await,
                    Ok(None)
                ) {
                    self.local_snapshots.remove(&id);
                }
                Err(error)
            }
        }
    }

    /// Promotes one reusable Local snapshot to Distributed without recapture.
    ///
    /// The lookup is always resolved by the canonical repository. A missing or
    /// foreign-owner Local snapshot is never substituted from node-local state.
    pub async fn promote(
        &self,
        scope: Scope,
        id_or_alias: &str,
    ) -> crate::repository::RepositoryResult<Option<SnapshotEntry>> {
        let Some(snapshot_id) = self.resolve_snapshot_id(scope, id_or_alias).await? else {
            return Ok(None);
        };
        let manager = self.clone();
        tokio::spawn(async move { manager.promote_inner(snapshot_id).await })
            .await
            .map_err(|error| RepositoryError::backend("finish snapshot promotion", error))?
    }

    async fn promote_inner(
        &self,
        snapshot_id: SnapshotId,
    ) -> crate::repository::RepositoryResult<Option<SnapshotEntry>> {
        let _mutation_guard = self.lock_snapshot_mutation(snapshot_id.clone()).await;
        let Some(entry) = store::get_snapshot_metadata_by_id(&self.meta, &snapshot_id.to_string())
            .await?
            .filter(|entry| entry.id == snapshot_id)
        else {
            return Ok(None);
        };
        if entry.source_kind != SnapshotSourceKind::Sandbox {
            return Ok(None);
        }
        if entry.placement == Some(SnapshotPlacement::Distributed) {
            self.local_snapshots.remove(&entry.id);
            return Ok(Some(entry));
        }
        let local = self.acquire_local_snapshot(&entry)?;
        // Publish from the leased immutable manifest. The repository prepares
        // dense output without rewriting files used by existing Local readers.
        let recording = local.handle.take_startup_recording();
        let promoted = self
            .publish_with_promotion(
                entry.team.id,
                local.handle.id().clone(),
                entry.alias.clone(),
                local.config,
                local.handle.runtime_manifest().clone(),
                recording,
                Some(&entry),
            )
            .await
            .map_err(|error| match error {
                error @ (RepositoryError::ArtifactNotFound { .. }
                | RepositoryError::ManagedLayerNotFound { .. }) => RepositoryError::Unavailable {
                    reason: format!(
                        "publish Distributed closure for snapshot '{}': {error}",
                        entry.id
                    ),
                },
                error => error,
            })?;

        self.local_snapshots.remove(&entry.id);
        Ok(Some(SnapshotEntry::from_record(&promoted, entry.team)))
    }

    fn require_local_owner(
        &self,
        entry: &SnapshotEntry,
    ) -> crate::repository::RepositoryResult<()> {
        match entry.owner_node_id.as_deref() {
            Some(owner) if owner == self.node_id => Ok(()),
            Some(owner) => Err(RepositoryError::Unavailable {
                reason: format!(
                    "Local snapshot '{}' belongs to node '{owner}', not '{}'",
                    entry.id, self.node_id
                ),
            }),
            None => Err(RepositoryError::Unavailable {
                reason: format!("Local snapshot '{}' has no owner metadata", entry.id),
            }),
        }
    }

    fn acquire_local_snapshot(
        &self,
        canonical: &SnapshotEntry,
    ) -> crate::repository::RepositoryResult<LocalSnapshot> {
        self.require_local_owner(canonical)?;
        self.local_snapshots
            .get(&canonical.id)
            .map(|entry| entry.value().clone())
            .ok_or_else(|| RepositoryError::Unavailable {
                reason: format!(
                    "Local snapshot '{}' is unavailable on this owner",
                    canonical.id
                ),
            })
    }

    /// Best effort attempt to publish snapshot artifacts to P2P.
    #[tracing::instrument(skip(self, record, local_layers, manifest), fields(snapshot_id = %record.id))]
    async fn publish_p2p_artifacts(
        &self,
        record: &SnapshotRecord,
        local_layers: &LayerUploads,
        manifest: &SnapshotRuntimeManifest,
    ) {
        let Some(transport) = self.p2p_transport.as_ref() else {
            return;
        };
        let snapshot_id = &record.id;
        let Some(committed) = record.manifest.as_ref() else {
            return;
        };

        // Prepare the VM state.
        let mut artifacts = vec![SnapshotP2pArtifact::fixed(
            snapshot_id,
            SnapshotFile::VmState.name(),
            manifest.vm_state_path.clone(),
        )];

        // Uploaded descriptors describe the committed bytes, including compressed
        // and dense-exported layers. Keep their files alive until P2P copies finish.
        artifacts.extend(local_layers.prepared.iter().map(|layer| {
            SnapshotP2pArtifact::content_addressed_overlaybd_layer(
                layer.path(),
                layer.digest(),
                layer.size(),
            )
        }));

        // Collect any overlaybd layers referenced by this snapshot's runtime images.
        let rootfs_uuids = managed_layer_uuids(&committed.rootfs_layers);
        let rootfs_digests = committed_layer_digests(&committed.rootfs_layers);
        artifacts.extend(
            SnapshotP2pArtifact::local_overlaybd_layers(
                &manifest.rootfs.layers,
                &rootfs_digests,
                &rootfs_uuids,
            )
            .await,
        );
        let memory_uuids: HashSet<String> = committed
            .memory_layers
            .iter()
            .filter_map(|layer| layer.uuid.clone())
            .collect();
        let memory_digests: HashSet<String> = committed
            .memory_layers
            .iter()
            .map(|layer| layer.digest.clone())
            .collect();
        artifacts.extend(
            SnapshotP2pArtifact::local_overlaybd_layers(
                &manifest.memory.layers,
                &memory_digests,
                &memory_uuids,
            )
            .await,
        );
        for drive in &manifest.attached_drives {
            let (drive_digests, drive_uuids) = committed
                .attached_drives
                .iter()
                .find_map(|committed_drive| match committed_drive {
                    crate::snapshot::CommittedAttachedDrive::Overlaybd {
                        drive_id, layers, ..
                    } if drive_id == &drive.drive_id => {
                        Some((committed_layer_digests(layers), managed_layer_uuids(layers)))
                    }
                    _ => None,
                })
                .unwrap_or_default();
            artifacts.extend(
                SnapshotP2pArtifact::local_overlaybd_layers(
                    &drive.layers,
                    &drive_digests,
                    &drive_uuids,
                )
                .await,
            );
        }

        // An unchanged local layer may appear in both the uploads and image config.
        // A cached export verifies the repository object, not the retained file.
        let reused: HashSet<_> = local_layers.reused_paths().collect();
        let mut keys = HashSet::new();
        artifacts.retain(|artifact| {
            !reused.contains(artifact.source.as_path()) && keys.insert(artifact.key.clone())
        });

        // Publish all artifacts concurrently, but don't fail if any individual artifact fails to publish.
        stream::iter(artifacts)
            .for_each_concurrent(SNAPSHOT_P2P_PUBLISH_CONCURRENCY, |artifact| async move {
                if let Err(error) = artifact.publish(transport).await {
                    warn!(
                        key = %artifact.key,
                        source = %artifact.source.display(),
                        error = %error,
                        "failed to publish snapshot artifact to P2P"
                    );
                }
            })
            .await;
    }

    /// Loads a committed snapshot record by id or alias.
    pub async fn get(
        &self,
        scope: Scope,
        id_or_alias: impl AsRef<str>,
    ) -> anyhow::Result<Option<SnapshotRecord>> {
        store::get_snapshot(
            &self.meta,
            self.repository.as_ref(),
            scope,
            id_or_alias.as_ref(),
        )
        .await
        .with_context(|| {
            format!(
                "load committed snapshot '{}' through repository",
                id_or_alias.as_ref()
            )
        })
    }

    /// Lists snapshot records that match the given filter.
    pub async fn list(
        &self,
        scope: Scope,
        filter: SnapshotListFilter,
    ) -> anyhow::Result<Vec<SnapshotRecord>> {
        store::list_snapshots(&self.meta, self.repository.as_ref(), scope, filter)
            .await
            .context("list committed snapshots through repository")
    }

    pub(crate) async fn assemble_entries(
        &self,
        entries: Vec<SnapshotEntry>,
    ) -> anyhow::Result<Vec<SnapshotRecord>> {
        store::assemble_records(self.repository.as_ref(), entries)
            .await
            .context("load committed snapshots through repository")
    }

    pub(crate) async fn list_metadata(
        &self,
        scope: Scope,
        filter: SnapshotListFilter,
    ) -> anyhow::Result<Vec<SnapshotEntry>> {
        store::list_snapshot_metadata(&self.meta, scope, filter)
            .await
            .context("list snapshot directory")
    }

    pub(crate) async fn get_metadata(
        &self,
        scope: Scope,
        reference: &str,
    ) -> anyhow::Result<Option<SnapshotEntry>> {
        store::get_snapshot_metadata(&self.meta, scope, reference)
            .await
            .context("look up snapshot placement")
    }

    /// Looks up an internal template by ID or alias. Internal templates are
    /// server-owned and never resolve through [`Self::get_metadata`].
    pub(crate) async fn get_internal_metadata(
        &self,
        reference: &str,
    ) -> anyhow::Result<Option<SnapshotEntry>> {
        store::get_internal_snapshot_metadata(&self.meta, reference)
            .await
            .context("look up internal template")
    }

    /// Deletes a snapshot by id or alias.
    ///
    /// Returns `Ok(())` on success. The operation is idempotent:
    /// if the snapshot does not exist, it is still considered success.
    pub async fn delete(&self, scope: Scope, id_or_alias: impl AsRef<str>) -> anyhow::Result<()> {
        let Some(id) = self
            .resolve_snapshot_id(scope, id_or_alias.as_ref())
            .await?
        else {
            return Ok(());
        };
        self.delete_id(scope, id).await
    }

    /// Retires `id` if `scope` owns it; another team's snapshot is left untouched.
    pub(crate) async fn delete_id(&self, scope: Scope, id: SnapshotId) -> anyhow::Result<()> {
        let manager = self.clone();
        tokio::spawn(async move {
            let _mutation_guard = manager.lock_snapshot_mutation(id.clone()).await;
            manager
                .meta
                .retire_snapshot(scope, id.clone())
                .await
                .map_err(crate::metadata::map_meta_error)?;
            manager.local_snapshots.remove(&id);
            Ok(())
        })
        .await
        .context("finish snapshot deletion")?
    }

    /// Resolves an alias to its committed snapshot.
    pub async fn resolve_committed_alias(
        &self,
        scope: Scope,
        alias: &str,
    ) -> anyhow::Result<Option<SnapshotEntry>> {
        SnapshotAlias::parse(alias).map_err(|error| RepositoryError::InvalidRequest {
            reason: error.to_string(),
        })?;
        store::list_snapshot_metadata(
            &self.meta,
            scope,
            SnapshotListFilter {
                alias: Some(alias.to_owned()),
                limit: Some(1),
                ..SnapshotListFilter::default()
            },
        )
        .await
        .map(|entries| entries.into_iter().next())
        .with_context(|| format!("resolve committed snapshot alias '{alias}' through repository"))
    }

    /// Resolves a committed snapshot into node-local runnable artifact paths.
    pub async fn resolve_runnable(
        &self,
        snapshot: SnapshotRecord,
    ) -> anyhow::Result<SnapshotRecord<Arc<SnapshotHandle>>> {
        struct SnapshotPinGuard {
            pins: Option<Arc<NodePins>>,
            id: SnapshotId,
        }

        impl Drop for SnapshotPinGuard {
            fn drop(&mut self) {
                if let Some(pins) = self.pins.take() {
                    pins.unpin_snapshot(&self.id);
                }
            }
        }

        let result = match snapshot.snapshot_type {
            SnapshotPlacement::Distributed => {
                let mut pin_guard = match &self.pins {
                    Some(pins) => {
                        pins.pin_snapshot(&snapshot.id)
                            .await
                            .context("pin committed snapshot before resolving runtime paths")?;
                        Some(SnapshotPinGuard {
                            pins: Some(Arc::clone(pins)),
                            id: snapshot.id.clone(),
                        })
                    }
                    None => None,
                };
                let id = snapshot.id.clone();
                match self.runtime_resolver.resolve(&snapshot).await {
                    Ok(handle) => {
                        let handle = match pin_guard.as_mut().and_then(|guard| guard.pins.take()) {
                            Some(pinner) => handle.with_unpin(pinner, id),
                            None => handle,
                        };
                        Ok(snapshot.with_manifest(handle))
                    }
                    Err(error) => Err(anyhow::Error::new(error)),
                }
            }
            SnapshotPlacement::Local => {
                let entry = SnapshotEntry::from_record(&snapshot, TeamRef::default_team());
                self.acquire_local_snapshot(&entry)
                    .map(|local| snapshot.with_manifest(local.handle))
                    .map_err(anyhow::Error::new)
            }
        };
        result.context("resolve committed snapshot into runnable runtime paths")
    }

    /// Loads a committed snapshot (Local on its owner or Distributed) and resolves it into runnable state.
    #[tracing::instrument(
        skip(self, id_or_alias),
        fields(snapshot_ref = %id_or_alias.as_ref())
    )]
    pub async fn load_runnable(
        &self,
        scope: Scope,
        id_or_alias: impl AsRef<str>,
    ) -> anyhow::Result<Option<SnapshotRecord<Arc<SnapshotHandle>>>> {
        self.load_runnable_with_policy(scope, id_or_alias.as_ref(), true)
            .await
    }

    /// Loads a committed Distributed snapshot and resolves it into runnable state.
    /// Rejects Local snapshots so callers that require promotion fail consistently.
    #[tracing::instrument(
        skip(self, id_or_alias),
        fields(snapshot_ref = %id_or_alias.as_ref())
    )]
    pub async fn load_runnable_distributed(
        &self,
        scope: Scope,
        id_or_alias: impl AsRef<str>,
    ) -> anyhow::Result<Option<SnapshotRecord<Arc<SnapshotHandle>>>> {
        self.load_runnable_with_policy(scope, id_or_alias.as_ref(), false)
            .await
    }

    async fn load_runnable_with_policy(
        &self,
        scope: Scope,
        id_or_alias: &str,
        allow_local: bool,
    ) -> anyhow::Result<Option<SnapshotRecord<Arc<SnapshotHandle>>>> {
        let Some(entry) = self.get_metadata(scope, id_or_alias).await? else {
            return Ok(None);
        };
        self.load_runnable_entry(entry, id_or_alias, allow_local)
            .await
    }

    /// Loads an internal template, which only the server launches, by ID or alias.
    pub(crate) async fn load_runnable_internal(
        &self,
        id_or_alias: &str,
    ) -> anyhow::Result<Option<SnapshotRecord<Arc<SnapshotHandle>>>> {
        let Some(entry) = self.get_internal_metadata(id_or_alias).await? else {
            return Ok(None);
        };
        self.load_runnable_entry(entry, id_or_alias, false).await
    }

    async fn load_runnable_entry(
        &self,
        entry: SnapshotEntry,
        id_or_alias: &str,
        allow_local: bool,
    ) -> anyhow::Result<Option<SnapshotRecord<Arc<SnapshotHandle>>>> {
        match entry.placement {
            Some(SnapshotPlacement::Local) if !allow_local => {
                Err(anyhow::Error::new(RepositoryError::InvalidRequest {
                    reason:
                        "Local snapshots must be promoted to Distributed before starting a sandbox"
                            .to_string(),
                }))
            }
            Some(SnapshotPlacement::Local) => {
                let local = self
                    .acquire_local_snapshot(&entry)
                    .context("resolve Local snapshot on owner node")?;
                let record = entry
                    .into_record(local.config, None)
                    .map_err(crate::metadata::map_meta_error)
                    .context("assemble Local runnable snapshot")?;
                Ok(Some(record.with_manifest(local.handle)))
            }
            Some(SnapshotPlacement::Distributed) => {
                let record = store::assemble_record(self.repository.as_ref(), entry)
                    .await
                    .with_context(|| {
                        format!("load committed snapshot '{id_or_alias}' through repository")
                    })?;
                self.resolve_runnable(record).await.map(Some)
            }
            None => Ok(None),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::overlaybd::layer_key_from_digest;
    use crate::p2p::mock::MockTransport;
    use crate::repository::{BlobKey, SnapshotFile};
    use crate::snapshot::mock::{
        test_metadata, test_posix_storage, test_snapshot_manager, write_mock_built_artifacts,
    };
    use crate::snapshot::p2p::fixed_artifact_key;
    use crate::snapshot::{SnapshotAlias, SnapshotConfig, SnapshotId, SnapshotSource};
    use agentenv_metadata::{transport, MetaServer};
    use std::path::Path;
    use tempfile::TempDir;

    async fn test_manager(root: &Path) -> (MetaServer, SnapshotManager) {
        test_snapshot_manager(root).await
    }

    async fn local_manager(root: &Path) -> (MetaServer, SnapshotManager) {
        let (server, mut manager) = test_manager(root).await;
        manager.node_id = "node-a".to_string();
        (server, manager)
    }

    fn local_capture(root: &Path) -> (SnapshotConfig, Arc<SnapshotHandle>) {
        let config = SnapshotConfig {
            source: SnapshotSource::Sandbox {
                source_sandbox_id: "sandbox-source".to_string(),
                source_sandbox_metadata: None,
            },
            ..SnapshotConfig::mock()
        };
        let capture_dir = tempfile::Builder::new()
            .prefix(root.file_name().unwrap().to_str().unwrap())
            .rand_bytes(0)
            .tempdir_in(root.parent().unwrap())
            .unwrap();
        let manifest = write_mock_built_artifacts(capture_dir.path()).unwrap().2;
        let capture = Arc::new(SnapshotHandle::new(
            SnapshotId::generate(),
            manifest,
            capture_dir,
        ));
        (config, capture)
    }

    struct DeferredPublicationRepository {
        inner: Arc<dyn Repository>,
        entered: Arc<tokio::sync::Notify>,
        release: Arc<tokio::sync::Notify>,
    }

    #[async_trait::async_trait]
    impl Repository for DeferredPublicationRepository {
        fn publish_policy(&self) -> crate::repository::PublishPolicy {
            self.inner.publish_policy()
        }
        async fn put_blob(
            &self,
            key: &crate::repository::BlobKey,
            body: crate::repository::BlobBody<'_>,
        ) -> crate::repository::RepositoryResult<()> {
            if matches!(key, BlobKey::Snapshot(_, SnapshotFile::Record)) {
                self.entered.notify_one();
                self.release.notified().await;
            }
            self.inner.put_blob(key, body).await
        }
        async fn read_blob(
            &self,
            key: &crate::repository::BlobKey,
        ) -> crate::repository::RepositoryResult<Vec<u8>> {
            self.inner.read_blob(key).await
        }
        fn locate_blob(
            &self,
            key: &crate::repository::BlobKey,
        ) -> crate::repository::RepositoryResult<crate::repository::BlobLocation> {
            self.inner.locate_blob(key)
        }
        async fn has_blob(
            &self,
            key: &crate::repository::BlobKey,
        ) -> crate::repository::RepositoryResult<bool> {
            self.inner.has_blob(key).await
        }
        async fn fetch_blob(
            &self,
            key: &crate::repository::BlobKey,
            to: &Path,
        ) -> crate::repository::RepositoryResult<u64> {
            self.inner.fetch_blob(key, to).await
        }
        async fn delete_snapshot_blobs(
            &self,
            id: &SnapshotId,
        ) -> crate::repository::RepositoryResult<()> {
            self.inner.delete_snapshot_blobs(id).await
        }
    }

    #[tokio::test]
    async fn distributed_publish_keeps_capture_paths_private() -> anyhow::Result<()> {
        let root = TempDir::new()?;
        let (server, mut manager) = test_manager(root.path()).await;
        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        manager.repository = Arc::new(DeferredPublicationRepository {
            inner: Arc::clone(&manager.repository),
            entered: Arc::clone(&entered),
            release: Arc::clone(&release),
        });
        let capture_root = root.path().join("private-capture");
        let (config, capture) = local_capture(&capture_root);
        let handle = Arc::downgrade(&capture);
        let publish = manager.publish_snapshot(
            agentenv_domain::DEFAULT_TEAM_ID,
            capture,
            SnapshotPlacement::Distributed,
            None,
            config,
        );
        tokio::pin!(publish);
        tokio::select! {
            result = &mut publish => panic!("publication ended before writing the record: {result:?}"),
            _ = entered.notified() => {}
        }
        assert!(handle.upgrade().is_some(), "capture dropped before commit");
        release.notify_one();
        let record = publish.await?;
        assert!(handle.upgrade().is_none(), "capture retained after commit");
        let bytes = manager
            .repository
            .read_blob(&BlobKey::Snapshot(record.id, SnapshotFile::Record))
            .await?;
        assert!(!std::str::from_utf8(&bytes)?.contains(capture_root.to_str().unwrap()));
        server.close().await;
        Ok(())
    }

    #[tokio::test]
    async fn cancelled_local_publication_keeps_its_capture_until_catalog_commit_finishes(
    ) -> anyhow::Result<()> {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::{TcpListener, TcpStream};

        let root = TempDir::new()?;
        let (server, base_manager) = local_manager(root.path()).await;
        let server_listener = TcpListener::bind("127.0.0.1:0").await?;
        let server_addr = server_listener.local_addr()?;
        let (stop_server, stopped) = tokio::sync::oneshot::channel();
        let serving = tokio::spawn(transport::serve_tcp(
            server_listener,
            server.clone(),
            "metadata-test-token",
            async move {
                let _ = stopped.await;
                Ok(())
            },
        ));

        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let proxy_listener = TcpListener::bind("127.0.0.1:0").await?;
        let proxy_addr = proxy_listener.local_addr()?;
        let proxy_entered = Arc::clone(&entered);
        let proxy_release = Arc::clone(&release);
        let proxy_task = tokio::spawn(async move {
            while let Ok((client_stream, _)) = proxy_listener.accept().await {
                let Ok(server_stream) = TcpStream::connect(server_addr).await else {
                    break;
                };
                let entered = Arc::clone(&proxy_entered);
                let release = Arc::clone(&proxy_release);
                tokio::spawn(async move {
                    let (mut c_read, mut c_write) = client_stream.into_split();
                    let (mut s_read, mut s_write) = server_stream.into_split();
                    let to_server = async {
                        let mut buf = vec![0_u8; 64 * 1024];
                        loop {
                            let n = c_read.read(&mut buf).await?;
                            if n == 0 {
                                return Ok::<_, std::io::Error>(());
                            }
                            if String::from_utf8_lossy(&buf[..n])
                                .contains("/rpc/v1/register_snapshot")
                            {
                                entered.notify_one();
                                release.notified().await;
                            }
                            s_write.write_all(&buf[..n]).await?;
                            s_write.flush().await?;
                        }
                    };
                    let to_client = tokio::io::copy(&mut s_read, &mut c_write);
                    let _ = tokio::select! {
                        res = to_server => res.map(|()| 0),
                        res = to_client => res,
                    };
                });
            }
        });

        let manager = SnapshotManager::from_parts(
            transport::connect(&proxy_addr.to_string(), "metadata-test-token").await?,
            base_manager.repository(),
            Arc::clone(&base_manager.runtime_resolver),
            None,
        )
        .with_node_id("node-a");

        let capture_root = root.path().join("capture");
        let (config, capture) = local_capture(&capture_root);
        let id = capture.id().clone();
        let publishing = manager.clone();
        let caller = tokio::spawn(async move {
            publishing
                .publish_snapshot(
                    agentenv_domain::DEFAULT_TEAM_ID,
                    capture,
                    SnapshotPlacement::Local,
                    None,
                    config,
                )
                .await
        });
        entered.notified().await;
        assert!(server.get_snapshot_by_id(&id.to_string()).await?.is_none());
        caller.abort();
        assert!(caller.await.unwrap_err().is_cancelled());
        assert!(capture_root.exists());

        release.notify_one();
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                if server
                    .get_snapshot_by_id(&id.to_string())
                    .await
                    .unwrap()
                    .is_some()
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await?;
        assert!(!root
            .path()
            .join("repository/snapshots")
            .join(id.to_string())
            .exists());
        let runnable = manager
            .load_runnable(Scope::DEFAULT_TEAM, id.to_string())
            .await?
            .unwrap();
        assert!(runnable
            .manifest
            .runtime_manifest()
            .vm_state_path
            .starts_with(&capture_root));
        manager.delete(Scope::DEFAULT_TEAM, id.to_string()).await?;
        assert!(capture_root.exists());
        drop(runnable);
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while capture_root.exists() {
                tokio::task::yield_now().await;
            }
        })
        .await?;
        proxy_task.abort();
        let _ = stop_server.send(());
        serving.await??;
        server.close().await;
        Ok(())
    }

    async fn seed_built_snapshot(manager: &SnapshotManager, snapshot_id: SnapshotId, alias: &str) {
        let workspace = TempDir::new().expect("tempdir should exist");
        let (_, _, manifest) =
            write_mock_built_artifacts(workspace.path()).expect("mock artifacts should write");
        manager
            .publish(
                agentenv_domain::DEFAULT_TEAM_ID,
                snapshot_id,
                Some(SnapshotAlias::parse(alias).expect("alias should parse")),
                SnapshotConfig::mock(),
                manifest,
                None,
            )
            .await
            .expect("seed publish should work");
    }

    struct LeaseProbe(Arc<std::sync::atomic::AtomicBool>);

    impl Drop for LeaseProbe {
        fn drop(&mut self) {
            self.0.store(true, std::sync::atomic::Ordering::SeqCst);
        }
    }

    /// A recording whose recorder holds a capture lease until `release` fires.
    fn pending_recording() -> (
        crate::snapshot::StartupRecording,
        tokio::sync::oneshot::Sender<()>,
        Arc<std::sync::atomic::AtomicBool>,
    ) {
        let dropped = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let (release, wait) = tokio::sync::oneshot::channel::<()>();
        let recording = crate::snapshot::StartupRecording::spawn_with_capture_lease(
            async move {
                let _ = wait.await;
                None
            },
            Arc::new(LeaseProbe(Arc::clone(&dropped))),
        );
        (recording, release, dropped)
    }

    async fn wait_for_lease_release(dropped: &std::sync::atomic::AtomicBool) {
        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            while !dropped.load(std::sync::atomic::Ordering::SeqCst) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("recorder release");
    }

    #[tokio::test]
    async fn failed_publish_keeps_capture_lease_until_pending_recorder_finishes() {
        let tempdir = TempDir::new().unwrap();
        let (server, manager) = test_manager(tempdir.path()).await;
        let (_, _, mut manifest) = write_mock_built_artifacts(tempdir.path()).unwrap();
        manifest.vm_state_path = tempdir.path().join("missing-vm-state");
        let (recording, release, dropped) = pending_recording();
        assert!(manager
            .publish(
                agentenv_domain::DEFAULT_TEAM_ID,
                SnapshotId::generate(),
                None,
                SnapshotConfig::mock(),
                manifest,
                Some(recording),
            )
            .await
            .is_err());
        assert!(!dropped.load(std::sync::atomic::Ordering::SeqCst));
        release.send(()).unwrap();
        wait_for_lease_release(&dropped).await;
        server.close().await;
    }

    #[tokio::test]
    async fn cancelled_publish_keeps_capture_lease_until_pending_recorder_finishes() {
        let tempdir = TempDir::new().unwrap();
        let (server, manager) = test_manager(tempdir.path()).await;
        let (_, _, manifest) = write_mock_built_artifacts(tempdir.path()).unwrap();
        let (recording, release, dropped) = pending_recording();
        let publish = manager.publish(
            agentenv_domain::DEFAULT_TEAM_ID,
            SnapshotId::generate(),
            None,
            SnapshotConfig::mock(),
            manifest,
            Some(recording),
        );
        // Cancel before the first poll; the recorder is already detached.
        drop(publish);
        assert!(!dropped.load(std::sync::atomic::Ordering::SeqCst));
        release.send(()).unwrap();
        wait_for_lease_release(&dropped).await;
        server.close().await;
    }

    #[tokio::test]
    async fn resolved_posix_snapshot_keeps_vm_state_after_repository_deletion() -> anyhow::Result<()>
    {
        let root = TempDir::new()?;
        let (server, manager) = test_manager(root.path()).await;
        let id = SnapshotId::generate();
        seed_built_snapshot(&manager, id.clone(), "retained").await;
        let reader = manager
            .load_runnable(Scope::DEFAULT_TEAM, "retained")
            .await?
            .unwrap();
        let vm_state = reader.manifest.runtime_manifest().vm_state_path.clone();
        let expected = std::fs::read(&vm_state)?;

        manager.delete(Scope::DEFAULT_TEAM, "retained").await?;
        let report = server.collect_garbage(64).await?;
        assert_eq!(report.reaped_snapshots, 1);

        assert!(!root
            .path()
            .join("repository/snapshots")
            .join(id.to_string())
            .exists());
        assert_eq!(std::fs::read(&vm_state)?, expected);
        assert!(reader
            .manifest
            .runtime_manifest()
            .memory
            .image_config_path
            .is_file());
        assert!(reader
            .manifest
            .runtime_manifest()
            .rootfs
            .image_config_path
            .is_file());
        server.close().await;
        Ok(())
    }

    #[tokio::test]
    async fn promotion_retries_failed_publish_and_keeps_existing_readers() -> anyhow::Result<()> {
        let root = TempDir::new()?;
        let (server, manager) = local_manager(root.path()).await;
        let (mut config, capture) = local_capture(&root.path().join("capture"));
        let source_metadata =
            std::collections::HashMap::from([("team".to_string(), "infra".to_string())]);
        config.source = SnapshotSource::Sandbox {
            source_sandbox_id: "sandbox-source".to_string(),
            source_sandbox_metadata: Some(source_metadata.clone()),
        };
        let local = manager
            .publish_snapshot(
                agentenv_domain::DEFAULT_TEAM_ID,
                capture,
                SnapshotPlacement::Local,
                None,
                config,
            )
            .await?;
        let reference = local.id.to_string();
        let reader = manager
            .load_runnable(Scope::DEFAULT_TEAM, &reference)
            .await?
            .unwrap();
        let config = &reader.manifest.runtime_manifest().memory.image_config_path;
        let original = std::fs::read(config)?;
        assert!(!root.path().join("repository").exists());
        let blocked = root.path().join("repository/managed-layers");
        std::fs::create_dir_all(blocked.parent().unwrap())?;
        std::fs::write(&blocked, b"blocked")?;
        assert!(manager
            .promote(Scope::DEFAULT_TEAM, &reference)
            .await
            .is_err());
        assert_eq!(
            manager
                .get_metadata(Scope::DEFAULT_TEAM, &reference)
                .await?
                .unwrap()
                .placement,
            Some(SnapshotPlacement::Local)
        );
        std::fs::remove_file(blocked)?;

        let (first, repeated) = tokio::join!(
            manager.promote(Scope::DEFAULT_TEAM, &reference),
            manager.promote(Scope::DEFAULT_TEAM, &reference)
        );
        let promoted = first?.unwrap();
        let repeated = repeated?.unwrap();
        let stored = manager.get(Scope::DEFAULT_TEAM, &reference).await?.unwrap();
        let SnapshotSource::Sandbox {
            source_sandbox_id,
            source_sandbox_metadata,
        } = &stored.config.source
        else {
            panic!("promotion must preserve the sandbox source");
        };
        assert_eq!(source_sandbox_id, "sandbox-source");
        assert_eq!(source_sandbox_metadata.as_ref(), Some(&source_metadata));
        assert_eq!(promoted.id, local.id);
        assert_eq!(promoted.placement, Some(SnapshotPlacement::Distributed));
        assert!(promoted.owner_node_id.is_none());
        assert_eq!(repeated.updated_at_unix_ms, promoted.updated_at_unix_ms);
        assert_eq!(std::fs::read(config)?, original);
        assert!(!manager.local_snapshots.contains_key(&local.id));
        server.close().await;
        Ok(())
    }

    #[tokio::test]
    async fn cancelling_promotion_keeps_delete_waiting_for_publication() -> anyhow::Result<()> {
        let root = TempDir::new()?;
        let (server, mut manager) = local_manager(root.path()).await;
        let (config, capture) = local_capture(&root.path().join("capture"));
        let record = manager
            .publish_snapshot(
                agentenv_domain::DEFAULT_TEAM_ID,
                capture,
                SnapshotPlacement::Local,
                None,
                config,
            )
            .await?;
        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        manager.repository = Arc::new(DeferredPublicationRepository {
            inner: Arc::clone(&manager.repository),
            entered: Arc::clone(&entered),
            release: Arc::clone(&release),
        });
        let publishing = manager.clone();
        let reference = record.id.to_string();
        let caller =
            tokio::spawn(async move { publishing.promote(Scope::DEFAULT_TEAM, &reference).await });
        entered.notified().await;
        caller.abort();
        assert!(caller.await.unwrap_err().is_cancelled());
        let mut waiting = Box::pin(manager.lock_snapshot_mutation(record.id.clone()));
        assert!(futures::poll!(waiting.as_mut()).is_pending());
        drop(waiting);
        release.notify_one();
        manager
            .delete(Scope::DEFAULT_TEAM, record.id.to_string())
            .await?;
        assert!(manager
            .get(Scope::DEFAULT_TEAM, record.id.to_string())
            .await?
            .is_none());
        assert!(!manager.local_snapshots.contains_key(&record.id));
        server.close().await;
        Ok(())
    }

    #[tokio::test]
    async fn uncertain_catalog_commit_keeps_local_files() -> anyhow::Result<()> {
        let root = TempDir::new()?;
        let (server, manager) = local_manager(root.path()).await;
        server.close().await;
        let (config, capture) = local_capture(&root.path().join("capture"));
        let id = capture.id().clone();

        manager
            .publish_snapshot(
                agentenv_domain::DEFAULT_TEAM_ID,
                capture,
                SnapshotPlacement::Local,
                None,
                config,
            )
            .await
            .unwrap_err();
        assert!(manager
            .get(Scope::DEFAULT_TEAM, id.to_string())
            .await
            .is_err());
        let snapshot = manager.local_snapshots.get(&id).unwrap();
        assert!(snapshot.handle.runtime_manifest().vm_state_path.is_file());
        Ok(())
    }

    #[tokio::test]
    async fn local_snapshot_requires_its_publishing_process() -> anyhow::Result<()> {
        let root = TempDir::new()?;
        let (server, manager) = local_manager(root.path()).await;
        let (config, capture) = local_capture(&root.path().join("capture"));
        let entry = manager
            .publish_snapshot(
                agentenv_domain::DEFAULT_TEAM_ID,
                capture,
                SnapshotPlacement::Local,
                None,
                config,
            )
            .await?;
        let runnable = manager
            .load_runnable(Scope::DEFAULT_TEAM, entry.id.to_string())
            .await?
            .unwrap();
        let foreign = SnapshotManager {
            node_id: "node-b".to_string(),
            ..manager.clone()
        };
        assert!(foreign
            .load_runnable(Scope::DEFAULT_TEAM, entry.id.to_string())
            .await
            .is_err());
        drop(foreign);
        drop(manager);

        let (repository, resolver) = test_posix_storage(root.path(), root.path().to_path_buf())?;
        let mut restarted = SnapshotManager::from_parts(
            transport::embedded(server.clone()),
            repository,
            resolver,
            None,
        );
        restarted.node_id = "node-a".to_string();
        let error = restarted
            .load_runnable(Scope::DEFAULT_TEAM, entry.id.to_string())
            .await
            .unwrap_err();
        assert!(error.chain().any(|cause| matches!(
            cause.downcast_ref::<RepositoryError>(),
            Some(RepositoryError::Unavailable { .. })
        )));
        restarted
            .delete(Scope::DEFAULT_TEAM, entry.id.to_string())
            .await?;
        assert!(restarted
            .get_metadata(Scope::DEFAULT_TEAM, &entry.id.to_string())
            .await?
            .is_none());
        assert!(runnable.manifest.runtime_manifest().vm_state_path.is_file());
        server.close().await;
        Ok(())
    }

    #[tokio::test]
    async fn repository_management_methods_delegate_to_committed_store() {
        let tempdir = TempDir::new().expect("tempdir should exist");
        let (server, manager) = test_manager(tempdir.path()).await;
        let snapshot_id = SnapshotId::generate();
        seed_built_snapshot(&manager, snapshot_id.clone(), "managed").await;

        let resolved = manager
            .resolve_committed_alias(Scope::DEFAULT_TEAM, "managed")
            .await
            .expect("resolve alias should work");
        assert_eq!(resolved.map(|entry| entry.id), Some(snapshot_id.clone()));
        assert_eq!(
            manager
                .resolve_committed_alias(Scope::DEFAULT_TEAM, &snapshot_id.to_string())
                .await
                .expect("id lookup via alias endpoint should succeed"),
            None
        );

        let loaded = manager
            .get(Scope::DEFAULT_TEAM, "managed")
            .await
            .expect("load should work")
            .expect("snapshot should exist");
        assert_eq!(loaded.id, snapshot_id);

        let listed = manager
            .list(Scope::DEFAULT_TEAM, SnapshotListFilter::default())
            .await
            .expect("list should work");
        assert_eq!(listed.len(), 1);

        manager
            .delete(Scope::DEFAULT_TEAM, "managed")
            .await
            .expect("delete should work");
        assert!(manager
            .get(Scope::DEFAULT_TEAM, "managed")
            .await
            .expect("load after delete should work")
            .is_none());
        server.close().await;
    }

    #[tokio::test]
    async fn delete_keeps_another_teams_public_template() -> anyhow::Result<()> {
        let root = TempDir::new()?;
        let (server, manager) = test_manager(root.path()).await;
        let team = server
            .create_team(agentenv_domain::TeamSlug::parse("other")?, "Other".into())
            .await?;
        let record = SnapshotRecord::new(
            SnapshotId::generate(),
            SnapshotPlacement::Distributed,
            Some(SnapshotAlias::parse("shared")?),
            SnapshotConfig::mock(),
            Some(Default::default()),
            now_unix_ms(),
        );
        let id = record.id.clone();
        server.register_snapshot(team.id, record, &[]).await?;
        server.set_snapshot_public(team.id, id, true).await?;

        // Publication makes a template visible to other teams, not theirs to delete.
        manager.delete(Scope::DEFAULT_TEAM, "shared").await?;
        assert!(manager
            .get_metadata(Scope::DEFAULT_TEAM, "shared")
            .await?
            .is_some());
        server.close().await;
        Ok(())
    }

    #[tokio::test]
    async fn load_runnable_uses_committed_snapshot_and_runtime_resolution() {
        let tempdir = TempDir::new().expect("tempdir should exist");
        let (server, manager) = test_manager(tempdir.path()).await;
        let snapshot_id = SnapshotId::generate();
        seed_built_snapshot(&manager, snapshot_id.clone(), "runnable").await;

        let runnable = manager
            .load_runnable(Scope::DEFAULT_TEAM, "runnable")
            .await
            .expect("load runnable should work")
            .expect("runnable snapshot should exist");

        assert_eq!(runnable.id, snapshot_id);
        assert!(runnable
            .manifest
            .runtime_manifest()
            .rootfs
            .image_config_path
            .exists());
        assert!(runnable.manifest.runtime_manifest().vm_state_path.exists());
        server.close().await;
    }

    #[tokio::test]
    async fn reused_disk_bytes_are_not_readvertised_to_peers() -> anyhow::Result<()> {
        let root = TempDir::new()?;
        let (server, mut manager) = test_manager(root.path()).await;
        let p2p = Arc::new(MockTransport::default());
        manager.p2p_transport = Some(p2p.clone());
        let work = TempDir::new()?;
        let (_, _, mut manifest) = write_mock_built_artifacts(work.path())?;
        let file =
            crate::repository::write_sealed_disk(&work.path().join("disk.commit"), 0xAB).await?;
        let path = file.path.clone();
        let key = crate::overlaybd::layer_key_from_uuid(&file.uuid);
        manifest.rootfs.layers = vec![crate::layer::LayerSource::File(file)].into();
        let config = SnapshotConfig::mock();
        let repo = manager.repository();
        let (first, _) =
            store::store_snapshot(repo.as_ref(), &SnapshotId::generate(), &config, &manifest)
                .await?;
        let mut bytes = std::fs::read(&path)?;
        bytes[4096] ^= 1;
        let copy = work.path().join("copy.commit");
        std::fs::write(&copy, bytes)?;
        manifest.rootfs.layers.layers[0].relocate_file(copy.clone());
        let id = SnapshotId::generate();
        let (second, uploads) =
            store::store_snapshot(repo.as_ref(), &id, &config, &manifest).await?;
        assert_eq!(first.rootfs_layers, second.rootfs_layers);
        assert_eq!(uploads.reused_paths().collect::<Vec<_>>(), [copy.as_path()]);
        let record = SnapshotRecord::new(
            id,
            SnapshotPlacement::Distributed,
            None,
            config,
            Some(second),
            now_unix_ms(),
        );
        manager
            .publish_p2p_artifacts(&record, &uploads, &manifest)
            .await;
        assert!(p2p.lookup(&key).await?.is_none());
        let [LayerRef::Managed(layer)] = first.rootfs_layers.as_slice() else {
            panic!("expected one managed disk layer");
        };
        let digest_key = layer_key_from_digest(&layer.digest);
        assert!(p2p.lookup(&digest_key).await?.is_none());
        server.close().await;
        Ok(())
    }

    #[tokio::test]
    async fn publish_advertises_snapshot_artifacts_to_p2p_after_commit() {
        let tempdir = TempDir::new().expect("tempdir should exist");
        let (repository, runtime_resolver) =
            test_posix_storage(tempdir.path(), tempdir.path().to_path_buf())
                .expect("posix storage");
        let (server, meta) = test_metadata(tempdir.path(), Arc::clone(&repository)).await;
        let p2p = Arc::new(MockTransport::default());
        let manager =
            SnapshotManager::from_parts(meta, repository, runtime_resolver, Some(p2p.clone()));

        let workspace = TempDir::new().expect("tempdir should exist");
        let (rootfs_lower, _, manifest) =
            write_mock_built_artifacts(workspace.path()).expect("mock artifacts should write");
        let snapshot_id = SnapshotId::generate();

        manager
            .publish(
                agentenv_domain::DEFAULT_TEAM_ID,
                snapshot_id.clone(),
                None,
                SnapshotConfig::mock(),
                manifest,
                None,
            )
            .await
            .expect("publish should commit");

        let vm_state_key = fixed_artifact_key(&snapshot_id, SnapshotFile::VmState.name());
        let rootfs_layer_digest = crate::digest::FileDigest::describe(&rootfs_lower)
            .await
            .expect("describe rootfs lower");
        let rootfs_layer_key = layer_key_from_digest(&rootfs_layer_digest.sha256);

        assert!(p2p
            .lookup(&vm_state_key)
            .await
            .expect("lookup vm state")
            .is_some());
        assert!(p2p
            .lookup(&rootfs_layer_key)
            .await
            .expect("lookup rootfs layer")
            .is_some());
        server.close().await;
    }

    #[tokio::test]
    async fn posix_resolve_never_repairs_missing_files_from_peers() {
        let tempdir = TempDir::new().expect("tempdir should exist");
        let (repository, runtime_resolver) =
            test_posix_storage(tempdir.path(), tempdir.path().to_path_buf())
                .expect("posix storage");
        let (server, meta) = test_metadata(tempdir.path(), Arc::clone(&repository)).await;
        let p2p = Arc::new(MockTransport::default());
        let manager = SnapshotManager::from_parts(
            meta,
            Arc::clone(&repository),
            runtime_resolver,
            Some(p2p.clone()),
        );
        let workspace = TempDir::new().expect("tempdir should exist");
        let (_, _, manifest) =
            write_mock_built_artifacts(workspace.path()).expect("mock artifacts should write");
        let snapshot_id = SnapshotId::generate();
        let record = manager
            .publish(
                agentenv_domain::DEFAULT_TEAM_ID,
                snapshot_id.clone(),
                None,
                SnapshotConfig::mock(),
                manifest,
                None,
            )
            .await
            .expect("publish should commit");
        let crate::repository::BlobLocation::Local(vm_state) = repository
            .locate_blob(&crate::repository::BlobKey::Snapshot(
                snapshot_id.clone(),
                crate::repository::SnapshotFile::VmState,
            ))
            .expect("posix locates snapshot files")
        else {
            panic!("posix reads snapshot files in place");
        };
        std::fs::remove_file(&vm_state).expect("remove vm state");

        // Peers still have the file, even given to the resolver directly.
        let resolver = crate::snapshot::resolver::RepositoryRuntimeResolver::new(
            repository,
            crate::snapshot::artifact_cache::LocalArtifactCache::new(
                tempdir.path().join("other-cache"),
                None,
            )
            .expect("local cache"),
            tempdir.path().join("other-runtime"),
            crate::image::cache::ImageCacheService::shared_from_global_config(),
            Some(p2p),
        );
        let error = resolver
            .resolve(&record)
            .await
            .expect_err("missing vm state must not be fetched from peers");
        assert!(matches!(
            error,
            crate::repository::RepositoryError::ArtifactNotFound { .. }
        ));
        server.close().await;
    }

    #[tokio::test]
    async fn failed_repository_commit_does_not_publish_to_p2p() {
        let workspace = TempDir::new().expect("tempdir");
        let (server, meta) = crate::metadata::test_meta(workspace.path()).await;
        let p2p = Arc::new(MockTransport::default());
        let repo: Arc<dyn Repository> = Arc::new(crate::snapshot::mock::MockRepository);
        let resolver = Arc::new(RepositoryRuntimeResolver::new(
            Arc::clone(&repo),
            crate::snapshot::artifact_cache::LocalArtifactCache::new(
                workspace.path().join("cache"),
                None,
            )
            .expect("local cache"),
            workspace.path().join("runtime"),
            crate::image::cache::ImageCacheService::shared_from_global_config(),
            None,
        ));
        let manager = SnapshotManager::from_parts(meta, repo, resolver, Some(p2p.clone()));
        let (_, _, manifest) = write_mock_built_artifacts(workspace.path()).expect("artifacts");
        manager
            .publish(
                agentenv_domain::DEFAULT_TEAM_ID,
                SnapshotId::generate(),
                None,
                SnapshotConfig::mock(),
                manifest,
                None,
            )
            .await
            .expect_err("repository rejects publication");
        assert_eq!(
            p2p.publish_count.load(std::sync::atomic::Ordering::Relaxed),
            0
        );
        server.close().await;
    }

    #[tokio::test]
    async fn failed_p2p_publication_does_not_undo_repository_commit() {
        let workspace = TempDir::new().expect("tempdir");
        let (server, mut manager) = test_manager(workspace.path()).await;
        let p2p = Arc::new(MockTransport::default());
        p2p.fail_publish
            .store(true, std::sync::atomic::Ordering::Relaxed);
        manager.p2p_transport = Some(p2p.clone());
        let (_, _, manifest) =
            write_mock_built_artifacts(&workspace.path().join("artifacts")).expect("artifacts");
        let stored = manager
            .publish(
                agentenv_domain::DEFAULT_TEAM_ID,
                SnapshotId::generate(),
                None,
                SnapshotConfig::mock(),
                manifest,
                None,
            )
            .await
            .expect("P2P failure must not fail the commit");
        assert!(p2p.publish_count.load(std::sync::atomic::Ordering::Relaxed) > 0);
        let loaded = manager
            .get(Scope::DEFAULT_TEAM, stored.id.to_string())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(loaded.id, stored.id);
        assert!(loaded.manifest.is_some());
        server.close().await;
    }
}
