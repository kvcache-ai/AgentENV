//! Persistent volume records and lease management.

use agentenv_domain::{
    is_valid_volume_component, LayerRef, ResourceKind, Scope, VolumeFilesystem, VolumeLeaseOp,
    VolumeMode, VolumeRecord, VolumeStatus,
};

use crate::db::{is_unique_violation, DbRow, DbTx, MetaSqlExt, Sql};
use crate::layers::{attach_layers, collect_disk_relations, release_owner_heads, sync_owner_heads};
use crate::{MetaError, MetaResult, MetaServer};

const COLS: &str = "volume_id, name, mode, size_mb, status, backing_layers_json, reserved_by, ro_mounts_json, team_id, filesystem, clean_detach_json";

fn decode_volume(row: DbRow) -> MetaResult<VolumeRecord> {
    Ok(VolumeRecord {
        id: row.get(0)?,
        team_id: row.team_id(8)?,
        name: row.get(1)?,
        mode: VolumeMode::parse(&row.get::<String>(2)?)
            .map_err(|e| MetaError::backend("decode volume mode", e))?,
        filesystem: VolumeFilesystem::parse(&row.get::<String>(9)?)
            .map_err(|e| MetaError::backend("decode volume filesystem", e))?,
        size_mb: u64::try_from(row.get::<i64>(3)?)
            .map_err(|e| MetaError::backend("decode volume size", e))?,
        status: VolumeStatus::parse(&row.get::<String>(4)?)
            .map_err(|e| MetaError::backend("decode volume status", e))?,
        backing_layers: serde_json::from_str::<Vec<LayerRef>>(&row.get::<String>(5)?)
            .map_err(|e| MetaError::backend("decode volume backing layers", e))?,
        reserved_by_sandbox_id: row.get(6)?,
        read_only_mounts: serde_json::from_str::<Vec<String>>(&row.get::<String>(7)?)
            .map_err(|e| MetaError::backend("decode volume read-only mounts", e))?,
        clean_detach_layers: row
            .get::<Option<String>>(10)?
            .map(|raw| {
                serde_json::from_str::<Vec<LayerRef>>(&raw)
                    .map_err(|e| MetaError::backend("decode volume clean detach", e))
            })
            .transpose()?,
    })
}

fn require_component(value: &str, kind: &str) -> MetaResult<()> {
    if !is_valid_volume_component(value) {
        return Err(MetaError::invalid(format!(
            "invalid volume {kind} '{value}'"
        )));
    }
    Ok(())
}

/// Selects the volume `reference` names: an ID or a name within the team of
/// `scope`, or an ID of any team when a server path holds no scope. Volume
/// names are only unique within a team.
fn volume_by_ref_sql(scope: Option<Scope>, reference: &str) -> Sql {
    match scope {
        None => {
            Sql::new(format!("SELECT {COLS} FROM volumes WHERE volume_id = $1")).bind(reference)
        }
        Some(scope) => Sql::new(format!(
            "SELECT {COLS} FROM volumes
             WHERE team_id = $2 AND (volume_id = $1 OR name = $1)
             ORDER BY CASE WHEN volume_id = $1 THEN 0 ELSE 1 END
             LIMIT 1"
        ))
        .bind(reference)
        .bind(scope.team()),
    }
}

async fn lock_volume_by_ref(
    tx: &mut DbTx<'_>,
    scope: Option<Scope>,
    reference: &str,
    context: &str,
) -> MetaResult<Option<VolumeRecord>> {
    tx.fetch_optional(volume_by_ref_sql(scope, reference).for_update())
        .await
        .meta_err(context)?
        .map(decode_volume)
        .transpose()
}

impl MetaServer {
    pub async fn get_volume(
        &self,
        scope: Scope,
        reference: &str,
    ) -> MetaResult<Option<VolumeRecord>> {
        require_component(reference, "reference")?;
        self.database
            .fetch_optional(volume_by_ref_sql(Some(scope), reference))
            .await
            .meta_err("get volume")?
            .map(decode_volume)
            .transpose()
    }

    /// Read a volume of any team by ID, for server paths that act on a volume
    /// a sandbox or a snapshot already holds.
    pub async fn get_volume_by_id(&self, volume_id: &str) -> MetaResult<Option<VolumeRecord>> {
        require_component(volume_id, "id")?;
        self.database
            .fetch_optional(volume_by_ref_sql(None, volume_id))
            .await
            .meta_err("get volume by ID")?
            .map(decode_volume)
            .transpose()
    }

    pub async fn list_volumes(
        &self,
        scope: Scope,
        after_volume_id: Option<&str>,
        limit: u32,
    ) -> MetaResult<(Vec<VolumeRecord>, Option<String>)> {
        if limit == 0 {
            return Err(MetaError::invalid(
                "volume page limit must be greater than zero",
            ));
        }
        if let Some(after) = after_volume_id {
            require_component(after, "id")?;
        }
        let mut q = Sql::new(format!("SELECT {COLS} FROM volumes WHERE TRUE"));
        q.push(" AND team_id = ").push_bind(scope.team());
        if let Some(after) = after_volume_id {
            q.push(" AND volume_id > ").push_bind(after);
        }
        q.push(" ORDER BY volume_id ASC LIMIT ")
            .push_bind(i64::from(limit).saturating_add(1));
        let mut rows = self.database.fetch_all(q).await.meta_err("list volumes")?;
        let has_more = rows.len() > limit as usize;
        rows.truncate(limit as usize);
        let records = rows
            .into_iter()
            .map(decode_volume)
            .collect::<MetaResult<Vec<_>>>()?;
        let next_volume_id = has_more
            .then(|| records.last().map(|r| r.id.clone()))
            .flatten();
        Ok((records, next_volume_id))
    }

    /// Creates a volume owned by `record.team_id`. A clone source must belong to the same team.
    pub async fn create_volume(
        &self,
        mut record: VolumeRecord,
        from_volume_id: Option<&str>,
        restored_layers: &[String],
    ) -> MetaResult<VolumeRecord> {
        require_component(&record.id, "id")?;
        require_component(&record.name, "name")?;
        if record.size_mb == 0 {
            return Err(MetaError::invalid("volume size must be greater than zero"));
        }
        let size_mb = i64::try_from(record.size_mb)
            .map_err(|_| MetaError::invalid("volume size exceeds supported range"))?;
        if record.mode == VolumeMode::ReadOnly && record.reserved_by_sandbox_id.is_some() {
            return Err(MetaError::invalid(
                "read-only volumes cannot carry an exclusive reservation",
            ));
        }
        if let Some(owner) = record.reserved_by_sandbox_id.as_deref() {
            require_component(owner, "owner")?;
        }
        for owner in &record.read_only_mounts {
            require_component(owner, "owner")?;
        }
        if let Some(source_id) = from_volume_id {
            require_component(source_id, "id")?;
        }
        let ro_mounts_json = serde_json::to_string(&record.read_only_mounts)
            .map_err(|e| MetaError::backend("encode read-only mounts", e))?;
        let clean_detach_json = record
            .clean_detach_layers
            .as_ref()
            .map(serde_json::to_string)
            .transpose()
            .map_err(|e| MetaError::backend("encode volume clean detach", e))?;
        loop {
            let mut tx = self.database.begin("begin volume creation").await?;
            let mut backing_layers = record.backing_layers.clone();
            if let Some(source_id) = from_volume_id {
                let Some(row) = tx
                    .fetch_optional(
                        Sql::new(
                            "SELECT status, backing_layers_json, reserved_by FROM volumes WHERE volume_id = $1 AND team_id = $2",
                        )
                        .for_share()
                        .bind(source_id)
                        .bind(record.team_id),
                    )
                    .await
                    .meta_err("lock source volume for clone")?
                else {
                    return Err(MetaError::VolumeNotFound {
                        lookup: source_id.to_owned(),
                    });
                };
                let status = VolumeStatus::parse(&row.get::<String>(0)?)
                    .map_err(|e| MetaError::backend("decode source volume status", e))?;
                if status != VolumeStatus::Ready {
                    return Err(MetaError::VolumeNotReady {
                        id: source_id.to_owned(),
                        status,
                    });
                }
                if backing_layers.is_empty() {
                    if let Some(owner) = row.get::<Option<String>>(2)? {
                        return Err(MetaError::VolumeReserved {
                            id: source_id.to_owned(),
                            owner,
                        });
                    }
                    backing_layers = serde_json::from_str(&row.get::<String>(1)?)
                        .map_err(|e| MetaError::backend("decode source volume layers", e))?;
                }
            }

            let backing_layers_json = serde_json::to_string(&backing_layers)
                .map_err(|e| MetaError::backend("encode volume layers", e))?;
            let relations = collect_disk_relations(&backing_layers)?;
            let inserted = tx
                .execute(
                    Sql::new(
                        "INSERT INTO volumes (volume_id, name, mode, size_mb, status, backing_layers_json, reserved_by, ro_mounts_json, team_id, filesystem, clean_detach_json)
                         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)",
                    )
                    .bind(&record.id)
                    .bind(&record.name)
                    .bind(record.mode.as_str())
                    .bind(size_mb)
                    .bind(record.status.as_str())
                    .bind(&backing_layers_json)
                    .bind(record.reserved_by_sandbox_id.as_deref())
                    .bind(&ro_mounts_json)
                    .bind(record.team_id)
                    .bind(record.filesystem.as_str())
                    .bind(clean_detach_json.as_deref()),
                )
                .await;
            if let Err(error) = inserted {
                let _ = tx.rollback("abort volume creation").await;
                if is_unique_violation(&error) {
                    if self
                        .database
                        .fetch_optional(
                            Sql::new("SELECT 1 FROM volumes WHERE volume_id = $1").bind(&record.id),
                        )
                        .await
                        .meta_err("read conflicting volume")?
                        .is_some()
                    {
                        return Err(MetaError::invalid(format!(
                            "volume '{}' already exists",
                            record.id
                        )));
                    }
                    return Err(MetaError::VolumeNameConflict { name: record.name });
                }
                return Err(MetaError::backend("create volume", error));
            }

            if !attach_layers(
                &mut tx,
                ResourceKind::Volume,
                &record.id,
                &relations,
                restored_layers,
            )
            .await?
            {
                tx.rollback("restart volume layer checks").await?;
                continue;
            }
            tx.commit("commit volume creation").await?;
            record.backing_layers = backing_layers;
            return Ok(record);
        }
    }

    pub async fn update_volume(
        &self,
        record: VolumeRecord,
        restored_layers: &[String],
    ) -> MetaResult<VolumeRecord> {
        require_component(&record.id, "id")?;
        let backing_layers_json = serde_json::to_string(&record.backing_layers)
            .map_err(|e| MetaError::backend("encode volume layers", e))?;
        let relations = collect_disk_relations(&record.backing_layers)?;
        loop {
            let mut tx = self.database.begin("begin volume update").await?;
            let Some(existing) =
                lock_volume_by_ref(&mut tx, None, &record.id, "lock volume for update").await?
            else {
                return Err(MetaError::VolumeNotFound {
                    lookup: record.id.clone(),
                });
            };
            if existing.team_id != record.team_id
                || existing.name != record.name
                || existing.mode != record.mode
                || existing.filesystem != record.filesystem
                || existing.size_mb != record.size_mb
            {
                return Err(MetaError::invalid(
                    "volume identity fields cannot be changed",
                ));
            }
            let layers_changed = existing.backing_layers != record.backing_layers;
            if layers_changed && !existing.read_only_mounts.is_empty() {
                return Err(MetaError::VolumeReserved {
                    id: existing.id,
                    owner: existing.read_only_mounts[0].clone(),
                });
            }
            let mut next = record.clone();
            next.reserved_by_sandbox_id = existing.reserved_by_sandbox_id;
            next.read_only_mounts = existing.read_only_mounts;
            // Only the lease transaction can certify a clean NTFS generation.
            next.clean_detach_layers = if layers_changed {
                None
            } else {
                existing.clean_detach_layers
            };

            let clean_detach_json = next
                .clean_detach_layers
                .as_ref()
                .map(serde_json::to_string)
                .transpose()
                .map_err(|e| MetaError::backend("encode volume clean detach", e))?;
            tx.execute(
                Sql::new(
                    "UPDATE volumes
                     SET status = $2, backing_layers_json = $3, clean_detach_json = $4
                     WHERE volume_id = $1",
                )
                .bind(&next.id)
                .bind(next.status.as_str())
                .bind(&backing_layers_json)
                .bind(clean_detach_json.as_deref()),
            )
            .await
            .meta_err("update volume")?;

            if layers_changed
                && !sync_owner_heads(
                    &mut tx,
                    ResourceKind::Volume,
                    &next.id,
                    &relations,
                    restored_layers,
                )
                .await?
            {
                tx.rollback("restart volume update layer checks").await?;
                continue;
            }
            tx.commit("commit volume update").await?;
            return Ok(next);
        }
    }

    pub async fn delete_volume(&self, scope: Scope, reference: &str) -> MetaResult<Option<String>> {
        require_component(reference, "reference")?;
        let mut tx = self.database.begin("begin volume deletion").await?;
        let Some(existing) =
            lock_volume_by_ref(&mut tx, Some(scope), reference, "lock volume for deletion").await?
        else {
            return Ok(None);
        };
        if let Some(owner) = existing
            .reserved_by_sandbox_id
            .or_else(|| existing.read_only_mounts.into_iter().next())
        {
            return Err(MetaError::VolumeReserved {
                id: existing.id,
                owner,
            });
        }
        tx.execute(Sql::new("DELETE FROM volumes WHERE volume_id = $1").bind(&existing.id))
            .await
            .meta_err("delete volume row")?;
        release_owner_heads(&mut tx, ResourceKind::Volume, &existing.id).await?;
        tx.commit("commit volume deletion").await?;
        Ok(Some(existing.id))
    }

    pub async fn update_volume_lease(
        &self,
        scope: Scope,
        reference: &str,
        op: VolumeLeaseOp,
    ) -> MetaResult<Option<VolumeRecord>> {
        self.update_lease(Some(scope), reference, op).await
    }

    /// Release the lease `owner` holds on a volume of any team. A sandbox
    /// releases the volumes it mounted by ID.
    pub async fn release_volume_lease(
        &self,
        volume_id: &str,
        owner: &str,
    ) -> MetaResult<Option<VolumeRecord>> {
        let op = VolumeLeaseOp::Release {
            owner: owner.to_owned(),
        };
        self.update_lease(None, volume_id, op).await
    }

    async fn update_lease(
        &self,
        scope: Option<Scope>,
        reference: &str,
        op: VolumeLeaseOp,
    ) -> MetaResult<Option<VolumeRecord>> {
        require_component(reference, "reference")?;
        match &op {
            VolumeLeaseOp::Acquire { owner }
            | VolumeLeaseOp::Release { owner }
            | VolumeLeaseOp::ReleaseClean { owner } => {
                require_component(owner, "owner")?;
            }
        }
        let mut tx = self.database.begin("begin volume lease update").await?;
        let Some(mut vol) =
            lock_volume_by_ref(&mut tx, scope, reference, "lock volume for lease update").await?
        else {
            return match op {
                VolumeLeaseOp::Acquire { .. } => Err(MetaError::VolumeNotFound {
                    lookup: reference.to_owned(),
                }),
                VolumeLeaseOp::Release { .. } | VolumeLeaseOp::ReleaseClean { .. } => Ok(None),
            };
        };
        let prev = (
            vol.reserved_by_sandbox_id.clone(),
            vol.read_only_mounts.clone(),
        );
        match &op {
            VolumeLeaseOp::Acquire { owner } => {
                if vol.status != VolumeStatus::Ready {
                    return Err(MetaError::VolumeNotReady {
                        id: vol.id,
                        status: vol.status,
                    });
                }
                match vol.mode {
                    VolumeMode::Exclusive => match &vol.reserved_by_sandbox_id {
                        Some(current) if current != owner => {
                            return Err(MetaError::VolumeReserved {
                                id: vol.id,
                                owner: current.clone(),
                            });
                        }
                        Some(_) => {}
                        None => {
                            vol.reserved_by_sandbox_id = Some(owner.clone());
                            vol.clean_detach_layers = None;
                        }
                    },
                    VolumeMode::ReadOnly if !vol.read_only_mounts.contains(owner) => {
                        vol.read_only_mounts.push(owner.clone());
                    }
                    VolumeMode::ReadOnly => {}
                }
            }
            VolumeLeaseOp::Release { owner } | VolumeLeaseOp::ReleaseClean { owner } => {
                if vol.reserved_by_sandbox_id.as_deref() == Some(owner.as_str()) {
                    vol.reserved_by_sandbox_id = None;
                    if matches!(op, VolumeLeaseOp::ReleaseClean { .. })
                        && vol.filesystem == VolumeFilesystem::Ntfs
                        && vol.status == VolumeStatus::Ready
                    {
                        vol.clean_detach_layers = Some(vol.backing_layers.clone());
                    }
                }
                vol.read_only_mounts.retain(|entry| entry != owner);
            }
        }
        if (vol.reserved_by_sandbox_id.as_ref(), &vol.read_only_mounts)
            != (prev.0.as_ref(), &prev.1)
        {
            let ro_mounts_json = serde_json::to_string(&vol.read_only_mounts)
                .map_err(|e| MetaError::backend("encode read-only mounts", e))?;
            let clean_detach_json = vol
                .clean_detach_layers
                .as_ref()
                .map(serde_json::to_string)
                .transpose()
                .map_err(|e| MetaError::backend("encode volume clean detach", e))?;
            tx.execute(
                Sql::new(
                    "UPDATE volumes
                     SET reserved_by = $2, ro_mounts_json = $3, clean_detach_json = $4
                     WHERE volume_id = $1",
                )
                .bind(&vol.id)
                .bind(vol.reserved_by_sandbox_id.as_deref())
                .bind(&ro_mounts_json)
                .bind(clean_detach_json.as_deref()),
            )
            .await
            .meta_err("replace volume owner")?;
        }
        tx.commit("commit volume lease update").await?;
        Ok(Some(vol))
    }
}
