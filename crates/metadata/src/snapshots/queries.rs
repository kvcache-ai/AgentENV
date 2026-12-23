//! Snapshot directory storage covering sandbox and template snapshots.

use agentenv_domain::{
    BuildStatus, BuildTarget, ResourceKind, SnapshotAlias, SnapshotId, SnapshotListCursor,
    SnapshotListFilter, SnapshotPlacement, SnapshotRecord, SnapshotSourceKind,
};

use crate::db::{is_unique_violation, DatabasePool, DbRow, MetaSqlExt, Sql};
use crate::layers::{attach_layers, collect_snapshot_relations, now_unix_ms};
use crate::{MetaError, MetaResult, MetaServer, SnapshotEntry, SnapshotState, TemplateEntry};

const COLS: &str = "snapshot_id, source_kind, alias, state, placement, owner_node_id, source_sandbox_id, created_at, updated_at";

fn decode_snapshot(row: DbRow) -> MetaResult<SnapshotEntry> {
    Ok(SnapshotEntry {
        id: row.snapshot_id(0)?,
        source_kind: SnapshotSourceKind::parse(&row.get::<String>(1)?)
            .map_err(|e| MetaError::unavailable(e.to_string()))?,
        alias: row
            .get::<Option<String>>(2)?
            .as_deref()
            .map(SnapshotAlias::parse)
            .transpose()
            .map_err(|e| MetaError::backend("decode snapshot alias", e))?,
        state: SnapshotState::parse(&row.get::<String>(3)?)
            .map_err(|e| MetaError::unavailable(e.to_string()))?,
        placement: row
            .get::<Option<String>>(4)?
            .as_deref()
            .map(SnapshotPlacement::parse)
            .transpose()
            .map_err(|e| MetaError::unavailable(e.to_string()))?,
        owner_node_id: row.get(5)?,
        source_sandbox_id: row.get(6)?,
        created_at_unix_ms: row.get(7)?,
        updated_at_unix_ms: row.get(8)?,
    })
}

fn alias_lookup_sql(alias: Option<&SnapshotAlias>) -> Sql {
    Sql::new("SELECT snapshot_id, alias FROM snapshots WHERE alias = $1")
        .bind(alias.map(AsRef::as_ref))
}

fn alias_conflict(row: DbRow, new_id: SnapshotId) -> MetaResult<MetaError> {
    Ok(MetaError::AliasConflict {
        existing: row.snapshot_id(0)?,
        alias: row.get(1)?,
        new_id,
    })
}

impl MetaServer {
    /// Register a snapshot and its managed layer relationships (including volume snapshots).
    pub async fn register_snapshot(
        &self,
        record: SnapshotRecord,
        restored_layers: &[String],
    ) -> MetaResult<SnapshotEntry> {
        record.validate().map_err(MetaError::invalid)?;
        let mut metadata = SnapshotEntry::from_record(&record);
        let relations = collect_snapshot_relations(&record)?;
        let snapshot_id = metadata.id.to_string();
        let placement = metadata
            .placement
            .expect("publication metadata was validated")
            .as_str();
        loop {
            let mut tx = self.database.begin("begin snapshot registration").await?;
            if metadata.source_kind == SnapshotSourceKind::Template {
                if let Some(row) = tx
                    .fetch_optional(
                        Sql::new("SELECT created_at FROM build_jobs WHERE build_id = $1")
                            .bind(&metadata.id),
                    )
                    .await
                    .meta_err("read template build creation time")?
                {
                    metadata.created_at_unix_ms = row.get(0)?;
                }
            }
            let inserted = tx
                .execute(
                    Sql::new(
                        "INSERT INTO snapshots (snapshot_id, source_kind, alias, state, placement, owner_node_id, source_sandbox_id, created_at, updated_at)
                         VALUES ($1, $2, $3, 'active', $4, $5, $6, $7, $8)
                         ON CONFLICT DO NOTHING",
                    )
                    .bind(&metadata.id)
                    .bind(metadata.source_kind.as_str())
                    .bind(metadata.alias.as_ref().map(AsRef::as_ref))
                    .bind(placement)
                    .bind(metadata.owner_node_id.as_deref())
                    .bind(metadata.source_sandbox_id.as_deref())
                    .bind(metadata.created_at_unix_ms)
                    .bind(metadata.updated_at_unix_ms),
                )
                .await
                .meta_err("register snapshot identity")?;
            if inserted == 0 {
                if let Some(row) = tx
                    .fetch_optional(
                        Sql::new("SELECT state FROM snapshots WHERE snapshot_id = $1")
                            .bind(&metadata.id),
                    )
                    .await
                    .meta_err("read conflicting snapshot")?
                {
                    let state: String = row.get(0)?;
                    return Err(if state != SnapshotState::Active.as_str() {
                        MetaError::unavailable(format!("snapshot '{snapshot_id}' is {state}"))
                    } else {
                        MetaError::SnapshotConflict { id: metadata.id }
                    });
                }
                let row = tx
                    .fetch_one(alias_lookup_sql(metadata.alias.as_ref()))
                    .await
                    .meta_err("read conflicting alias")?;
                return Err(alias_conflict(row, metadata.id)?);
            }
            if !attach_layers(
                &mut tx,
                ResourceKind::Snapshot,
                &snapshot_id,
                &relations,
                restored_layers,
            )
            .await?
            {
                tx.rollback("restart publication layer checks").await?;
                continue;
            }
            tx.commit("commit snapshot registration").await?;
            return Ok(metadata);
        }
    }

    /// Promote a Local directory entry after the caller has published immutable content.
    pub async fn promote_snapshot(
        &self,
        record: SnapshotRecord,
        restored_layers: &[String],
    ) -> MetaResult<Option<SnapshotEntry>> {
        record.validate().map_err(MetaError::invalid)?;
        if record.snapshot_type != SnapshotPlacement::Distributed {
            return Err(MetaError::invalid(
                "promotion requires Distributed placement",
            ));
        }
        let metadata = SnapshotEntry::from_record(&record);
        let relations = collect_snapshot_relations(&record)?;
        let snapshot_id = metadata.id.to_string();
        loop {
            let mut tx = self.database.begin("begin snapshot promotion").await?;
            let Some(row) = tx
                .fetch_optional(
                    Sql::new(format!(
                        "SELECT {COLS} FROM snapshots WHERE snapshot_id = $1"
                    ))
                    .for_update()
                    .bind(&metadata.id),
                )
                .await
                .meta_err("lock snapshot for promotion")?
            else {
                return Ok(None);
            };
            let mut entry = decode_snapshot(row)?;
            if entry.state != SnapshotState::Active {
                return Err(MetaError::unavailable(format!(
                    "snapshot '{snapshot_id}' is {}",
                    entry.state
                )));
            }
            if entry.placement == Some(SnapshotPlacement::Distributed) {
                if entry.alias != metadata.alias {
                    return Err(MetaError::SnapshotConflict { id: metadata.id });
                }
                return Ok(Some(entry));
            }

            // Claim the snapshot row and alias before locking or inserting layers so
            // registration and promotion always acquire locks in snapshot/alias -> layers order.
            let updated = tx
                .execute(
                    Sql::new(
                        "UPDATE snapshots
                         SET alias = $2, placement = 'distributed', owner_node_id = NULL, updated_at = $3
                         WHERE snapshot_id = $1",
                    )
                    .bind(&metadata.id)
                    .bind(metadata.alias.as_ref().map(AsRef::as_ref))
                    .bind(metadata.updated_at_unix_ms),
                )
                .await;
            if let Err(error) = updated {
                tx.rollback("abort conflicting promotion").await?;
                if is_unique_violation(&error) {
                    let row = self
                        .database
                        .fetch_one(alias_lookup_sql(metadata.alias.as_ref()))
                        .await
                        .meta_err("read conflicting promotion alias")?;
                    return Err(alias_conflict(row, metadata.id)?);
                }
                return Err(MetaError::backend("promote snapshot", error));
            }
            if !attach_layers(
                &mut tx,
                ResourceKind::Snapshot,
                &snapshot_id,
                &relations,
                restored_layers,
            )
            .await?
            {
                tx.rollback("restart promotion layer checks").await?;
                continue;
            }
            entry.alias = metadata.alias;
            entry.placement = Some(SnapshotPlacement::Distributed);
            entry.owner_node_id = None;
            entry.updated_at_unix_ms = metadata.updated_at_unix_ms;
            tx.commit("commit snapshot promotion").await?;
            return Ok(Some(entry));
        }
    }

    /// Retire an active snapshot and release its alias. Unknown or already-retired IDs are no-ops.
    pub async fn retire_snapshot(&self, id: SnapshotId) -> MetaResult<()> {
        self.database
            .execute(
                Sql::new(
                    "UPDATE snapshots
                     SET state = 'retired', alias = NULL, updated_at = $2
                     WHERE snapshot_id = $1 AND state = 'active'",
                )
                .bind(&id)
                .bind(now_unix_ms()),
            )
            .await
            .meta_err("retire snapshot")?;
        Ok(())
    }

    /// Retire every active Local snapshot previously owned by `owner_node_id` in one SQL update.
    pub async fn retire_local_snapshots(&self, owner_node_id: &str) -> MetaResult<u64> {
        if owner_node_id.is_empty() {
            return Ok(0);
        }
        self.database
            .execute(
                Sql::new(
                    "UPDATE snapshots
                     SET state = 'retired', updated_at = $2
                     WHERE state = 'active' AND placement = 'local' AND owner_node_id = $1",
                )
                .bind(owner_node_id)
                .bind(now_unix_ms()),
            )
            .await
            .meta_err("retire node-local snapshots")
    }

    pub async fn get_snapshot(&self, reference: &str) -> MetaResult<Option<SnapshotEntry>> {
        if let Ok(id) = SnapshotId::parse(reference) {
            if let Some(row) = self
                .database
                .fetch_optional(
                    Sql::new(format!(
                        "SELECT {COLS} FROM snapshots WHERE snapshot_id = $1"
                    ))
                    .bind(&id),
                )
                .await
                .meta_err("get snapshot by ID")?
            {
                return decode_snapshot(row).map(Some);
            }
        }
        let alias =
            SnapshotAlias::parse(reference).map_err(|e| MetaError::invalid(e.to_string()))?;
        if let Some(row) = self
            .database
            .fetch_optional(
                Sql::new(format!("SELECT {COLS} FROM snapshots WHERE alias = $1"))
                    .bind(alias.as_ref()),
            )
            .await
            .meta_err("get snapshot by alias")?
        {
            return decode_snapshot(row).map(Some);
        }
        Ok(None)
    }

    pub async fn list_templates(
        &self,
        cursor: Option<SnapshotListCursor>,
        limit: Option<u32>,
    ) -> MetaResult<Vec<TemplateEntry>> {
        let kind = match self.database {
            DatabasePool::Postgres(_) => "CAST(target_json AS json) ->> 'kind'",
            DatabasePool::Sqlite(_) => "json_extract(target_json, '$.kind')",
        };
        // Publication can precede the job's final status update. Suppress that job
        // against the whole directory, even if its snapshot is on an earlier page.
        // Template snapshots inherit their build job's creation time on
        // registration, so publishing does not move a row past a pagination cursor.
        let mut q = Sql::new(format!(
            "SELECT * FROM (
                SELECT {COLS}, NULL AS status, NULL AS target_json
                FROM snapshots WHERE state = 'active' AND source_kind = 'template'
                UNION ALL
                SELECT build_id, NULL, NULL, NULL, NULL, NULL, NULL,
                       created_at, updated_at, status, target_json
                FROM build_jobs
                WHERE status IN ('waiting', 'building', 'error') AND {kind} = 'template'
                  AND NOT EXISTS (SELECT 1 FROM snapshots WHERE snapshot_id = build_id
                                  AND state = 'active' AND source_kind = 'template')
            ) AS templates WHERE TRUE"
        ));
        apply_list_order(&mut q, cursor, limit);
        self.database
            .fetch_all(q)
            .await
            .meta_err("list templates")?
            .into_iter()
            .map(decode_template)
            .collect()
    }

    pub async fn list_snapshots(
        &self,
        filter: SnapshotListFilter,
    ) -> MetaResult<Vec<SnapshotEntry>> {
        if filter.sources.as_ref().is_some_and(Vec::is_empty)
            || filter
                .snapshot_id_or_alias
                .as_ref()
                .is_some_and(|r| r.contains('\0'))
            || filter
                .source_sandbox_id
                .as_ref()
                .is_some_and(|s| s.contains('\0'))
        {
            return Ok(Vec::new());
        }
        let mut q = Sql::new(format!(
            "SELECT {COLS} FROM snapshots WHERE state = 'active'"
        ));
        if let Some(alias) = &filter.alias {
            q.push(" AND alias = ").push_bind(alias.as_str());
        }
        if let Some(source) = &filter.source_sandbox_id {
            q.push(" AND source_sandbox_id = ")
                .push_bind(source.as_str());
        }
        if let Some(reference) = &filter.snapshot_id_or_alias {
            q.push(" AND (CAST(snapshot_id AS TEXT) = ")
                .push_bind(reference.as_str())
                .push(" OR alias = ")
                .push_bind(reference.as_str())
                .push(")");
        }
        if let Some(sources) = &filter.sources {
            q.push(" AND source_kind IN (")
                .push_in(sources.iter().map(|s| s.as_str()))
                .push(")");
        }
        apply_list_order(&mut q, filter.cursor, filter.limit);
        self.database
            .fetch_all(q)
            .await
            .meta_err("list snapshot records")?
            .into_iter()
            .map(decode_snapshot)
            .collect()
    }
}

fn apply_list_order(q: &mut Sql, cursor: Option<SnapshotListCursor>, limit: Option<u32>) {
    if let Some(cursor) = cursor {
        q.push(" AND created_at <= ")
            .push_bind(cursor.created_at_unix_ms)
            .push(" AND (created_at < ")
            .push_bind(cursor.created_at_unix_ms)
            .push(" OR snapshot_id > ")
            .push_bind(&cursor.snapshot_id)
            .push(")");
    }
    q.push(" ORDER BY created_at DESC, snapshot_id ASC");
    if let Some(limit) = limit {
        q.push(" LIMIT ").push_bind(i64::from(limit));
    }
}

fn decode_template(row: DbRow) -> MetaResult<TemplateEntry> {
    // `list_templates` selects the snapshot columns followed by `status` and
    // `target_json`; a NULL status marks a published snapshot row. Decode by
    // name so adding snapshot columns does not shift these fields.
    let Some(status) = row.get_named::<Option<String>>("status")? else {
        return decode_snapshot(row).map(TemplateEntry::Snapshot);
    };
    let target = serde_json::from_str(&row.get_named::<String>("target_json")?)
        .map_err(|e| MetaError::backend("decode build target", e))?;
    let BuildTarget::Template { alias, resources } = target else {
        return Err(MetaError::backend(
            "decode template list",
            "image build job matched the template target filter",
        ));
    };
    Ok(TemplateEntry::Build {
        id: row.snapshot_id_named("snapshot_id")?,
        alias,
        resources,
        status: BuildStatus::parse(&status)
            .map_err(|e| MetaError::backend("decode build status", e))?,
        created_at_unix_ms: row.get_named("created_at")?,
        updated_at_unix_ms: row.get_named("updated_at")?,
    })
}
