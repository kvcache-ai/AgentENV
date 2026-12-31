//! Snapshot directory storage covering sandbox and template snapshots.

use agentenv_domain::{
    BuildStatus, BuildTarget, ResourceKind, Scope, SnapshotAlias, SnapshotId, SnapshotListCursor,
    SnapshotListFilter, SnapshotPlacement, SnapshotRecord, SnapshotSourceKind, TeamId, TeamRef,
    TeamSlug,
};

use crate::db::{is_unique_violation, DatabasePool, DbRow, MetaSqlExt, Sql};
use crate::layers::{attach_layers, collect_snapshot_relations, now_unix_ms};
use crate::{MetaError, MetaResult, MetaServer, SnapshotEntry, SnapshotState, TemplateEntry};

// The owner's slug is read through a scalar subquery rather than a join so
// that `FOR UPDATE` locks only the snapshot row.
const COLS: &str = "s.snapshot_id, s.source_kind, s.alias, s.state, s.placement, s.owner_node_id, s.source_sandbox_id, s.created_at, s.updated_at, s.team_id, (SELECT t.slug FROM teams t WHERE t.team_id = s.team_id), s.public";

fn decode_snapshot(row: DbRow) -> MetaResult<SnapshotEntry> {
    Ok(SnapshotEntry {
        id: row.snapshot_id(0)?,
        team: TeamRef {
            id: row.team_id(9)?,
            slug: TeamSlug::parse(&row.get::<String>(10)?)
                .map_err(|e| MetaError::backend("decode snapshot owner slug", e))?,
        },
        public: row.get(11)?,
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

/// Restricts a query over `snapshots s` to rows the scope's team owns.
fn push_owned(q: &mut Sql, scope: Scope) {
    q.push(" AND s.team_id = ").push_bind(scope.team());
}

/// Restricts a query over `snapshots s` to rows the scope's team may resolve:
/// its own snapshots and public templates. An internal template is
/// server-owned and never resolves for a team.
fn push_visible(q: &mut Sql, scope: Scope) {
    q.push(" AND NOT s.internal AND (s.team_id = ")
        .push_bind(scope.team())
        .push(" OR s.public)");
}

fn alias_lookup_sql(team: TeamId, alias: Option<&SnapshotAlias>) -> Sql {
    Sql::new(
        "SELECT snapshot_id, alias FROM snapshots
         WHERE team_id = $1 AND alias = $2 AND NOT internal",
    )
    .bind(team)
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
    /// Register a snapshot owned by `owner` and its managed layer relationships
    /// (including volume snapshots). Aliases are unique within the owning team.
    pub async fn register_snapshot(
        &self,
        owner: TeamId,
        record: SnapshotRecord,
        restored_layers: &[String],
    ) -> MetaResult<SnapshotEntry> {
        record.validate().map_err(MetaError::invalid)?;
        let mut metadata = SnapshotEntry::from_record(&record, self.team_ref(owner).await?);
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
                        "INSERT INTO snapshots (snapshot_id, source_kind, alias, state, placement, owner_node_id, source_sandbox_id, created_at, updated_at, team_id, public)
                         VALUES ($1, $2, $3, 'active', $4, $5, $6, $7, $8, $9, FALSE)
                         ON CONFLICT DO NOTHING",
                    )
                    .bind(&metadata.id)
                    .bind(metadata.source_kind.as_str())
                    .bind(metadata.alias.as_ref().map(AsRef::as_ref))
                    .bind(placement)
                    .bind(metadata.owner_node_id.as_deref())
                    .bind(metadata.source_sandbox_id.as_deref())
                    .bind(metadata.created_at_unix_ms)
                    .bind(metadata.updated_at_unix_ms)
                    .bind(owner),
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
                    .fetch_one(alias_lookup_sql(owner, metadata.alias.as_ref()))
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
    /// Returns `None` when the snapshot does not exist or the scope does not own it.
    pub async fn promote_snapshot(
        &self,
        scope: Scope,
        record: SnapshotRecord,
        restored_layers: &[String],
    ) -> MetaResult<Option<SnapshotEntry>> {
        record.validate().map_err(MetaError::invalid)?;
        if record.snapshot_type != SnapshotPlacement::Distributed {
            return Err(MetaError::invalid(
                "promotion requires Distributed placement",
            ));
        }
        let relations = collect_snapshot_relations(&record)?;
        let snapshot_id = record.id.to_string();
        loop {
            let mut tx = self.database.begin("begin snapshot promotion").await?;
            let mut lock = Sql::new(format!(
                "SELECT {COLS} FROM snapshots s WHERE s.snapshot_id = $1"
            ))
            .bind(&record.id);
            push_owned(&mut lock, scope);
            let Some(row) = tx
                .fetch_optional(lock.for_update())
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
                if entry.alias != record.alias {
                    return Err(MetaError::SnapshotConflict { id: record.id });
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
                    .bind(&record.id)
                    .bind(record.alias.as_ref().map(AsRef::as_ref))
                    .bind(record.updated_at_unix_ms),
                )
                .await;
            if let Err(error) = updated {
                tx.rollback("abort conflicting promotion").await?;
                if is_unique_violation(&error) {
                    let row = self
                        .database
                        .fetch_one(alias_lookup_sql(entry.team.id, record.alias.as_ref()))
                        .await
                        .meta_err("read conflicting promotion alias")?;
                    return Err(alias_conflict(row, record.id)?);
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
            entry.alias = record.alias;
            entry.placement = Some(SnapshotPlacement::Distributed);
            entry.owner_node_id = None;
            entry.updated_at_unix_ms = record.updated_at_unix_ms;
            tx.commit("commit snapshot promotion").await?;
            return Ok(Some(entry));
        }
    }

    /// Retire an active snapshot owned by the scope and release its alias.
    /// Unknown, foreign, or already-retired IDs are no-ops.
    pub async fn retire_snapshot(&self, scope: Scope, id: SnapshotId) -> MetaResult<()> {
        let mut q = Sql::new(
            "UPDATE snapshots
             SET state = 'retired', alias = NULL, public = FALSE, updated_at = $2
             WHERE snapshot_id = $1 AND state = 'active'",
        )
        .bind(&id)
        .bind(now_unix_ms());
        q.push(" AND team_id = ").push_bind(scope.team());
        self.database.execute(q).await.meta_err("retire snapshot")?;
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

    /// Resolve a snapshot ID, `slug/alias`, or bare alias.
    ///
    /// A scope sees its team's own snapshots and public templates; a bare
    /// alias prefers the team's own snapshot over a public template.
    pub async fn get_snapshot(
        &self,
        scope: Scope,
        reference: &str,
    ) -> MetaResult<Option<SnapshotEntry>> {
        if let Ok(id) = SnapshotId::parse(reference) {
            let mut q = Sql::new(format!(
                "SELECT {COLS} FROM snapshots s WHERE s.snapshot_id = $1"
            ))
            .bind(&id);
            push_visible(&mut q, scope);
            if let Some(row) = self
                .database
                .fetch_optional(q)
                .await
                .meta_err("get snapshot by ID")?
            {
                return decode_snapshot(row).map(Some);
            }
        }
        let (namespace, alias) = match reference.split_once('/') {
            Some((slug, alias)) => (
                Some(TeamSlug::parse(slug).map_err(|e| MetaError::invalid(e.to_string()))?),
                alias,
            ),
            None => (None, reference),
        };
        let alias = SnapshotAlias::parse(alias).map_err(|e| MetaError::invalid(e.to_string()))?;
        let team = scope.team();
        let mut q = Sql::new(format!("SELECT {COLS} FROM snapshots s WHERE s.alias = $1"))
            .bind(alias.as_ref());
        if let Some(slug) = &namespace {
            q.push(" AND s.team_id = (SELECT team_id FROM teams WHERE slug = ")
                .push_bind(slug.as_ref())
                .push(")");
        }
        push_visible(&mut q, scope);
        q.push(" ORDER BY CASE WHEN s.team_id = ")
            .push_bind(team)
            .push(" THEN 0 ELSE 1 END LIMIT 1");
        self.database
            .fetch_optional(q)
            .await
            .meta_err("get snapshot by alias")?
            .map(decode_snapshot)
            .transpose()
    }

    /// List the templates owned by the scope: its published templates and its
    /// retained builds that have no published snapshot.
    pub async fn list_templates(
        &self,
        scope: Scope,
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
                FROM snapshots s
                WHERE s.state = 'active' AND s.source_kind = 'template' AND NOT s.internal"
        ));
        push_owned(&mut q, scope);
        // A build row has no owner slug and is never public.
        let builds = format!(
            " UNION ALL
                SELECT build_id, NULL, NULL, NULL, NULL, NULL, NULL,
                       created_at, updated_at, team_id, NULL, FALSE, status, target_json
                FROM build_jobs
                WHERE status IN ('waiting', 'building', 'error') AND {kind} = 'template'
                  AND NOT EXISTS (SELECT 1 FROM snapshots WHERE snapshot_id = build_id
                                  AND state = 'active' AND source_kind = 'template')"
        );
        q.push(&builds);
        q.push(" AND team_id = ").push_bind(scope.team());
        q.push(") AS templates WHERE TRUE");
        apply_list_order(&mut q, cursor, limit);
        self.database
            .fetch_all(q)
            .await
            .meta_err("list templates")?
            .into_iter()
            .map(decode_template)
            .collect()
    }

    /// List active snapshots owned by the scope.
    pub async fn list_snapshots(
        &self,
        scope: Scope,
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
            "SELECT {COLS} FROM snapshots s WHERE s.state = 'active' AND NOT s.internal"
        ));
        push_owned(&mut q, scope);
        if let Some(alias) = &filter.alias {
            q.push(" AND s.alias = ").push_bind(alias.as_str());
        }
        if let Some(source) = &filter.source_sandbox_id {
            q.push(" AND s.source_sandbox_id = ")
                .push_bind(source.as_str());
        }
        if let Some(reference) = &filter.snapshot_id_or_alias {
            match SnapshotId::parse(reference) {
                // Keep exact string matching. A canonical ID can also be another
                // snapshot's alias. Look it up separately so both databases can
                // use the primary key and the team's unique alias index.
                Ok(id) if id.to_string() == *reference => {
                    q.push(" AND s.snapshot_id IN (")
                        .push_bind(id)
                        .push(", (SELECT snapshot_id FROM snapshots WHERE team_id = ")
                        .push_bind(scope.team())
                        .push(" AND NOT internal AND alias = ")
                        .push_bind(reference.as_str())
                        .push("))");
                }
                _ => {
                    q.push(" AND s.alias = ").push_bind(reference.as_str());
                }
            }
        }
        if let Some(sources) = &filter.sources {
            // Match the partial predicate of snapshots_active_source_order
            // even with SQLite and PostgreSQL generic prepared plans.
            if matches!(sources.as_slice(), [SnapshotSourceKind::Sandbox]) {
                q.push(" AND s.source_kind = 'sandbox'");
            } else {
                q.push(" AND s.source_kind IN (")
                    .push_in(sources.iter().map(|s| s.as_str()))
                    .push(")");
            }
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

    /// Read a snapshot of any team by ID, for server paths that already hold
    /// the ID: recovery, publication checks, and legacy import. Anything that
    /// is not a snapshot ID reads as missing.
    pub async fn get_snapshot_by_id(&self, reference: &str) -> MetaResult<Option<SnapshotEntry>> {
        let Ok(id) = SnapshotId::parse(reference) else {
            return Ok(None);
        };
        self.database
            .fetch_optional(
                Sql::new(format!(
                    "SELECT {COLS} FROM snapshots s WHERE s.snapshot_id = $1"
                ))
                .bind(&id),
            )
            .await
            .meta_err("get snapshot by ID")?
            .map(decode_snapshot)
            .transpose()
    }

    /// Read an active internal template by ID or alias.
    ///
    /// An internal template is server-owned, such as the BuildKit builder:
    /// every team's builds launch it, but it never resolves through
    /// [`Self::get_snapshot`] or lists for a team, not even its owner.
    pub async fn get_internal_snapshot(
        &self,
        reference: &str,
    ) -> MetaResult<Option<SnapshotEntry>> {
        let q = match SnapshotId::parse(reference) {
            Ok(id) => Sql::new(format!(
                "SELECT {COLS} FROM snapshots s
                 WHERE s.snapshot_id = $1 AND s.internal AND s.state = 'active'"
            ))
            .bind(&id),
            Err(_) => Sql::new(format!(
                "SELECT {COLS} FROM snapshots s
                 WHERE s.alias = $1 AND s.internal AND s.state = 'active'"
            ))
            .bind(reference),
        };
        self.database
            .fetch_optional(q)
            .await
            .meta_err("get internal template")?
            .map(decode_snapshot)
            .transpose()
    }

    /// Mark an active template owned by `owner` as internal under `alias`.
    ///
    /// The alias is unique among internal templates only, so it never competes
    /// with a team's aliases. Returns `false` when `owner` has no such
    /// template, and [`MetaError::AliasConflict`] when another internal
    /// template already holds the alias.
    pub async fn set_snapshot_internal(
        &self,
        owner: TeamId,
        id: SnapshotId,
        alias: &str,
    ) -> MetaResult<bool> {
        let alias = SnapshotAlias::parse(alias).map_err(|e| MetaError::invalid(e.to_string()))?;
        let mut tx = self.database.begin("begin internal template mark").await?;
        let updated = tx
            .execute(
                Sql::new(
                    "UPDATE snapshots
                     SET internal = TRUE, public = TRUE, alias = $3, updated_at = $4
                     WHERE snapshot_id = $1 AND team_id = $2
                       AND state = 'active' AND source_kind = 'template'",
                )
                .bind(&id)
                .bind(owner)
                .bind(alias.as_ref())
                .bind(now_unix_ms()),
            )
            .await;
        match updated {
            Ok(0) => {
                tx.rollback("abort missing internal template").await?;
                return Ok(false);
            }
            Ok(_) => {}
            Err(error) => {
                tx.rollback("abort conflicting internal template").await?;
                if is_unique_violation(&error) {
                    let row = self
                        .database
                        .fetch_one(
                            Sql::new(
                                "SELECT snapshot_id, alias FROM snapshots
                                 WHERE internal AND alias = $1",
                            )
                            .bind(alias.as_ref()),
                        )
                        .await
                        .meta_err("read conflicting internal alias")?;
                    return Err(alias_conflict(row, id)?);
                }
                return Err(MetaError::backend("mark internal template", error));
            }
        }
        tx.commit("commit internal template mark").await?;
        Ok(true)
    }

    /// Publish or unpublish an active template owned by `owner`.
    ///
    /// Returns `None` when `owner` has no such template. A public alias must be
    /// unique across teams, so publishing fails with [`MetaError::AliasConflict`]
    /// when another public template already holds it.
    pub async fn set_snapshot_public(
        &self,
        owner: TeamId,
        id: SnapshotId,
        public: bool,
    ) -> MetaResult<Option<SnapshotEntry>> {
        let mut tx = self.database.begin("begin template publication").await?;
        let updated = tx
            .execute(
                Sql::new(
                    "UPDATE snapshots SET public = $3, updated_at = $4
                     WHERE snapshot_id = $1 AND team_id = $2
                       AND state = 'active' AND source_kind = 'template'",
                )
                .bind(&id)
                .bind(owner)
                .bind(public)
                .bind(now_unix_ms()),
            )
            .await;
        match updated {
            Ok(0) => {
                tx.rollback("abort missing template publication").await?;
                return Ok(None);
            }
            Ok(_) => {}
            Err(error) => {
                tx.rollback("abort conflicting template publication")
                    .await?;
                if is_unique_violation(&error) {
                    let row = self
                        .database
                        .fetch_one(
                            Sql::new(
                                "SELECT snapshot_id, alias FROM snapshots
                                 WHERE public AND NOT internal
                                   AND alias = (SELECT alias FROM snapshots WHERE snapshot_id = $1)",
                            )
                            .bind(&id),
                        )
                        .await
                        .meta_err("read conflicting public alias")?;
                    return Err(alias_conflict(row, id)?);
                }
                return Err(MetaError::backend("publish template", error));
            }
        }
        let row = tx
            .fetch_one(
                Sql::new(format!(
                    "SELECT {COLS} FROM snapshots s WHERE s.snapshot_id = $1"
                ))
                .bind(&id),
            )
            .await
            .meta_err("read published template")?;
        tx.commit("commit template publication").await?;
        decode_snapshot(row).map(Some)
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
