//! Asynchronous build job records for template and imageOnly builds.

use agentenv_domain::{
    is_sha256_digest, BuildErrorReason, BuildJobRecord, BuildJobTransition, BuildStatus,
    BuildTarget, ImageName, ImageTag, Scope, SnapshotId, TeamId,
};

use crate::db::{DbRow, MetaSqlExt, Sql};
use crate::layers::now_unix_ms;
use crate::{MetaError, MetaResult, MetaServer};

const COLS: &str = "build_id, status, owner_node_id, target_json, result_image_digest, error_message, error_step, finished_at, created_at, updated_at, team_id";

/// Maximum age in milliseconds for a `waiting` build job (allocated via
/// `POST /v3/templates` before its builder or step build starts) to count
/// against `concurrent_template_builds`. Matches E2B's abandoned-registration
/// grace window so unstarted jobs do not permanently consume a team's quota.
const WAITING_BUILD_FRESHNESS_MS: i64 = 15 * 60 * 1000;

fn decode_build_job(row: DbRow) -> MetaResult<BuildJobRecord> {
    let step = row.get(6)?;
    Ok(BuildJobRecord {
        build_id: row.snapshot_id(0)?,
        team_id: row.team_id(10)?,
        status: BuildStatus::parse(&row.get::<String>(1)?)
            .map_err(|e| MetaError::backend("decode build status", e))?,
        owner_node_id: row.get(2)?,
        target: serde_json::from_str(&row.get::<String>(3)?)
            .map_err(|e| MetaError::backend("decode build target", e))?,
        result_image_digest: row.get(4)?,
        error_reason: row
            .get::<Option<String>>(5)?
            .map(|message| BuildErrorReason { message, step }),
        finished_at_unix_ms: row.get(7)?,
        created_at_unix_ms: row.get(8)?,
        updated_at_unix_ms: row.get(9)?,
    })
}

impl MetaServer {
    pub async fn create_build_job(
        &self,
        owner: TeamId,
        build_id: &SnapshotId,
        target: &BuildTarget,
    ) -> MetaResult<BuildJobRecord> {
        if let BuildTarget::Image { name, tags } = target {
            let parsed = ImageName::parse(name).map_err(|e| MetaError::invalid(e.to_string()))?;
            if tags.is_empty() {
                return Err(MetaError::invalid("image build requires at least one tag"));
            }
            for tag in tags {
                ImageTag::new(&parsed, tag).map_err(|e| MetaError::invalid(e.to_string()))?;
            }
        }
        let target_json = serde_json::to_string(target)
            .map_err(|e| MetaError::backend("encode build target", e))?;
        let now = now_unix_ms();
        let mut tx = self.database.begin("begin create build job").await?;

        let limit_row = tx
            .fetch_optional(
                Sql::new("SELECT concurrent_template_builds FROM teams WHERE team_id = $1")
                    .bind(owner)
                    .for_update(),
            )
            .await
            .meta_err("read team concurrent template build limit")?;
        if let Some(raw_limit) = limit_row
            .map(|row| row.get::<Option<i64>>(0))
            .transpose()?
            .flatten()
        {
            let limit = u64::try_from(raw_limit)
                .map_err(|e| MetaError::backend("decode concurrent template build limit", e))?;
            let waiting_cutoff = now.saturating_sub(WAITING_BUILD_FRESHNESS_MS);
            let active_row = tx
                .fetch_one(
                    Sql::new(
                        "SELECT COUNT(*) FROM build_jobs
                         WHERE team_id = $1
                           AND (
                               status = 'building'
                               OR (status = 'waiting' AND created_at >= $2)
                           )",
                    )
                    .bind(owner)
                    .bind(waiting_cutoff),
                )
                .await
                .meta_err("count active team build jobs")?;
            let active = u64::try_from(active_row.get::<i64>(0)?)
                .map_err(|e| MetaError::backend("decode active build count", e))?;
            if active >= limit {
                tx.rollback("rollback rate-limited build job").await?;
                return Err(MetaError::BuildConcurrencyLimitReached { limit });
            }
        }

        let inserted = tx
            .execute(
                Sql::new(
                    "INSERT INTO build_jobs (build_id, status, target_json, created_at, updated_at, team_id)
                     VALUES ($1, 'waiting', $2, $3, $3, $4)
                     ON CONFLICT (build_id) DO NOTHING",
                )
                .bind(build_id)
                .bind(&target_json)
                .bind(now)
                .bind(owner),
            )
            .await
            .meta_err("insert build job")?;
        if inserted == 0 {
            tx.rollback("rollback conflicting build job").await?;
            return Err(MetaError::BuildConflict {
                id: build_id.clone(),
            });
        }
        tx.commit("commit create build job").await?;
        Ok(BuildJobRecord::waiting(
            build_id.clone(),
            owner,
            target.clone(),
            now,
        ))
    }

    pub async fn get_build_job(
        &self,
        scope: Scope,
        build_id: &SnapshotId,
    ) -> MetaResult<Option<BuildJobRecord>> {
        let mut q =
            Sql::new(format!("SELECT {COLS} FROM build_jobs WHERE build_id = $1")).bind(build_id);
        q.push(" AND team_id = ").push_bind(scope.team());
        self.database
            .fetch_optional(q)
            .await
            .meta_err("get build job")?
            .map(decode_build_job)
            .transpose()
    }

    /// Read a build job of any team by ID, for server paths that already hold
    /// the ID: build cleanup and legacy import.
    pub async fn get_build_job_by_id(
        &self,
        build_id: &SnapshotId,
    ) -> MetaResult<Option<BuildJobRecord>> {
        self.database
            .fetch_optional(
                Sql::new(format!("SELECT {COLS} FROM build_jobs WHERE build_id = $1"))
                    .bind(build_id),
            )
            .await
            .meta_err("get build job by ID")?
            .map(decode_build_job)
            .transpose()
    }

    pub async fn list_building_jobs(&self, owner_node_id: &str) -> MetaResult<Vec<BuildJobRecord>> {
        if owner_node_id.is_empty() {
            return Ok(Vec::new());
        }
        self.database
            .fetch_all(
                Sql::new(format!(
                    "SELECT {COLS} FROM build_jobs WHERE status = 'building' AND owner_node_id = $1"
                ))
                .bind(owner_node_id),
            )
            .await
            .meta_err("list building jobs")?
            .into_iter()
            .map(decode_build_job)
            .collect()
    }

    pub async fn update_build_job(
        &self,
        build_id: &SnapshotId,
        transition: BuildJobTransition,
    ) -> MetaResult<Option<BuildJobRecord>> {
        let now = now_unix_ms();
        let (sql, ctx) = match &transition {
            BuildJobTransition::Start { owner_node_id } => {
                let owner = owner_node_id
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty());
                (
                    Sql::new(format!(
                        "UPDATE build_jobs SET status = 'building', owner_node_id = $2, updated_at = $3
                         WHERE build_id = $1 AND status = 'waiting' RETURNING {COLS}"
                    ))
                    .bind(build_id)
                    .bind(owner)
                    .bind(now),
                    "start build job",
                )
            }
            BuildJobTransition::Finish { image_digest } => {
                if let Some(digest) = image_digest.as_deref() {
                    if !is_sha256_digest(digest) {
                        return Err(MetaError::invalid(format!(
                            "invalid result image digest '{digest}'"
                        )));
                    }
                }
                (
                    Sql::new(format!(
                        "UPDATE build_jobs
                         SET status = 'ready', owner_node_id = NULL,
                             result_image_digest = COALESCE($2, result_image_digest),
                             error_message = NULL, error_step = NULL,
                             finished_at = COALESCE(finished_at, $3), updated_at = $3
                         WHERE build_id = $1 AND status IN ('waiting', 'building') RETURNING {COLS}"
                    ))
                    .bind(build_id)
                    .bind(image_digest.as_deref())
                    .bind(now),
                    "finish build job",
                )
            }
            BuildJobTransition::Fail { reason } => (
                Sql::new(format!(
                    "UPDATE build_jobs
                     SET status = 'error', owner_node_id = NULL,
                         error_message = $2, error_step = $3, finished_at = $4, updated_at = $4
                     WHERE build_id = $1 AND status IN ('waiting', 'building') RETURNING {COLS}"
                ))
                .bind(build_id)
                .bind(reason.message.as_str())
                .bind(reason.step.as_deref())
                .bind(now),
                "fail build job",
            ),
        };
        self.database
            .fetch_optional(sql)
            .await
            .meta_err(ctx)?
            .map(decode_build_job)
            .transpose()
    }

    pub async fn delete_build_job(&self, build_id: &SnapshotId) -> MetaResult<bool> {
        let deleted = self
            .database
            .execute(
                Sql::new("DELETE FROM build_jobs WHERE build_id = $1 AND status <> 'building'")
                    .bind(build_id),
            )
            .await
            .meta_err("delete build job")?;
        if deleted > 0 {
            return Ok(true);
        }
        let exists = self
            .database
            .fetch_optional(Sql::new("SELECT 1 FROM build_jobs WHERE build_id = $1").bind(build_id))
            .await
            .meta_err("check build job state")?
            .is_some();
        if exists {
            return Err(MetaError::BuildConflict {
                id: build_id.clone(),
            });
        }
        Ok(false)
    }
}
