//! Teams, their API keys, and per-team limits.

use agentenv_domain::{
    ApiKeyHash, ApiKeyIdentity, ApiKeyRecord, NewApiKey, TeamBan, TeamId, TeamLimits, TeamRecord,
    TeamRef, TeamSlug, TeamUpdate, TeamUpsert,
};
use uuid::Uuid;

use crate::db::{
    is_check_violation, is_foreign_key_violation, is_unique_violation, DbRow, MetaSqlExt, Sql,
};
use crate::layers::now_unix_ms;
use crate::{MetaError, MetaResult, MetaServer};

const TEAM_COLS: &str =
    "team_id, slug, name, email, is_admin, is_banned, blocked_reason, created_at, updated_at";
const KEY_COLS: &str =
    "key_id, team_id, name, mask_prefix, mask_suffix, value_length, created_at, last_used_at";

fn decode_slug(value: String) -> MetaResult<TeamSlug> {
    TeamSlug::parse(&value).map_err(|e| MetaError::backend("decode team slug", e))
}

fn decode_team(row: DbRow) -> MetaResult<TeamRecord> {
    Ok(TeamRecord {
        id: row.team_id(0)?,
        slug: decode_slug(row.get(1)?)?,
        name: row.get(2)?,
        email: row.get(3)?,
        is_admin: row.get(4)?,
        is_banned: row.get(5)?,
        blocked_reason: row.get(6)?,
        created_at_unix_ms: row.get(7)?,
        updated_at_unix_ms: row.get(8)?,
    })
}

fn decode_key(row: DbRow) -> MetaResult<ApiKeyRecord> {
    Ok(ApiKeyRecord {
        id: row.uuid(0)?,
        team_id: row.team_id(1)?,
        name: row.get(2)?,
        mask_prefix: row.get(3)?,
        mask_suffix: row.get(4)?,
        value_length: u32::try_from(row.get::<i64>(5)?)
            .map_err(|e| MetaError::backend("decode API key length", e))?,
        created_at_unix_ms: row.get(6)?,
        last_used_at_unix_ms: row.get(7)?,
    })
}

fn require_name(name: &str) -> MetaResult<()> {
    if name.trim().is_empty() {
        return Err(MetaError::invalid("team name cannot be empty"));
    }
    if name.chars().count() > 255 {
        return Err(MetaError::invalid("team name cannot exceed 255 characters"));
    }
    Ok(())
}

fn validate_email(email: &str) -> MetaResult<()> {
    if email.chars().count() > 255 {
        return Err(MetaError::invalid(
            "team email cannot exceed 255 characters",
        ));
    }
    Ok(())
}

fn limit_to_sql(name: &str, value: Option<u64>) -> MetaResult<Option<i64>> {
    value
        .map(|limit| match i64::try_from(limit) {
            Ok(limit) if limit > 0 => Ok(limit),
            _ => Err(MetaError::invalid(format!(
                "{name} must be a positive 64-bit integer"
            ))),
        })
        .transpose()
}

fn limit_from_sql(value: Option<i64>) -> MetaResult<Option<u64>> {
    value
        .map(|limit| u64::try_from(limit).map_err(|e| MetaError::backend("decode team limit", e)))
        .transpose()
}

fn missing_team(error: &sqlx::Error, team: TeamId) -> Option<MetaError> {
    is_foreign_key_violation(error)
        .then(|| MetaError::invalid(format!("team '{team}' does not exist")))
}

impl MetaServer {
    /// Resolves the immutable slug of an existing team.
    pub(crate) async fn team_ref(&self, id: TeamId) -> MetaResult<TeamRef> {
        let row = self
            .database
            .fetch_optional(Sql::new("SELECT slug FROM teams WHERE team_id = $1").bind(id))
            .await
            .meta_err("read team slug")?
            .ok_or_else(|| MetaError::invalid(format!("team '{id}' does not exist")))?;
        Ok(TeamRef {
            id,
            slug: decode_slug(row.get(0)?)?,
        })
    }

    pub async fn create_team(&self, slug: TeamSlug, name: String) -> MetaResult<TeamRecord> {
        self.create_team_with_email(slug, name, String::new()).await
    }

    pub async fn create_team_with_email(
        &self,
        slug: TeamSlug,
        name: String,
        email: String,
    ) -> MetaResult<TeamRecord> {
        require_name(&name)?;
        validate_email(&email)?;
        let now = now_unix_ms();
        let row = self
            .database
            .fetch_one(
                Sql::new(
                    "INSERT INTO teams (slug, name, email, created_at, updated_at)
                     VALUES ($1, $2, $3, $4, $4)
                     RETURNING team_id",
                )
                .bind(slug.as_ref())
                .bind(&name)
                .bind(&email)
                .bind(now),
            )
            .await
            .map_err(|error| {
                if is_unique_violation(&error) {
                    MetaError::TeamConflict {
                        slug: slug.to_string(),
                    }
                } else {
                    MetaError::backend("create team", error)
                }
            })?;
        let id = row.team_id(0)?;
        Ok(TeamRecord {
            id,
            slug,
            name,
            email,
            is_admin: false,
            is_banned: false,
            blocked_reason: None,
            created_at_unix_ms: now,
            updated_at_unix_ms: now,
        })
    }

    /// Creates or reconciles `id` with `upsert`, returning `(team, created)`.
    /// An existing team's `slug` is immutable because `slug/alias` template
    /// references resolve against `teams.slug`.
    pub async fn upsert_team(
        &self,
        id: TeamId,
        upsert: TeamUpsert,
    ) -> MetaResult<(TeamRecord, bool)> {
        require_name(&upsert.name)?;
        validate_email(&upsert.email)?;
        let now = now_unix_ms();
        let slug_conflict = |error: sqlx::Error, op: &'static str| {
            if is_unique_violation(&error) {
                MetaError::TeamConflict {
                    slug: upsert.slug.to_string(),
                }
            } else {
                MetaError::backend(op, error)
            }
        };
        let mut tx = self.database.begin("upsert team").await?;
        if tx.is_postgres() {
            // Take this before INSERT, which itself takes ROW EXCLUSIVE. This
            // serializes explicit IDs with each other and with identity inserts
            // until the sequence has advanced, without blocking ordinary reads.
            tx.execute(Sql::new("LOCK TABLE teams IN SHARE ROW EXCLUSIVE MODE"))
                .await
                .meta_err("lock teams for explicit ID allocation")?;
        }
        let inserted = tx
            .fetch_optional(
                Sql::new(format!(
                    "INSERT INTO teams (team_id, slug, name, email, created_at, updated_at)
                     VALUES ($1, $2, $3, $4, $5, $5)
                     ON CONFLICT (team_id) DO NOTHING
                     RETURNING {TEAM_COLS}"
                ))
                .bind(id)
                .bind(upsert.slug.as_ref())
                .bind(&upsert.name)
                .bind(&upsert.email)
                .bind(now),
            )
            .await
            .map_err(|e| slug_conflict(e, "insert team"))?;
        if let Some(row) = inserted {
            if tx.is_postgres() {
                // Allocated IDs can be ahead of MAX(team_id), even after rollback.
                tx.execute(
                    Sql::new(
                        "SELECT setval(seq::regclass, $1, true)
                         FROM pg_get_serial_sequence('teams', 'team_id') AS seq
                         WHERE $1 > COALESCE(pg_sequence_last_value(seq::regclass), 0)",
                    )
                    .bind(id),
                )
                .await
                .meta_err("advance teams identity sequence")?;
            }
            let team = decode_team(row)?;
            tx.commit("commit inserted team").await?;
            return Ok((team, true));
        }

        let existing = decode_team(
            tx.fetch_one(
                Sql::new(format!("SELECT {TEAM_COLS} FROM teams WHERE team_id = $1"))
                    .bind(id)
                    .for_update(),
            )
            .await
            .meta_err("lock existing team")?,
        )?;
        if existing.slug != upsert.slug {
            return Err(MetaError::invalid(format!(
                "team slug cannot be changed from '{}' to '{}'",
                existing.slug, upsert.slug
            )));
        }

        let row = tx
            .fetch_one(
                Sql::new(format!(
                    "UPDATE teams
                     SET name = $2, email = $3, updated_at = $4
                     WHERE team_id = $1
                     RETURNING {TEAM_COLS}"
                ))
                .bind(id)
                .bind(&upsert.name)
                .bind(&upsert.email)
                .bind(now),
            )
            .await
            .meta_err("update team")?;
        let team = decode_team(row)?;
        tx.commit("commit reconciled team").await?;
        Ok((team, false))
    }

    pub async fn get_team(&self, id: TeamId) -> MetaResult<Option<TeamRecord>> {
        self.database
            .fetch_optional(
                Sql::new(format!("SELECT {TEAM_COLS} FROM teams WHERE team_id = $1")).bind(id),
            )
            .await
            .meta_err("get team")?
            .map(decode_team)
            .transpose()
    }

    pub async fn list_teams(&self) -> MetaResult<Vec<TeamRecord>> {
        self.database
            .fetch_all(Sql::new(format!(
                "SELECT {TEAM_COLS} FROM teams ORDER BY created_at ASC, team_id ASC"
            )))
            .await
            .meta_err("list teams")?
            .into_iter()
            .map(decode_team)
            .collect()
    }

    /// Applies `update` and returns the team, or `None` if it does not exist.
    /// Admin teams cannot be banned.
    pub async fn update_team(
        &self,
        id: TeamId,
        update: TeamUpdate,
    ) -> MetaResult<Option<TeamRecord>> {
        if let Some(name) = &update.name {
            require_name(name)?;
        }
        if let Some(email) = &update.email {
            validate_email(email)?;
        }
        let may_ban_admin =
            matches!(update.ban, Some(TeamBan::Banned { .. })) || update.is_admin == Some(true);
        let mut q = Sql::new("UPDATE teams SET updated_at = $1").bind(now_unix_ms());
        if let Some(name) = update.name {
            q.push(", name = ").push_bind(name);
        }
        if let Some(email) = update.email {
            q.push(", email = ").push_bind(email);
        }
        if let Some(is_admin) = update.is_admin {
            q.push(", is_admin = ").push_bind(is_admin);
        }
        match update.ban {
            Some(TeamBan::Banned { reason }) => {
                q.push(", is_banned = ")
                    .push_bind(true)
                    .push(", blocked_reason = ")
                    .push_bind(reason);
            }
            Some(TeamBan::Active) => {
                q.push(", is_banned = ")
                    .push_bind(false)
                    .push(", blocked_reason = NULL");
            }
            None => {}
        }
        q.push(" WHERE team_id = ").push_bind(id);
        q.push(" RETURNING ").push(TEAM_COLS);
        self.database
            .fetch_optional(q)
            .await
            .map_err(|error| {
                if may_ban_admin && is_check_violation(&error) {
                    MetaError::invalid("an admin team cannot be banned")
                } else {
                    MetaError::backend("update team", error)
                }
            })?
            .map(decode_team)
            .transpose()
    }

    /// Stores a newly issued key. The caller keeps the raw key; only its hash is persisted.
    pub async fn create_api_key(&self, key: NewApiKey) -> MetaResult<ApiKeyRecord> {
        let value_length = i64::from(key.value_length);
        let now = now_unix_ms();
        self.database
            .execute(
                Sql::new(
                    "INSERT INTO team_api_keys (key_id, team_id, key_hash, name, mask_prefix, mask_suffix, value_length, created_at)
                     VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
                )
                .bind(key.id)
                .bind(key.team_id)
                .bind(key.hash.as_str())
                .bind(&key.name)
                .bind(&key.mask_prefix)
                .bind(&key.mask_suffix)
                .bind(value_length)
                .bind(now),
            )
            .await
            .map_err(|error| {
                missing_team(&error, key.team_id)
                    .unwrap_or_else(|| MetaError::backend("create API key", error))
            })?;
        Ok(ApiKeyRecord {
            id: key.id,
            team_id: key.team_id,
            name: key.name,
            mask_prefix: key.mask_prefix,
            mask_suffix: key.mask_suffix,
            value_length: key.value_length,
            created_at_unix_ms: now,
            last_used_at_unix_ms: None,
        })
    }

    pub async fn list_api_keys(&self, team: TeamId) -> MetaResult<Vec<ApiKeyRecord>> {
        self.database
            .fetch_all(
                Sql::new(format!(
                    "SELECT {KEY_COLS} FROM team_api_keys WHERE team_id = $1
                     ORDER BY created_at ASC, key_id ASC"
                ))
                .bind(team),
            )
            .await
            .meta_err("list API keys")?
            .into_iter()
            .map(decode_key)
            .collect()
    }

    /// Deletes a key of `team`; returns whether it existed.
    pub async fn delete_api_key(&self, team: TeamId, key_id: Uuid) -> MetaResult<bool> {
        let deleted = self
            .database
            .execute(
                Sql::new("DELETE FROM team_api_keys WHERE key_id = $1 AND team_id = $2")
                    .bind(key_id)
                    .bind(team),
            )
            .await
            .meta_err("delete API key")?;
        Ok(deleted > 0)
    }

    /// Finds the team a presented key authenticates as.
    pub async fn resolve_api_key(&self, hash: &ApiKeyHash) -> MetaResult<Option<ApiKeyIdentity>> {
        let Some(row) = self
            .database
            .fetch_optional(
                Sql::new(
                    "SELECT k.key_id, k.team_id, t.slug, t.is_banned, t.is_admin
                     FROM team_api_keys k JOIN teams t ON t.team_id = k.team_id
                     WHERE k.key_hash = $1",
                )
                .bind(hash.as_str()),
            )
            .await
            .meta_err("resolve API key")?
        else {
            return Ok(None);
        };
        Ok(Some(ApiKeyIdentity {
            key_id: row.uuid(0)?,
            team: TeamRef {
                id: row.team_id(1)?,
                slug: decode_slug(row.get(2)?)?,
            },
            team_banned: row.get(3)?,
            team_admin: row.get(4)?,
        }))
    }

    /// Advances a key's `last_used_at`; older timestamps are ignored.
    pub async fn touch_api_key(&self, key_id: Uuid, used_at_unix_ms: i64) -> MetaResult<()> {
        self.database
            .execute(
                Sql::new(
                    "UPDATE team_api_keys SET last_used_at = $2
                     WHERE key_id = $1 AND (last_used_at IS NULL OR last_used_at < $2)",
                )
                .bind(key_id)
                .bind(used_at_unix_ms),
            )
            .await
            .meta_err("touch API key")?;
        Ok(())
    }

    /// Returns the team's limits. An unset limit, like an unknown team, is unlimited.
    pub async fn get_team_limits(&self, team: TeamId) -> MetaResult<TeamLimits> {
        let Some(row) = self
            .database
            .fetch_optional(
                Sql::new(
                    "SELECT max_vcpu, max_ram_mb, max_length_hours FROM teams WHERE team_id = $1",
                )
                .bind(team),
            )
            .await
            .meta_err("get team limits")?
        else {
            return Ok(TeamLimits::default());
        };
        Ok(TeamLimits {
            max_vcpu: limit_from_sql(row.get(0)?)?,
            max_ram_mb: limit_from_sql(row.get(1)?)?,
            max_length_hours: limit_from_sql(row.get(2)?)?,
        })
    }

    /// Replaces the team's limits.
    pub async fn put_team_limits(&self, team: TeamId, limits: TeamLimits) -> MetaResult<()> {
        let updated = self
            .database
            .execute(
                Sql::new(
                    "UPDATE teams
                     SET max_vcpu = $2, max_ram_mb = $3, max_length_hours = $4, updated_at = $5
                     WHERE team_id = $1",
                )
                .bind(team)
                .bind(limit_to_sql("maxVcpu", limits.max_vcpu)?)
                .bind(limit_to_sql("maxRamMb", limits.max_ram_mb)?)
                .bind(limit_to_sql("maxLengthHours", limits.max_length_hours)?)
                .bind(now_unix_ms()),
            )
            .await
            .meta_err("put team limits")?;
        if updated == 0 {
            return Err(MetaError::invalid(format!("team '{team}' does not exist")));
        }
        Ok(())
    }
}
