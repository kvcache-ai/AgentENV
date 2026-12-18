//! Teams that own catalog resources.

use agentenv_domain::{TeamBan, TeamId, TeamRecord, TeamRef, TeamSlug, TeamUpdate};

use crate::db::{is_check_violation, is_unique_violation, DbRow, MetaSqlExt, Sql};
use crate::layers::now_unix_ms;
use crate::{MetaError, MetaResult, MetaServer};

const TEAM_COLS: &str =
    "team_id, slug, name, is_admin, is_banned, blocked_reason, created_at, updated_at";

fn decode_slug(value: String) -> MetaResult<TeamSlug> {
    TeamSlug::parse(&value).map_err(|e| MetaError::backend("decode team slug", e))
}

fn decode_team(row: DbRow) -> MetaResult<TeamRecord> {
    Ok(TeamRecord {
        id: row.team_id(0)?,
        slug: decode_slug(row.get(1)?)?,
        name: row.get(2)?,
        is_admin: row.get(3)?,
        is_banned: row.get(4)?,
        blocked_reason: row.get(5)?,
        created_at_unix_ms: row.get(6)?,
        updated_at_unix_ms: row.get(7)?,
    })
}

fn require_name(name: &str) -> MetaResult<()> {
    if name.trim().is_empty() {
        return Err(MetaError::invalid("team name cannot be empty"));
    }
    Ok(())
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
        require_name(&name)?;
        let now = now_unix_ms();
        let row = self
            .database
            .fetch_one(
                Sql::new(
                    "INSERT INTO teams (slug, name, created_at, updated_at)
                     VALUES ($1, $2, $3, $3)
                     RETURNING team_id",
                )
                .bind(slug.as_ref())
                .bind(&name)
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
            is_admin: false,
            is_banned: false,
            blocked_reason: None,
            created_at_unix_ms: now,
            updated_at_unix_ms: now,
        })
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
        let banning = matches!(update.ban, Some(TeamBan::Banned { .. }));
        let mut q = Sql::new("UPDATE teams SET updated_at = $1").bind(now_unix_ms());
        if let Some(name) = update.name {
            q.push(", name = ").push_bind(name);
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
                if banning && is_check_violation(&error) {
                    MetaError::invalid("an admin team cannot be banned")
                } else {
                    MetaError::backend("update team", error)
                }
            })?
            .map(decode_team)
            .transpose()
    }
}
