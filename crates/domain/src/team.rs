//! Tenant identity: teams and the visibility scope of catalog reads.

use std::fmt;
use std::num::NonZeroI64;

use anyhow::{bail, Result};
use serde::{Deserialize, Serialize};

/// Auto-incremented positive identifier of a team that owns sandboxes and catalog resources.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
#[serde(transparent)]
pub struct TeamId(NonZeroI64);

/// Built-in team seeded by the tenancy migration (`1`). It owns every resource
/// that predates tenancy, and the deployment's admin key acts as it by default.
/// It is an admin team only while `teams.is_admin` says so, like any other team.
pub const DEFAULT_TEAM_ID: TeamId = match NonZeroI64::new(1) {
    Some(id) => TeamId(id),
    None => unreachable!(),
};
pub const DEFAULT_TEAM_SLUG: &str = "admin";

impl<'de> Deserialize<'de> for TeamId {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        Self::new(i64::deserialize(deserializer)?).map_err(serde::de::Error::custom)
    }
}

impl TeamId {
    pub fn new(id: i64) -> Result<Self> {
        if id <= 0 {
            bail!("invalid team ID '{id}': must be a positive integer");
        }
        Ok(Self(NonZeroI64::new(id).expect("checked positive")))
    }

    pub const fn get(self) -> i64 {
        self.0.get()
    }

    pub fn parse(input: &str) -> Result<Self> {
        let id: i64 = input
            .parse()
            .map_err(|e| anyhow::anyhow!("invalid team ID '{input}': {e}"))?;
        Self::new(id)
    }
}

impl fmt::Display for TeamId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// Immutable, human-readable team namespace used in `slug/alias` references.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
pub struct TeamSlug(String);

impl<'de> Deserialize<'de> for TeamSlug {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        Self::parse(&String::deserialize(deserializer)?).map_err(serde::de::Error::custom)
    }
}

impl TeamSlug {
    pub const MAX_LEN: usize = 63;

    /// Accepts lowercase ASCII letters, digits, and inner hyphens.
    pub fn parse(input: &str) -> Result<Self> {
        let bytes = input.as_bytes();
        if bytes.is_empty()
            || bytes.len() > Self::MAX_LEN
            || !bytes
                .iter()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'-')
            || bytes[0] == b'-'
            || bytes[bytes.len() - 1] == b'-'
        {
            bail!(
                "team slug must be 1-{} lowercase letters, digits, or inner hyphens, got: {input}",
                Self::MAX_LEN
            );
        }
        Ok(Self(input.to_owned()))
    }

    pub fn default_team() -> Self {
        Self(DEFAULT_TEAM_SLUG.to_owned())
    }
}

impl fmt::Display for TeamSlug {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl AsRef<str> for TeamSlug {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

/// A team's identity as shown alongside resources it owns.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct TeamRef {
    pub id: TeamId,
    pub slug: TeamSlug,
}

impl TeamRef {
    pub fn default_team() -> Self {
        Self {
            id: DEFAULT_TEAM_ID,
            slug: TeamSlug::default_team(),
        }
    }

    /// The catalog scope of this team.
    pub fn scope(&self) -> Scope {
        Scope(self.id)
    }
}

/// Visibility of catalog reads and writes: one team's own resources and,
/// where a resource kind supports it, public ones.
///
/// A scope is always one team's. A request's scope is that of the team it
/// authenticated as ([`TeamRef::scope`]); server code that acts on a record
/// it already holds takes the scope of the record's owner
/// ([`Scope::of_owner`]). No scope spans teams: server paths that must read
/// a resource of any team do so by ID, through dedicated catalog methods.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Scope(TeamId);

impl Scope {
    /// The built-in team's scope, for pre-tenancy and server-owned resources.
    pub const DEFAULT_TEAM: Self = Self(DEFAULT_TEAM_ID);

    /// The scope of the team that owns a record the server already holds,
    /// such as a sandbox, a volume, or a build job. Never derive it from
    /// request input; a request's scope comes from its authenticated team.
    pub const fn of_owner(team: TeamId) -> Self {
        Self(team)
    }

    pub const fn team(self) -> TeamId {
        self.0
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TeamRecord {
    pub id: TeamId,
    pub slug: TeamSlug,
    pub name: String,
    pub is_admin: bool,
    pub is_banned: bool,
    pub blocked_reason: Option<String>,
    pub created_at_unix_ms: i64,
    pub updated_at_unix_ms: i64,
}

impl TeamRecord {
    pub fn team_ref(&self) -> TeamRef {
        TeamRef {
            id: self.id,
            slug: self.slug.clone(),
        }
    }
}

/// Fields a team update may change; `None` leaves the field unchanged.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TeamUpdate {
    pub name: Option<String>,
    /// Banning sets `blocked_reason`; unbanning clears it.
    pub ban: Option<TeamBan>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum TeamBan {
    Banned { reason: Option<String> },
    Active,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_team_id_is_the_seeded_first_id() {
        assert_eq!(DEFAULT_TEAM_ID.get(), 1);
        assert_eq!(DEFAULT_TEAM_ID.to_string(), "1");
        assert_eq!(TeamId::parse("1").unwrap(), DEFAULT_TEAM_ID);
        assert_eq!(serde_json::to_string(&DEFAULT_TEAM_ID).unwrap(), "1");
        assert_eq!(
            serde_json::from_str::<TeamId>("1").unwrap(),
            DEFAULT_TEAM_ID
        );
        for invalid in ["0", "-1", "", "admin"] {
            assert!(TeamId::parse(invalid).is_err(), "{invalid:?} should fail");
        }
        for invalid_json in ["0", "-1", r#""1""#] {
            assert!(
                serde_json::from_str::<TeamId>(invalid_json).is_err(),
                "{invalid_json} should fail"
            );
        }
        assert_eq!(TeamSlug::default_team().as_ref(), DEFAULT_TEAM_SLUG);
    }

    #[test]
    fn slug_accepts_lowercase_names_with_inner_hyphens() {
        for slug in ["a", "team-a", "t0", "x".repeat(TeamSlug::MAX_LEN).as_str()] {
            TeamSlug::parse(slug).unwrap();
        }
        for slug in [
            "",
            "-a",
            "a-",
            "Team",
            "a_b",
            "a/b",
            "x".repeat(TeamSlug::MAX_LEN + 1).as_str(),
        ] {
            assert!(
                TeamSlug::parse(slug).is_err(),
                "{slug:?} should be rejected"
            );
        }
        assert!(serde_json::from_str::<TeamSlug>(r#""Bad""#).is_err());
    }
}
