//! Tenant identity: teams, their API keys and limits, and the visibility scope of catalog reads.

use std::fmt;
use std::num::NonZeroI64;

use anyhow::{bail, Result};
use base64::Engine as _;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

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

/// Records and launches that predate tenancy belong to the default team.
impl Default for TeamId {
    fn default() -> Self {
        DEFAULT_TEAM_ID
    }
}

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
    pub email: String,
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
    pub email: Option<String>,
    /// Banning sets `blocked_reason`; unbanning clears it.
    pub ban: Option<TeamBan>,
    pub is_admin: Option<bool>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum TeamBan {
    Banned { reason: Option<String> },
    Active,
}

/// Per-team resource, concurrency, and API rate limits; `None` means unlimited.
///
/// For `concurrent_sandboxes`, `Some(0)` freezes all new sandbox launches,
/// resumes, and forks ("parked project" semantics), whereas `None` is unlimited.
/// Every other limit requires a positive (`>= 1`) value when set.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TeamLimits {
    pub max_vcpu: Option<u64>,
    pub max_ram_mb: Option<u64>,
    pub max_length_hours: Option<u64>,
    pub concurrent_sandboxes: Option<u64>,
    pub concurrent_template_builds: Option<u64>,
    pub disk_mb: Option<u64>,
    pub api_team_rps_list: Option<u64>,
    pub api_team_rps_delete: Option<u64>,
}

/// Tri-state patch for a nullable team limit.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum LimitPatch {
    /// Leave the stored limit untouched.
    #[default]
    Unchanged,
    /// Clear the limit back to `NULL` (unlimited).
    Clear,
    /// Set the limit to a concrete bound.
    Set(u64),
}

impl LimitPatch {
    pub const fn is_unchanged(self) -> bool {
        matches!(self, Self::Unchanged)
    }

    pub const fn from_option(value: Option<Option<u64>>) -> Self {
        match value {
            None => Self::Unchanged,
            Some(None) => Self::Clear,
            Some(Some(bound)) => Self::Set(bound),
        }
    }
}

/// A partial update to a team's limits.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TeamLimitsUpdate {
    pub max_vcpu: LimitPatch,
    pub max_ram_mb: LimitPatch,
    pub max_length_hours: LimitPatch,
    pub concurrent_sandboxes: LimitPatch,
    pub concurrent_template_builds: LimitPatch,
    pub disk_mb: LimitPatch,
    pub api_team_rps_list: LimitPatch,
    pub api_team_rps_delete: LimitPatch,
}

impl TeamLimitsUpdate {
    pub const fn is_empty(&self) -> bool {
        self.max_vcpu.is_unchanged()
            && self.max_ram_mb.is_unchanged()
            && self.max_length_hours.is_unchanged()
            && self.concurrent_sandboxes.is_unchanged()
            && self.concurrent_template_builds.is_unchanged()
            && self.disk_mb.is_unchanged()
            && self.api_team_rps_list.is_unchanged()
            && self.api_team_rps_delete.is_unchanged()
    }
}

/// Stored digest of a raw API key in E2B's `$sha256$<base64>` form.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ApiKeyHash(String);

impl ApiKeyHash {
    pub fn of(raw_key: &str) -> Self {
        let digest = Sha256::digest(raw_key.as_bytes());
        Self(format!(
            "$sha256${}",
            base64::engine::general_purpose::STANDARD_NO_PAD.encode(digest)
        ))
    }

    pub fn from_stored(value: String) -> Self {
        Self(value)
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// Key material persisted when an API key is issued. The raw key is never stored.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NewApiKey {
    pub id: Uuid,
    pub team_id: TeamId,
    pub name: String,
    pub hash: ApiKeyHash,
    pub mask_prefix: String,
    pub mask_suffix: String,
    pub value_length: u32,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApiKeyRecord {
    pub id: Uuid,
    pub team_id: TeamId,
    pub name: String,
    pub mask_prefix: String,
    pub mask_suffix: String,
    pub value_length: u32,
    pub created_at_unix_ms: i64,
    pub last_used_at_unix_ms: Option<i64>,
}

/// The team an API key authenticates as.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApiKeyIdentity {
    pub key_id: Uuid,
    pub team: TeamRef,
    pub team_banned: bool,
    pub team_admin: bool,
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

    #[test]
    fn api_key_hash_matches_e2b_format() {
        // sha256("abc") = ba7816bf..., base64 without padding.
        assert_eq!(
            ApiKeyHash::of("abc").as_str(),
            "$sha256$ungWv48Bz+pBQUDeXa4iI7ADYaOWF3qctBD/YfIAFa0"
        );
    }
}
