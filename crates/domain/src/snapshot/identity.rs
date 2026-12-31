use std::{fmt, fmt::Display};

use anyhow::{bail, Result};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
/// Stable identifier for a committed snapshot.
/// Inner type is `Uuid`: Display/serde output is always lowercase-hyphenated.
/// Snapshot directory names on disk must match; uppercase IDs from external
/// tools or manual edits will cause lookup misses in the PosixFs backend.
pub struct SnapshotId(pub(crate) Uuid);

impl SnapshotId {
    pub fn from_uuid(uuid: Uuid) -> Self {
        Self(uuid)
    }

    pub fn as_uuid(&self) -> &Uuid {
        &self.0
    }

    pub fn generate() -> Self {
        Self(Uuid::now_v7())
    }

    /// Parses a UUID string as a snapshot ID.
    pub fn parse(input: &str) -> Result<Self> {
        let uuid = Uuid::parse_str(input)
            .map_err(|e| anyhow::anyhow!("invalid snapshot ID '{}': {e}", input))?;
        Ok(Self(uuid))
    }

    /// Returns the max-UUID sentinel used exclusively for open-ended pagination cursors.
    pub fn max() -> Self {
        Self(Uuid::max())
    }
}

impl Display for SnapshotId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl std::str::FromStr for SnapshotId {
    type Err = anyhow::Error;

    fn from_str(value: &str) -> Result<Self> {
        Self::parse(value)
    }
}

impl TryFrom<&str> for SnapshotId {
    type Error = anyhow::Error;

    fn try_from(value: &str) -> Result<Self> {
        value.parse()
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
/// Human-readable alias that can point to a committed snapshot.
pub struct SnapshotAlias(pub(crate) String);

impl<'de> Deserialize<'de> for SnapshotAlias {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let raw = String::deserialize(deserializer)?;
        Self::parse(&raw).map_err(serde::de::Error::custom)
    }
}

impl SnapshotAlias {
    /// Parses and validates a user-provided snapshot alias.
    pub fn parse(input: &str) -> Result<Self> {
        if input.is_empty() {
            bail!("snapshot alias cannot be empty");
        }
        if !input
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
        {
            bail!("snapshot alias only supports ASCII letters, digits, hyphens, and underscores, got: {input}");
        }
        Ok(Self(input.to_string()))
    }
}

impl Display for SnapshotAlias {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl AsRef<str> for SnapshotAlias {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

#[cfg(test)]
mod tests {
    use super::{SnapshotAlias, SnapshotId};

    #[test]
    fn alias_parse_accepts_valid_chars() {
        let parsed = SnapshotAlias::parse("alias_1-ok").expect("alias should parse");
        assert_eq!(parsed.0, "alias_1-ok");
    }

    #[test]
    fn alias_parse_rejects_invalid_chars() {
        let err = SnapshotAlias::parse("bad alias").expect_err("alias with spaces should fail");
        assert!(err.to_string().contains("only supports"));
        assert!(serde_json::from_str::<SnapshotAlias>(r#""bad alias""#).is_err());
        assert!(serde_json::from_str::<SnapshotAlias>(r#""""#).is_err());
        let ok: SnapshotAlias = serde_json::from_str(r#""alias_1-ok""#).unwrap();
        assert_eq!(ok.as_ref(), "alias_1-ok");
    }

    #[test]
    fn snapshot_id_parse_accepts_valid_uuid_v7() {
        let id = SnapshotId::generate();
        let raw = id.to_string();
        let parsed = SnapshotId::parse(&raw).expect("generated UUID v7 should parse");
        assert_eq!(parsed.to_string(), raw);
        assert_eq!(SnapshotId::try_from(raw.as_str()).unwrap(), id);
    }

    #[test]
    fn snapshot_id_parse_accepts_uuid_v4() {
        SnapshotId::parse("550e8400-e29b-41d4-a716-446655440000")
            .expect("UUID v4 should be accepted");
    }
}
