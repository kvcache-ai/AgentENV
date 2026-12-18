#![allow(unused_qualifications)]

use http::HeaderValue;
use validator::Validate;

#[cfg(feature = "server")]
use crate::header;
use crate::{models, types::*};

#[allow(dead_code)]
fn from_validation_error(e: validator::ValidationError) -> validator::ValidationErrors {
    let mut errs = validator::ValidationErrors::new();
    errs.add("na", e);
    errs
}

#[allow(dead_code)]
pub fn check_xss_string(v: &str) -> std::result::Result<(), validator::ValidationError> {
    if ammonia::is_html(v) {
        std::result::Result::Err(validator::ValidationError::new("xss detected"))
    } else {
        std::result::Result::Ok(())
    }
}

#[allow(dead_code)]
pub fn check_xss_vec_string(v: &[String]) -> std::result::Result<(), validator::ValidationError> {
    if v.iter().any(|i| ammonia::is_html(i)) {
        std::result::Result::Err(validator::ValidationError::new("xss detected"))
    } else {
        std::result::Result::Ok(())
    }
}

#[allow(dead_code)]
pub fn check_xss_map_string(
    v: &std::collections::HashMap<String, String>,
) -> std::result::Result<(), validator::ValidationError> {
    if v.keys().any(|k| ammonia::is_html(k)) || v.values().any(|v| ammonia::is_html(v)) {
        std::result::Result::Err(validator::ValidationError::new("xss detected"))
    } else {
        std::result::Result::Ok(())
    }
}

#[allow(dead_code)]
pub fn check_xss_map_nested<T>(
    v: &std::collections::HashMap<String, T>,
) -> std::result::Result<(), validator::ValidationError>
where
    T: validator::Validate,
{
    if v.keys().any(|k| ammonia::is_html(k)) || v.values().any(|v| v.validate().is_err()) {
        std::result::Result::Err(validator::ValidationError::new("xss detected"))
    } else {
        std::result::Result::Ok(())
    }
}

#[allow(dead_code)]
pub fn check_xss_map<T>(
    v: &std::collections::HashMap<String, T>,
) -> std::result::Result<(), validator::ValidationError> {
    if v.keys().any(|k| ammonia::is_html(k)) {
        std::result::Result::Err(validator::ValidationError::new("xss detected"))
    } else {
        std::result::Result::Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct NodesGetQueryParams {
    /// Identifier of the cluster
    #[serde(rename = "clusterID")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cluster_id: Option<uuid::Uuid>,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct NodesNodeIdGetPathParams {
    pub node_id: String,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct NodesNodeIdGetQueryParams {
    /// Identifier of the cluster
    #[serde(rename = "clusterID")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cluster_id: Option<uuid::Uuid>,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct SandboxesGetQueryParams {
    /// Metadata query used to filter the sandboxes (e.g. \"user=abc&app=prod\"). Each key and values must be URL encoded.
    #[serde(rename = "metadata")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub metadata: Option<String>,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct SandboxesMetricsGetQueryParams {
    /// Comma-separated sandbox IDs.
    #[serde(rename = "sandbox_ids")]
    #[validate(length(max = 100))]
    pub sandbox_ids: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct SandboxesSandboxIdConnectPostPathParams {
    pub sandbox_id: String,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct SandboxesSandboxIdCustomExtensionParamsGetPathParams {
    pub sandbox_id: String,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct SandboxesSandboxIdCustomExtensionParamsPatchPathParams {
    pub sandbox_id: String,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct SandboxesSandboxIdDeletePathParams {
    pub sandbox_id: String,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct SandboxesSandboxIdForkPostPathParams {
    pub sandbox_id: String,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct SandboxesSandboxIdGetPathParams {
    pub sandbox_id: String,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct SandboxesSandboxIdMetricsGetPathParams {
    pub sandbox_id: String,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct SandboxesSandboxIdMetricsGetQueryParams {
    /// Unix timestamp in seconds, inclusive.
    #[serde(rename = "start")]
    #[validate(range(min = 0u64))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub start: Option<u64>,
    /// Unix timestamp in seconds, inclusive.
    #[serde(rename = "end")]
    #[validate(range(min = 0u64))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub end: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct SandboxesSandboxIdNetworkPutPathParams {
    pub sandbox_id: String,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct SandboxesSandboxIdPausePostPathParams {
    pub sandbox_id: String,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct SandboxesSandboxIdPausedRetentionPutPathParams {
    pub sandbox_id: String,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct SandboxesSandboxIdRefreshesPostPathParams {
    pub sandbox_id: String,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct SandboxesSandboxIdResumePostPathParams {
    pub sandbox_id: String,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct SandboxesSandboxIdSnapshotsPostPathParams {
    pub sandbox_id: String,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct SandboxesSandboxIdTimeoutPostPathParams {
    pub sandbox_id: String,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct V2SandboxesGetQueryParams {
    /// Metadata query used to filter the sandboxes (e.g. \"user=abc&app=prod\"). Each key and values must be URL encoded.
    #[serde(rename = "metadata")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub metadata: Option<String>,
    /// Filter sandboxes by one or more states
    #[serde(rename = "state")]
    #[serde(default)]
    pub state: Vec<models::SandboxState>,
    /// Sort direction by sandbox start time. Defaults to desc (newest first).
    #[serde(rename = "order")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub order: Option<models::OrderDirection>,
    /// Return sandboxes started at or after this timestamp.
    #[serde(rename = "startedAfter")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub started_after: Option<chrono::DateTime<chrono::Utc>>,
    /// Filter sandboxes by a template ID or alias.
    #[serde(rename = "template")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub template: Option<String>,
    /// Cursor to start the list from
    #[serde(rename = "nextToken")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_token: Option<String>,
    /// Maximum number of items to return per page
    #[serde(rename = "limit")]
    #[validate(range(min = 1u32, max = 100u32))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct V2SandboxesSandboxIdConnectPostPathParams {
    pub sandbox_id: String,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct V2SandboxesSandboxIdLogsGetPathParams {
    pub sandbox_id: String,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct V2SandboxesSandboxIdLogsGetQueryParams {
    /// Starting timestamp of the logs that should be returned in milliseconds
    #[serde(rename = "cursor")]
    #[validate(range(min = 0u64))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cursor: Option<u64>,
    /// Maximum number of logs that should be returned
    #[serde(rename = "limit")]
    #[validate(range(min = 0u32, max = 1000u32))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
    /// Direction of the logs that should be returned
    #[serde(rename = "direction")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub direction: Option<models::LogsDirection>,
    /// Minimum log level to return. Logs below this level are excluded
    #[serde(rename = "level")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub level: Option<models::LogLevel>,
    /// Case-sensitive substring match on log message content
    #[serde(rename = "search")]
    #[validate(length(max = 256))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub search: Option<String>,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct SnapshotsGetQueryParams {
    #[serde(rename = "sandboxID")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sandbox_id: Option<String>,
    /// Filter snapshots by name or ID, optionally tag-qualified (e.g. \"my-snapshot\", \"my-team/my-snapshot\" or \"my-snapshot:v1\").
    #[serde(rename = "name")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// Maximum number of items to return per page
    #[serde(rename = "limit")]
    #[validate(range(min = 1u32, max = 100u32))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
    /// Cursor to start the list from
    #[serde(rename = "nextToken")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_token: Option<String>,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct SnapshotsSnapshotIdDeletePathParams {
    pub snapshot_id: String,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct SnapshotsSnapshotIdDeleteQueryParams {
    /// Optional hint declaring the snapshot's storage type, used only as an optimization. Behavior is undefined if the given type differs from the snapshot's actual type.
    #[serde(rename = "type")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub r#type: Option<models::SnapshotType>,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct SnapshotsSnapshotIdGetPathParams {
    pub snapshot_id: String,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct SnapshotsSnapshotIdPromotePostPathParams {
    pub snapshot_id: String,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct AdminTeamsTeamIdApiKeysApiKeyIdDeletePathParams {
    pub team_id: String,
    pub api_key_id: String,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct AdminTeamsTeamIdApiKeysGetPathParams {
    pub team_id: String,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct AdminTeamsTeamIdApiKeysPostPathParams {
    pub team_id: String,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct UnstableAdminTeamsTeamIdAdminDeletePathParams {
    pub team_id: String,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct UnstableAdminTeamsTeamIdAdminPutPathParams {
    pub team_id: String,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct UnstableAdminTeamsTeamIdBanDeletePathParams {
    pub team_id: String,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct UnstableAdminTeamsTeamIdBanPutPathParams {
    pub team_id: String,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct UnstableAdminTeamsTeamIdGetPathParams {
    pub team_id: String,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct UnstableManagementProjectsProjectIdLimitsPutPathParams {
    pub project_id: String,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct UnstableManagementProjectsProjectIdPutPathParams {
    pub project_id: String,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct UnstableTeamsTeamIdLimitsGetPathParams {
    pub team_id: String,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct TemplatesAliasesAliasGetPathParams {
    pub alias: String,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct TemplatesGetQueryParams {
    #[serde(rename = "teamID")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub team_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct TemplatesTemplateIdBuildsBuildIdBuilderDeletePathParams {
    pub template_id: String,
    pub build_id: String,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct TemplatesTemplateIdBuildsBuildIdBuilderPutPathParams {
    pub template_id: String,
    pub build_id: String,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct TemplatesTemplateIdBuildsBuildIdLogsGetPathParams {
    pub template_id: String,
    pub build_id: String,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct TemplatesTemplateIdBuildsBuildIdLogsGetQueryParams {
    /// Inclusive starting timestamp in milliseconds
    #[serde(rename = "cursor")]
    #[validate(range(min = 0u64, max = 9223372036854775807u64))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cursor: Option<u64>,
    #[serde(rename = "limit")]
    #[validate(range(min = 0u32, max = 100u32))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
    #[serde(rename = "level")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub level: Option<models::LogLevel>,
    #[serde(rename = "direction")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub direction: Option<models::LogsDirection>,
    /// Source of the logs that should be returned from
    #[serde(rename = "source")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source: Option<models::LogsSource>,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct TemplatesTemplateIdBuildsBuildIdStatusGetPathParams {
    pub template_id: String,
    pub build_id: String,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct TemplatesTemplateIdBuildsBuildIdStatusGetQueryParams {
    /// Index of the starting log after level filtering
    #[serde(rename = "logsOffset")]
    #[validate(range(min = 0u32, max = 2147483647u32))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub logs_offset: Option<u32>,
    #[serde(rename = "limit")]
    #[validate(range(min = 0u32, max = 100u32))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
    #[serde(rename = "level")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub level: Option<models::LogLevel>,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct TemplatesTemplateIdDeletePathParams {
    pub template_id: String,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct TemplatesTemplateIdDeleteQueryParams {
    /// Optional hint declaring the snapshot's storage type, used only as an optimization. Behavior is undefined if the given type differs from the snapshot's actual type.
    #[serde(rename = "type")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub r#type: Option<models::SnapshotType>,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct TemplatesTemplateIdGetPathParams {
    pub template_id: String,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct TemplatesTemplateIdGetQueryParams {
    /// Cursor to start the list from
    #[serde(rename = "nextToken")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_token: Option<String>,
    /// Maximum number of items to return per page
    #[serde(rename = "limit")]
    #[validate(range(min = 1u32, max = 100u32))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct TemplatesTemplateIdPatchPathParams {
    pub template_id: String,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct V2TemplatesGetQueryParams {
    #[serde(rename = "teamID")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub team_id: Option<String>,
    /// Cursor to start the list from
    #[serde(rename = "nextToken")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_token: Option<String>,
    /// Maximum number of items to return per page
    #[serde(rename = "limit")]
    #[validate(range(min = 1u32, max = 100u32))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct V2TemplatesTemplateIdBuildsBuildIdPostPathParams {
    pub template_id: String,
    pub build_id: String,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct VolumesGetQueryParams {
    /// Cursor to start the list from
    #[serde(rename = "nextToken")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_token: Option<String>,
    /// Maximum number of items to return per page
    #[serde(rename = "limit")]
    #[validate(range(min = 1u32, max = 100u32))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct VolumesVolumeIdDeletePathParams {
    pub volume_id: String,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct VolumesVolumeIdGetPathParams {
    pub volume_id: String,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct AdminTeam {
    /// ID of the team
    #[serde(rename = "id")]
    #[validate(custom(function = "check_xss_string"))]
    pub id: String,

    /// Contact email recorded on the team
    #[serde(rename = "email")]
    #[validate(custom(function = "check_xss_string"))]
    pub email: String,

    /// Display name of the team
    #[serde(rename = "name")]
    #[validate(custom(function = "check_xss_string"))]
    pub name: String,

    /// Namespace of the team's template names (`slug/alias`)
    #[serde(rename = "slug")]
    #[validate(custom(function = "check_xss_string"))]
    pub slug: String,

    /// Time when the team was created
    #[serde(rename = "createdAt")]
    pub created_at: chrono::DateTime<chrono::Utc>,

    /// Whether the team is blocked
    #[serde(rename = "isBlocked")]
    pub is_blocked: bool,

    /// Whether requests with the team's API keys are rejected
    #[serde(rename = "isBanned")]
    pub is_banned: bool,

    /// Why the team is blocked, if a reason was recorded
    #[serde(rename = "blockedReason")]
    #[validate(custom(function = "check_xss_string"))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub blocked_reason: Option<String>,

    #[serde(rename = "sandboxSchedulingLabels")]
    #[validate(custom(function = "check_xss_vec_string"))]
    pub sandbox_scheduling_labels: Vec<String>,

    #[serde(rename = "clusterId")]
    #[validate(custom(function = "check_xss_string"))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cluster_id: Option<String>,

    #[serde(rename = "clusterName")]
    #[validate(custom(function = "check_xss_string"))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cluster_name: Option<String>,

    /// AgentENV extension. Whether the team's API keys have the admin key's rights.
    #[serde(rename = "isAdmin")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub is_admin: Option<bool>,
}

impl AdminTeam {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new(
        id: String,
        email: String,
        name: String,
        slug: String,
        created_at: chrono::DateTime<chrono::Utc>,
        is_blocked: bool,
        is_banned: bool,
        sandbox_scheduling_labels: Vec<String>,
    ) -> AdminTeam {
        AdminTeam {
            id,
            email,
            name,
            slug,
            created_at,
            is_blocked,
            is_banned,
            blocked_reason: None,
            sandbox_scheduling_labels,
            cluster_id: None,
            cluster_name: None,
            is_admin: None,
        }
    }
}

/// Converts the AdminTeam value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for AdminTeam {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> = vec![
            Some("id".to_string()),
            Some(self.id.to_string()),
            Some("email".to_string()),
            Some(self.email.to_string()),
            Some("name".to_string()),
            Some(self.name.to_string()),
            Some("slug".to_string()),
            Some(self.slug.to_string()),
            // Skipping createdAt in query parameter serialization
            Some("isBlocked".to_string()),
            Some(self.is_blocked.to_string()),
            Some("isBanned".to_string()),
            Some(self.is_banned.to_string()),
            self.blocked_reason.as_ref().map(|blocked_reason| {
                ["blockedReason".to_string(), blocked_reason.to_string()].join(",")
            }),
            Some("sandboxSchedulingLabels".to_string()),
            Some(
                self.sandbox_scheduling_labels
                    .iter()
                    .map(|x| x.to_string())
                    .collect::<Vec<_>>()
                    .join(","),
            ),
            self.cluster_id
                .as_ref()
                .map(|cluster_id| ["clusterId".to_string(), cluster_id.to_string()].join(",")),
            self.cluster_name.as_ref().map(|cluster_name| {
                ["clusterName".to_string(), cluster_name.to_string()].join(",")
            }),
            self.is_admin
                .as_ref()
                .map(|is_admin| ["isAdmin".to_string(), is_admin.to_string()].join(",")),
        ];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a AdminTeam value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for AdminTeam {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {
            pub id: Vec<String>,
            pub email: Vec<String>,
            pub name: Vec<String>,
            pub slug: Vec<String>,
            pub created_at: Vec<chrono::DateTime<chrono::Utc>>,
            pub is_blocked: Vec<bool>,
            pub is_banned: Vec<bool>,
            pub blocked_reason: Vec<String>,
            pub sandbox_scheduling_labels: Vec<Vec<String>>,
            pub cluster_id: Vec<String>,
            pub cluster_name: Vec<String>,
            pub is_admin: Vec<bool>,
        }

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing AdminTeam".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    #[allow(clippy::redundant_clone)]
                    "id" => intermediate_rep.id.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "email" => intermediate_rep.email.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "name" => intermediate_rep.name.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "slug" => intermediate_rep.slug.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "createdAt" => intermediate_rep.created_at.push(
                        <chrono::DateTime<chrono::Utc> as std::str::FromStr>::from_str(val)
                            .map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "isBlocked" => intermediate_rep.is_blocked.push(
                        <bool as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "isBanned" => intermediate_rep.is_banned.push(
                        <bool as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "blockedReason" => intermediate_rep.blocked_reason.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    "sandboxSchedulingLabels" => {
                        return std::result::Result::Err(
                            "Parsing a container in this style is not supported in AdminTeam"
                                .to_string(),
                        );
                    }
                    #[allow(clippy::redundant_clone)]
                    "clusterId" => intermediate_rep.cluster_id.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "clusterName" => intermediate_rep.cluster_name.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "isAdmin" => intermediate_rep.is_admin.push(
                        <bool as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    _ => {
                        return std::result::Result::Err(
                            "Unexpected key while parsing AdminTeam".to_string(),
                        );
                    }
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(AdminTeam {
            id: intermediate_rep
                .id
                .into_iter()
                .next()
                .ok_or_else(|| "id missing in AdminTeam".to_string())?,
            email: intermediate_rep
                .email
                .into_iter()
                .next()
                .ok_or_else(|| "email missing in AdminTeam".to_string())?,
            name: intermediate_rep
                .name
                .into_iter()
                .next()
                .ok_or_else(|| "name missing in AdminTeam".to_string())?,
            slug: intermediate_rep
                .slug
                .into_iter()
                .next()
                .ok_or_else(|| "slug missing in AdminTeam".to_string())?,
            created_at: intermediate_rep
                .created_at
                .into_iter()
                .next()
                .ok_or_else(|| "createdAt missing in AdminTeam".to_string())?,
            is_blocked: intermediate_rep
                .is_blocked
                .into_iter()
                .next()
                .ok_or_else(|| "isBlocked missing in AdminTeam".to_string())?,
            is_banned: intermediate_rep
                .is_banned
                .into_iter()
                .next()
                .ok_or_else(|| "isBanned missing in AdminTeam".to_string())?,
            blocked_reason: intermediate_rep.blocked_reason.into_iter().next(),
            sandbox_scheduling_labels: intermediate_rep
                .sandbox_scheduling_labels
                .into_iter()
                .next()
                .ok_or_else(|| "sandboxSchedulingLabels missing in AdminTeam".to_string())?,
            cluster_id: intermediate_rep.cluster_id.into_iter().next(),
            cluster_name: intermediate_rep.cluster_name.into_iter().next(),
            is_admin: intermediate_rep.is_admin.into_iter().next(),
        })
    }
}

// Methods for converting between header::IntoHeaderValue<AdminTeam> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<AdminTeam>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<AdminTeam>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for AdminTeam - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<AdminTeam> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => {
                match <AdminTeam as std::str::FromStr>::from_str(value) {
                    std::result::Result::Ok(value) => {
                        std::result::Result::Ok(header::IntoHeaderValue(value))
                    }
                    std::result::Result::Err(err) => std::result::Result::Err(format!(
                        r#"Unable to convert header value '{value}' into AdminTeam - {err}"#
                    )),
                }
            }
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

/// AgentENV extension. Optional request body for `PUT /unstable/admin/teams/{teamID}/ban`.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct AdminTeamBanRequest {
    /// Reason recorded in `blockedReason` when banning the team
    #[serde(rename = "reason")]
    #[validate(custom(function = "check_xss_string"))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

impl AdminTeamBanRequest {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new() -> AdminTeamBanRequest {
        AdminTeamBanRequest { reason: None }
    }
}

/// Converts the AdminTeamBanRequest value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for AdminTeamBanRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> = vec![
            self.reason
                .as_ref()
                .map(|reason| ["reason".to_string(), reason.to_string()].join(",")),
        ];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a AdminTeamBanRequest value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for AdminTeamBanRequest {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {
            pub reason: Vec<String>,
        }

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing AdminTeamBanRequest".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    #[allow(clippy::redundant_clone)]
                    "reason" => intermediate_rep.reason.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    _ => {
                        return std::result::Result::Err(
                            "Unexpected key while parsing AdminTeamBanRequest".to_string(),
                        );
                    }
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(AdminTeamBanRequest {
            reason: intermediate_rep.reason.into_iter().next(),
        })
    }
}

// Methods for converting between header::IntoHeaderValue<AdminTeamBanRequest> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<AdminTeamBanRequest>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<AdminTeamBanRequest>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for AdminTeamBanRequest - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<AdminTeamBanRequest> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => {
                match <AdminTeamBanRequest as std::str::FromStr>::from_str(value) {
                    std::result::Result::Ok(value) => {
                        std::result::Result::Ok(header::IntoHeaderValue(value))
                    }
                    std::result::Result::Err(err) => std::result::Result::Err(format!(
                        r#"Unable to convert header value '{value}' into AdminTeamBanRequest - {err}"#
                    )),
                }
            }
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct AdminTeamBanResult {
    #[serde(rename = "teamID")]
    #[validate(custom(function = "check_xss_string"))]
    pub team_id: String,

    /// Number of the team's sandboxes killed
    #[serde(rename = "sandboxesKilled")]
    pub sandboxes_killed: i32,

    /// Number of the team's sandboxes that failed to kill
    #[serde(rename = "sandboxesFailedToKill")]
    pub sandboxes_failed_to_kill: i32,

    #[serde(rename = "sandboxKillError")]
    #[validate(custom(function = "check_xss_string"))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sandbox_kill_error: Option<String>,

    /// Number of the team's builds cancelled
    #[serde(rename = "buildsCancelled")]
    pub builds_cancelled: i32,

    /// Number of the team's builds that failed to cancel
    #[serde(rename = "buildsFailedToCancel")]
    pub builds_failed_to_cancel: i32,

    #[serde(rename = "buildCancelError")]
    #[validate(custom(function = "check_xss_string"))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub build_cancel_error: Option<String>,
}

impl AdminTeamBanResult {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new(
        team_id: String,
        sandboxes_killed: i32,
        sandboxes_failed_to_kill: i32,
        builds_cancelled: i32,
        builds_failed_to_cancel: i32,
    ) -> AdminTeamBanResult {
        AdminTeamBanResult {
            team_id,
            sandboxes_killed,
            sandboxes_failed_to_kill,
            sandbox_kill_error: None,
            builds_cancelled,
            builds_failed_to_cancel,
            build_cancel_error: None,
        }
    }
}

/// Converts the AdminTeamBanResult value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for AdminTeamBanResult {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> = vec![
            Some("teamID".to_string()),
            Some(self.team_id.to_string()),
            Some("sandboxesKilled".to_string()),
            Some(self.sandboxes_killed.to_string()),
            Some("sandboxesFailedToKill".to_string()),
            Some(self.sandboxes_failed_to_kill.to_string()),
            self.sandbox_kill_error.as_ref().map(|sandbox_kill_error| {
                [
                    "sandboxKillError".to_string(),
                    sandbox_kill_error.to_string(),
                ]
                .join(",")
            }),
            Some("buildsCancelled".to_string()),
            Some(self.builds_cancelled.to_string()),
            Some("buildsFailedToCancel".to_string()),
            Some(self.builds_failed_to_cancel.to_string()),
            self.build_cancel_error.as_ref().map(|build_cancel_error| {
                [
                    "buildCancelError".to_string(),
                    build_cancel_error.to_string(),
                ]
                .join(",")
            }),
        ];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a AdminTeamBanResult value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for AdminTeamBanResult {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {
            pub team_id: Vec<String>,
            pub sandboxes_killed: Vec<i32>,
            pub sandboxes_failed_to_kill: Vec<i32>,
            pub sandbox_kill_error: Vec<String>,
            pub builds_cancelled: Vec<i32>,
            pub builds_failed_to_cancel: Vec<i32>,
            pub build_cancel_error: Vec<String>,
        }

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing AdminTeamBanResult".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    #[allow(clippy::redundant_clone)]
                    "teamID" => intermediate_rep.team_id.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "sandboxesKilled" => intermediate_rep.sandboxes_killed.push(
                        <i32 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "sandboxesFailedToKill" => intermediate_rep.sandboxes_failed_to_kill.push(
                        <i32 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "sandboxKillError" => intermediate_rep.sandbox_kill_error.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "buildsCancelled" => intermediate_rep.builds_cancelled.push(
                        <i32 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "buildsFailedToCancel" => intermediate_rep.builds_failed_to_cancel.push(
                        <i32 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "buildCancelError" => intermediate_rep.build_cancel_error.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    _ => {
                        return std::result::Result::Err(
                            "Unexpected key while parsing AdminTeamBanResult".to_string(),
                        );
                    }
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(AdminTeamBanResult {
            team_id: intermediate_rep
                .team_id
                .into_iter()
                .next()
                .ok_or_else(|| "teamID missing in AdminTeamBanResult".to_string())?,
            sandboxes_killed: intermediate_rep
                .sandboxes_killed
                .into_iter()
                .next()
                .ok_or_else(|| "sandboxesKilled missing in AdminTeamBanResult".to_string())?,
            sandboxes_failed_to_kill: intermediate_rep
                .sandboxes_failed_to_kill
                .into_iter()
                .next()
                .ok_or_else(|| "sandboxesFailedToKill missing in AdminTeamBanResult".to_string())?,
            sandbox_kill_error: intermediate_rep.sandbox_kill_error.into_iter().next(),
            builds_cancelled: intermediate_rep
                .builds_cancelled
                .into_iter()
                .next()
                .ok_or_else(|| "buildsCancelled missing in AdminTeamBanResult".to_string())?,
            builds_failed_to_cancel: intermediate_rep
                .builds_failed_to_cancel
                .into_iter()
                .next()
                .ok_or_else(|| "buildsFailedToCancel missing in AdminTeamBanResult".to_string())?,
            build_cancel_error: intermediate_rep.build_cancel_error.into_iter().next(),
        })
    }
}

// Methods for converting between header::IntoHeaderValue<AdminTeamBanResult> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<AdminTeamBanResult>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<AdminTeamBanResult>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for AdminTeamBanResult - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<AdminTeamBanResult> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => {
                match <AdminTeamBanResult as std::str::FromStr>::from_str(value) {
                    std::result::Result::Ok(value) => {
                        std::result::Result::Ok(header::IntoHeaderValue(value))
                    }
                    std::result::Result::Err(err) => std::result::Result::Err(format!(
                        r#"Unable to convert header value '{value}' into AdminTeamBanResult - {err}"#
                    )),
                }
            }
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct AdminTeamList {
    #[serde(rename = "items")]
    #[validate(nested)]
    pub items: Vec<models::AdminTeamListItem>,

    /// Number of teams matching the filters, ignoring limit and offset
    #[serde(rename = "total")]
    pub total: i64,
}

impl AdminTeamList {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new(items: Vec<models::AdminTeamListItem>, total: i64) -> AdminTeamList {
        AdminTeamList { items, total }
    }
}

/// Converts the AdminTeamList value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for AdminTeamList {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> = vec![
            // Skipping items in query parameter serialization
            Some("total".to_string()),
            Some(self.total.to_string()),
        ];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a AdminTeamList value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for AdminTeamList {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {
            pub items: Vec<Vec<models::AdminTeamListItem>>,
            pub total: Vec<i64>,
        }

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing AdminTeamList".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    "items" => {
                        return std::result::Result::Err(
                            "Parsing a container in this style is not supported in AdminTeamList"
                                .to_string(),
                        );
                    }
                    #[allow(clippy::redundant_clone)]
                    "total" => intermediate_rep.total.push(
                        <i64 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    _ => {
                        return std::result::Result::Err(
                            "Unexpected key while parsing AdminTeamList".to_string(),
                        );
                    }
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(AdminTeamList {
            items: intermediate_rep
                .items
                .into_iter()
                .next()
                .ok_or_else(|| "items missing in AdminTeamList".to_string())?,
            total: intermediate_rep
                .total
                .into_iter()
                .next()
                .ok_or_else(|| "total missing in AdminTeamList".to_string())?,
        })
    }
}

// Methods for converting between header::IntoHeaderValue<AdminTeamList> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<AdminTeamList>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<AdminTeamList>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for AdminTeamList - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<AdminTeamList> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => {
                match <AdminTeamList as std::str::FromStr>::from_str(value) {
                    std::result::Result::Ok(value) => {
                        std::result::Result::Ok(header::IntoHeaderValue(value))
                    }
                    std::result::Result::Err(err) => std::result::Result::Err(format!(
                        r#"Unable to convert header value '{value}' into AdminTeamList - {err}"#
                    )),
                }
            }
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct AdminTeamListItem {
    /// ID of the team
    #[serde(rename = "id")]
    #[validate(custom(function = "check_xss_string"))]
    pub id: String,

    /// Contact email recorded on the team
    #[serde(rename = "email")]
    #[validate(custom(function = "check_xss_string"))]
    pub email: String,

    /// Display name of the team
    #[serde(rename = "name")]
    #[validate(custom(function = "check_xss_string"))]
    pub name: String,

    /// Whether requests with the team's API keys are rejected
    #[serde(rename = "isBanned")]
    pub is_banned: bool,

    /// Whether the team is blocked
    #[serde(rename = "isBlocked")]
    pub is_blocked: bool,

    /// Time when the team was created
    #[serde(rename = "createdAt")]
    pub created_at: chrono::DateTime<chrono::Utc>,

    /// Number of users in the team
    #[serde(rename = "memberCount")]
    pub member_count: i64,

    /// Running sandboxes of the team. Present only when the list is sorted by `runningSandboxes`.
    #[serde(rename = "runningSandboxCount")]
    #[validate(range(min = 0u64))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub running_sandbox_count: Option<u64>,

    /// AgentENV extension. Whether the team's API keys have the admin key's rights.
    #[serde(rename = "isAdmin")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub is_admin: Option<bool>,
}

impl AdminTeamListItem {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new(
        id: String,
        email: String,
        name: String,
        is_banned: bool,
        is_blocked: bool,
        created_at: chrono::DateTime<chrono::Utc>,
        member_count: i64,
    ) -> AdminTeamListItem {
        AdminTeamListItem {
            id,
            email,
            name,
            is_banned,
            is_blocked,
            created_at,
            member_count,
            running_sandbox_count: None,
            is_admin: None,
        }
    }
}

/// Converts the AdminTeamListItem value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for AdminTeamListItem {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> = vec![
            Some("id".to_string()),
            Some(self.id.to_string()),
            Some("email".to_string()),
            Some(self.email.to_string()),
            Some("name".to_string()),
            Some(self.name.to_string()),
            Some("isBanned".to_string()),
            Some(self.is_banned.to_string()),
            Some("isBlocked".to_string()),
            Some(self.is_blocked.to_string()),
            // Skipping createdAt in query parameter serialization
            Some("memberCount".to_string()),
            Some(self.member_count.to_string()),
            self.running_sandbox_count
                .as_ref()
                .map(|running_sandbox_count| {
                    [
                        "runningSandboxCount".to_string(),
                        running_sandbox_count.to_string(),
                    ]
                    .join(",")
                }),
            self.is_admin
                .as_ref()
                .map(|is_admin| ["isAdmin".to_string(), is_admin.to_string()].join(",")),
        ];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a AdminTeamListItem value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for AdminTeamListItem {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {
            pub id: Vec<String>,
            pub email: Vec<String>,
            pub name: Vec<String>,
            pub is_banned: Vec<bool>,
            pub is_blocked: Vec<bool>,
            pub created_at: Vec<chrono::DateTime<chrono::Utc>>,
            pub member_count: Vec<i64>,
            pub running_sandbox_count: Vec<u64>,
            pub is_admin: Vec<bool>,
        }

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing AdminTeamListItem".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    #[allow(clippy::redundant_clone)]
                    "id" => intermediate_rep.id.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "email" => intermediate_rep.email.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "name" => intermediate_rep.name.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "isBanned" => intermediate_rep.is_banned.push(
                        <bool as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "isBlocked" => intermediate_rep.is_blocked.push(
                        <bool as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "createdAt" => intermediate_rep.created_at.push(
                        <chrono::DateTime<chrono::Utc> as std::str::FromStr>::from_str(val)
                            .map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "memberCount" => intermediate_rep.member_count.push(
                        <i64 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "runningSandboxCount" => intermediate_rep.running_sandbox_count.push(
                        <u64 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "isAdmin" => intermediate_rep.is_admin.push(
                        <bool as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    _ => {
                        return std::result::Result::Err(
                            "Unexpected key while parsing AdminTeamListItem".to_string(),
                        );
                    }
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(AdminTeamListItem {
            id: intermediate_rep
                .id
                .into_iter()
                .next()
                .ok_or_else(|| "id missing in AdminTeamListItem".to_string())?,
            email: intermediate_rep
                .email
                .into_iter()
                .next()
                .ok_or_else(|| "email missing in AdminTeamListItem".to_string())?,
            name: intermediate_rep
                .name
                .into_iter()
                .next()
                .ok_or_else(|| "name missing in AdminTeamListItem".to_string())?,
            is_banned: intermediate_rep
                .is_banned
                .into_iter()
                .next()
                .ok_or_else(|| "isBanned missing in AdminTeamListItem".to_string())?,
            is_blocked: intermediate_rep
                .is_blocked
                .into_iter()
                .next()
                .ok_or_else(|| "isBlocked missing in AdminTeamListItem".to_string())?,
            created_at: intermediate_rep
                .created_at
                .into_iter()
                .next()
                .ok_or_else(|| "createdAt missing in AdminTeamListItem".to_string())?,
            member_count: intermediate_rep
                .member_count
                .into_iter()
                .next()
                .ok_or_else(|| "memberCount missing in AdminTeamListItem".to_string())?,
            running_sandbox_count: intermediate_rep.running_sandbox_count.into_iter().next(),
            is_admin: intermediate_rep.is_admin.into_iter().next(),
        })
    }
}

// Methods for converting between header::IntoHeaderValue<AdminTeamListItem> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<AdminTeamListItem>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<AdminTeamListItem>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for AdminTeamListItem - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<AdminTeamListItem> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => {
                match <AdminTeamListItem as std::str::FromStr>::from_str(value) {
                    std::result::Result::Ok(value) => {
                        std::result::Result::Ok(header::IntoHeaderValue(value))
                    }
                    std::result::Result::Err(err) => std::result::Result::Err(format!(
                        r#"Unable to convert header value '{value}' into AdminTeamListItem - {err}"#
                    )),
                }
            }
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct AdminTeamListRequest {
    /// Only list these teams. An empty list matches no team; omit it to list every team.
    #[serde(rename = "projectIds")]
    #[validate(custom(function = "check_xss_vec_string"))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub project_ids: Option<Vec<String>>,

    /// A team ID matches that team exactly. Any other text matches a substring of the email, name, or slug, ignoring case.
    #[serde(rename = "search")]
    #[validate(custom(function = "check_xss_string"))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub search: Option<String>,

    /// Leave out banned teams
    #[serde(rename = "hideBanned")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hide_banned: Option<bool>,

    /// Leave out blocked teams
    #[serde(rename = "hideBlocked")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hide_blocked: Option<bool>,

    /// Only list teams created at or after this time
    #[serde(rename = "createdAfter")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub created_after: Option<chrono::DateTime<chrono::Utc>>,

    /// Only list teams created at or before this time
    #[serde(rename = "createdBefore")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub created_before: Option<chrono::DateTime<chrono::Utc>>,

    #[serde(rename = "sortBy")]
    #[validate(nested)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sort_by: Option<models::AdminTeamListSortField>,

    #[serde(rename = "sortOrder")]
    #[validate(nested)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sort_order: Option<models::OrderDirection>,

    /// Maximum number of teams to return
    #[serde(rename = "limit")]
    #[validate(range(min = 1u32, max = 100u32))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,

    /// Number of matching teams to skip
    #[serde(rename = "offset")]
    #[validate(range(min = 0u32))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub offset: Option<u32>,
}

impl AdminTeamListRequest {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new() -> AdminTeamListRequest {
        AdminTeamListRequest {
            project_ids: None,
            search: None,
            hide_banned: Some(false),
            hide_blocked: Some(false),
            created_after: None,
            created_before: None,
            sort_by: None,
            sort_order: None,
            limit: Some(50),
            offset: Some(0),
        }
    }
}

/// Converts the AdminTeamListRequest value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for AdminTeamListRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> = vec![
            self.project_ids.as_ref().map(|project_ids| {
                [
                    "projectIds".to_string(),
                    project_ids
                        .iter()
                        .map(|x| x.to_string())
                        .collect::<Vec<_>>()
                        .join(","),
                ]
                .join(",")
            }),
            self.search
                .as_ref()
                .map(|search| ["search".to_string(), search.to_string()].join(",")),
            self.hide_banned
                .as_ref()
                .map(|hide_banned| ["hideBanned".to_string(), hide_banned.to_string()].join(",")),
            self.hide_blocked.as_ref().map(|hide_blocked| {
                ["hideBlocked".to_string(), hide_blocked.to_string()].join(",")
            }),
            // Skipping createdAfter in query parameter serialization

            // Skipping createdBefore in query parameter serialization

            // Skipping sortBy in query parameter serialization

            // Skipping sortOrder in query parameter serialization
            self.limit
                .as_ref()
                .map(|limit| ["limit".to_string(), limit.to_string()].join(",")),
            self.offset
                .as_ref()
                .map(|offset| ["offset".to_string(), offset.to_string()].join(",")),
        ];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a AdminTeamListRequest value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for AdminTeamListRequest {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {
            pub project_ids: Vec<Vec<String>>,
            pub search: Vec<String>,
            pub hide_banned: Vec<bool>,
            pub hide_blocked: Vec<bool>,
            pub created_after: Vec<chrono::DateTime<chrono::Utc>>,
            pub created_before: Vec<chrono::DateTime<chrono::Utc>>,
            pub sort_by: Vec<models::AdminTeamListSortField>,
            pub sort_order: Vec<models::OrderDirection>,
            pub limit: Vec<u32>,
            pub offset: Vec<u32>,
        }

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing AdminTeamListRequest".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    "projectIds" => return std::result::Result::Err("Parsing a container in this style is not supported in AdminTeamListRequest".to_string()),
                    #[allow(clippy::redundant_clone)]
                    "search" => intermediate_rep.search.push(<String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?),
                    #[allow(clippy::redundant_clone)]
                    "hideBanned" => intermediate_rep.hide_banned.push(<bool as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?),
                    #[allow(clippy::redundant_clone)]
                    "hideBlocked" => intermediate_rep.hide_blocked.push(<bool as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?),
                    #[allow(clippy::redundant_clone)]
                    "createdAfter" => intermediate_rep.created_after.push(<chrono::DateTime::<chrono::Utc> as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?),
                    #[allow(clippy::redundant_clone)]
                    "createdBefore" => intermediate_rep.created_before.push(<chrono::DateTime::<chrono::Utc> as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?),
                    #[allow(clippy::redundant_clone)]
                    "sortBy" => intermediate_rep.sort_by.push(<models::AdminTeamListSortField as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?),
                    #[allow(clippy::redundant_clone)]
                    "sortOrder" => intermediate_rep.sort_order.push(<models::OrderDirection as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?),
                    #[allow(clippy::redundant_clone)]
                    "limit" => intermediate_rep.limit.push(<u32 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?),
                    #[allow(clippy::redundant_clone)]
                    "offset" => intermediate_rep.offset.push(<u32 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?),
                    _ => return std::result::Result::Err("Unexpected key while parsing AdminTeamListRequest".to_string())
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(AdminTeamListRequest {
            project_ids: intermediate_rep.project_ids.into_iter().next(),
            search: intermediate_rep.search.into_iter().next(),
            hide_banned: intermediate_rep.hide_banned.into_iter().next(),
            hide_blocked: intermediate_rep.hide_blocked.into_iter().next(),
            created_after: intermediate_rep.created_after.into_iter().next(),
            created_before: intermediate_rep.created_before.into_iter().next(),
            sort_by: intermediate_rep.sort_by.into_iter().next(),
            sort_order: intermediate_rep.sort_order.into_iter().next(),
            limit: intermediate_rep.limit.into_iter().next(),
            offset: intermediate_rep.offset.into_iter().next(),
        })
    }
}

// Methods for converting between header::IntoHeaderValue<AdminTeamListRequest> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<AdminTeamListRequest>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<AdminTeamListRequest>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for AdminTeamListRequest - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<AdminTeamListRequest> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => {
                match <AdminTeamListRequest as std::str::FromStr>::from_str(value) {
                    std::result::Result::Ok(value) => {
                        std::result::Result::Ok(header::IntoHeaderValue(value))
                    }
                    std::result::Result::Err(err) => std::result::Result::Err(format!(
                        r#"Unable to convert header value '{value}' into AdminTeamListRequest - {err}"#
                    )),
                }
            }
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

/// Column to order by, with newer teams first among equal values. Omit it to list the newest teams first.
/// Enumeration of values.
/// Since this enum's variants do not hold data, we can easily define them as `#[repr(C)]`
/// which helps with FFI.
#[allow(non_camel_case_types, clippy::large_enum_variant)]
#[repr(C)]
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, serde::Serialize, serde::Deserialize,
)]
#[cfg_attr(feature = "conversion", derive(frunk_enum_derive::LabelledGenericEnum))]
pub enum AdminTeamListSortField {
    #[serde(rename = "name")]
    Name,
    #[serde(rename = "email")]
    Email,
    #[serde(rename = "createdAt")]
    CreatedAt,
    #[serde(rename = "runningSandboxes")]
    RunningSandboxes,
}

impl validator::Validate for AdminTeamListSortField {
    fn validate(&self) -> std::result::Result<(), validator::ValidationErrors> {
        std::result::Result::Ok(())
    }
}

impl std::fmt::Display for AdminTeamListSortField {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match *self {
            AdminTeamListSortField::Name => write!(f, "name"),
            AdminTeamListSortField::Email => write!(f, "email"),
            AdminTeamListSortField::CreatedAt => write!(f, "createdAt"),
            AdminTeamListSortField::RunningSandboxes => write!(f, "runningSandboxes"),
        }
    }
}

impl std::str::FromStr for AdminTeamListSortField {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        match s {
            "name" => std::result::Result::Ok(AdminTeamListSortField::Name),
            "email" => std::result::Result::Ok(AdminTeamListSortField::Email),
            "createdAt" => std::result::Result::Ok(AdminTeamListSortField::CreatedAt),
            "runningSandboxes" => std::result::Result::Ok(AdminTeamListSortField::RunningSandboxes),
            _ => std::result::Result::Err(format!(r#"Value not valid: {s}"#)),
        }
    }
}

/// Block drive to attach when starting a sandbox. Attached drives are sandbox launch inputs; if the sandbox is later snapshotted, the current drive state is captured into the resulting snapshot.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct AttachedDrive {
    /// Identifier used for the attached Firecracker drive. Must be non-empty, unique per sandbox, and must not contain \"/\".
    #[serde(rename = "driveID")]
    #[validate(custom(function = "check_xss_string"))]
    pub drive_id: String,

    /// Whether the attached drive should be mounted read-only. Defaults to true.
    #[serde(rename = "readOnly")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub read_only: Option<bool>,

    /// Absolute guest mount path. Defaults to `/mnt/{driveID}`. Must not be `/`, contain `..`, spaces, commas, or colons, and must not be under reserved paths such as `/proc`, `/sys`, `/dev`, `/run`, `/agentenv`, or `/opt/agentenv`.
    #[serde(rename = "mountPath")]
    #[validate(custom(function = "check_xss_string"))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mount_path: Option<String>,

    /// Optional sub-directory inside the drive to expose at `mountPath`, matching Kubernetes `volumeMounts.subPath`. When set, only the named sub-directory of the drive is visible at `mountPath` inside the guest. Must be a relative path, must not be empty, must not contain `..`, spaces, commas, or colons, and must not start with `/`.
    #[serde(rename = "subPath")]
    #[validate(custom(function = "check_xss_string"))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sub_path: Option<String>,

    /// Disk size for the sandbox in MiB
    #[serde(rename = "diskSizeMB")]
    #[validate(range(min = 0u32))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub disk_size_mb: Option<u32>,

    #[serde(rename = "source")]
    #[validate(nested)]
    pub source: models::AttachedDriveSource,
}

impl AttachedDrive {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new(drive_id: String, source: models::AttachedDriveSource) -> AttachedDrive {
        AttachedDrive {
            drive_id,
            read_only: Some(true),
            mount_path: None,
            sub_path: None,
            disk_size_mb: None,
            source,
        }
    }
}

/// Converts the AttachedDrive value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for AttachedDrive {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> = vec![
            Some("driveID".to_string()),
            Some(self.drive_id.to_string()),
            self.read_only
                .as_ref()
                .map(|read_only| ["readOnly".to_string(), read_only.to_string()].join(",")),
            self.mount_path
                .as_ref()
                .map(|mount_path| ["mountPath".to_string(), mount_path.to_string()].join(",")),
            self.sub_path
                .as_ref()
                .map(|sub_path| ["subPath".to_string(), sub_path.to_string()].join(",")),
            self.disk_size_mb
                .as_ref()
                .map(|disk_size_mb| ["diskSizeMB".to_string(), disk_size_mb.to_string()].join(",")),
            // Skipping source in query parameter serialization
        ];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a AttachedDrive value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for AttachedDrive {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {
            pub drive_id: Vec<String>,
            pub read_only: Vec<bool>,
            pub mount_path: Vec<String>,
            pub sub_path: Vec<String>,
            pub disk_size_mb: Vec<u32>,
            pub source: Vec<models::AttachedDriveSource>,
        }

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing AttachedDrive".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    #[allow(clippy::redundant_clone)]
                    "driveID" => intermediate_rep.drive_id.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "readOnly" => intermediate_rep.read_only.push(
                        <bool as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "mountPath" => intermediate_rep.mount_path.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "subPath" => intermediate_rep.sub_path.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "diskSizeMB" => intermediate_rep.disk_size_mb.push(
                        <u32 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "source" => intermediate_rep.source.push(
                        <models::AttachedDriveSource as std::str::FromStr>::from_str(val)
                            .map_err(|x| x.to_string())?,
                    ),
                    _ => {
                        return std::result::Result::Err(
                            "Unexpected key while parsing AttachedDrive".to_string(),
                        );
                    }
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(AttachedDrive {
            drive_id: intermediate_rep
                .drive_id
                .into_iter()
                .next()
                .ok_or_else(|| "driveID missing in AttachedDrive".to_string())?,
            read_only: intermediate_rep.read_only.into_iter().next(),
            mount_path: intermediate_rep.mount_path.into_iter().next(),
            sub_path: intermediate_rep.sub_path.into_iter().next(),
            disk_size_mb: intermediate_rep.disk_size_mb.into_iter().next(),
            source: intermediate_rep
                .source
                .into_iter()
                .next()
                .ok_or_else(|| "source missing in AttachedDrive".to_string())?,
        })
    }
}

// Methods for converting between header::IntoHeaderValue<AttachedDrive> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<AttachedDrive>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<AttachedDrive>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for AttachedDrive - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<AttachedDrive> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => {
                match <AttachedDrive as std::str::FromStr>::from_str(value) {
                    std::result::Result::Ok(value) => {
                        std::result::Result::Ok(header::IntoHeaderValue(value))
                    }
                    std::result::Result::Err(err) => std::result::Result::Err(format!(
                        r#"Unable to convert header value '{value}' into AttachedDrive - {err}"#
                    )),
                }
            }
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

/// Source for a sandbox attached drive. `image` must be provided.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct AttachedDriveSource {
    /// OCI image reference to resolve into an OverlayBD drive.
    #[serde(rename = "image")]
    #[validate(custom(function = "check_xss_string"))]
    pub image: String,
}

impl AttachedDriveSource {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new(image: String) -> AttachedDriveSource {
        AttachedDriveSource { image }
    }
}

/// Converts the AttachedDriveSource value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for AttachedDriveSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> =
            vec![Some("image".to_string()), Some(self.image.to_string())];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a AttachedDriveSource value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for AttachedDriveSource {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {
            pub image: Vec<String>,
        }

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing AttachedDriveSource".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    #[allow(clippy::redundant_clone)]
                    "image" => intermediate_rep.image.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    _ => {
                        return std::result::Result::Err(
                            "Unexpected key while parsing AttachedDriveSource".to_string(),
                        );
                    }
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(AttachedDriveSource {
            image: intermediate_rep
                .image
                .into_iter()
                .next()
                .ok_or_else(|| "image missing in AttachedDriveSource".to_string())?,
        })
    }
}

// Methods for converting between header::IntoHeaderValue<AttachedDriveSource> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<AttachedDriveSource>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<AttachedDriveSource>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for AttachedDriveSource - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<AttachedDriveSource> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => {
                match <AttachedDriveSource as std::str::FromStr>::from_str(value) {
                    std::result::Result::Ok(value) => {
                        std::result::Result::Ok(header::IntoHeaderValue(value))
                    }
                    std::result::Result::Err(err) => std::result::Result::Err(format!(
                        r#"Unable to convert header value '{value}' into AttachedDriveSource - {err}"#
                    )),
                }
            }
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct AwsRegistry {
    /// Type of registry authentication
    /// Note: inline enums are not fully supported by openapi-generator
    #[serde(default = "AwsRegistry::_name_for_r_type")]
    #[serde(serialize_with = "AwsRegistry::_serialize_r_type")]
    #[serde(rename = "type")]
    #[validate(custom(function = "check_xss_string"))]
    pub r_type: String,

    /// AWS Access Key ID for ECR authentication
    #[serde(rename = "awsAccessKeyId")]
    #[validate(custom(function = "check_xss_string"))]
    pub aws_access_key_id: String,

    /// AWS Secret Access Key for ECR authentication
    #[serde(rename = "awsSecretAccessKey")]
    #[validate(custom(function = "check_xss_string"))]
    pub aws_secret_access_key: String,

    /// AWS Region where the ECR registry is located
    #[serde(rename = "awsRegion")]
    #[validate(custom(function = "check_xss_string"))]
    pub aws_region: String,
}

impl AwsRegistry {
    fn _name_for_r_type() -> String {
        String::from("aws")
    }

    fn _serialize_r_type<S>(_: &String, s: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        s.serialize_str(&Self::_name_for_r_type())
    }
}

impl AwsRegistry {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new(
        aws_access_key_id: String,
        aws_secret_access_key: String,
        aws_region: String,
    ) -> AwsRegistry {
        AwsRegistry {
            r_type: Self::_name_for_r_type(),
            aws_access_key_id,
            aws_secret_access_key,
            aws_region,
        }
    }
}

/// Converts the AwsRegistry value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for AwsRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> = vec![
            Some("type".to_string()),
            Some(self.r_type.to_string()),
            Some("awsAccessKeyId".to_string()),
            Some(self.aws_access_key_id.to_string()),
            Some("awsSecretAccessKey".to_string()),
            Some(self.aws_secret_access_key.to_string()),
            Some("awsRegion".to_string()),
            Some(self.aws_region.to_string()),
        ];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a AwsRegistry value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for AwsRegistry {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {
            pub r_type: Vec<String>,
            pub aws_access_key_id: Vec<String>,
            pub aws_secret_access_key: Vec<String>,
            pub aws_region: Vec<String>,
        }

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing AwsRegistry".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    #[allow(clippy::redundant_clone)]
                    "type" => intermediate_rep.r_type.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "awsAccessKeyId" => intermediate_rep.aws_access_key_id.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "awsSecretAccessKey" => intermediate_rep.aws_secret_access_key.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "awsRegion" => intermediate_rep.aws_region.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    _ => {
                        return std::result::Result::Err(
                            "Unexpected key while parsing AwsRegistry".to_string(),
                        );
                    }
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(AwsRegistry {
            r_type: intermediate_rep
                .r_type
                .into_iter()
                .next()
                .ok_or_else(|| "type missing in AwsRegistry".to_string())?,
            aws_access_key_id: intermediate_rep
                .aws_access_key_id
                .into_iter()
                .next()
                .ok_or_else(|| "awsAccessKeyId missing in AwsRegistry".to_string())?,
            aws_secret_access_key: intermediate_rep
                .aws_secret_access_key
                .into_iter()
                .next()
                .ok_or_else(|| "awsSecretAccessKey missing in AwsRegistry".to_string())?,
            aws_region: intermediate_rep
                .aws_region
                .into_iter()
                .next()
                .ok_or_else(|| "awsRegion missing in AwsRegistry".to_string())?,
        })
    }
}

// Methods for converting between header::IntoHeaderValue<AwsRegistry> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<AwsRegistry>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<AwsRegistry>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for AwsRegistry - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<AwsRegistry> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => {
                match <AwsRegistry as std::str::FromStr>::from_str(value) {
                    std::result::Result::Ok(value) => {
                        std::result::Result::Ok(header::IntoHeaderValue(value))
                    }
                    std::result::Result::Err(err) => std::result::Result::Err(format!(
                        r#"Unable to convert header value '{value}' into AwsRegistry - {err}"#
                    )),
                }
            }
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct BuildLogEntry {
    /// Timestamp of the log entry
    #[serde(rename = "timestamp")]
    pub timestamp: chrono::DateTime<chrono::Utc>,

    /// Log message content
    #[serde(rename = "message")]
    #[validate(custom(function = "check_xss_string"))]
    pub message: String,

    #[serde(rename = "level")]
    #[validate(nested)]
    pub level: models::LogLevel,

    /// Step in the build process related to the log entry
    #[serde(rename = "step")]
    #[validate(custom(function = "check_xss_string"))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub step: Option<String>,
}

impl BuildLogEntry {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new(
        timestamp: chrono::DateTime<chrono::Utc>,
        message: String,
        level: models::LogLevel,
    ) -> BuildLogEntry {
        BuildLogEntry {
            timestamp,
            message,
            level,
            step: None,
        }
    }
}

/// Converts the BuildLogEntry value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for BuildLogEntry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> = vec![
            // Skipping timestamp in query parameter serialization
            Some("message".to_string()),
            Some(self.message.to_string()),
            // Skipping level in query parameter serialization
            self.step
                .as_ref()
                .map(|step| ["step".to_string(), step.to_string()].join(",")),
        ];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a BuildLogEntry value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for BuildLogEntry {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {
            pub timestamp: Vec<chrono::DateTime<chrono::Utc>>,
            pub message: Vec<String>,
            pub level: Vec<models::LogLevel>,
            pub step: Vec<String>,
        }

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing BuildLogEntry".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    #[allow(clippy::redundant_clone)]
                    "timestamp" => intermediate_rep.timestamp.push(
                        <chrono::DateTime<chrono::Utc> as std::str::FromStr>::from_str(val)
                            .map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "message" => intermediate_rep.message.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "level" => intermediate_rep.level.push(
                        <models::LogLevel as std::str::FromStr>::from_str(val)
                            .map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "step" => intermediate_rep.step.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    _ => {
                        return std::result::Result::Err(
                            "Unexpected key while parsing BuildLogEntry".to_string(),
                        );
                    }
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(BuildLogEntry {
            timestamp: intermediate_rep
                .timestamp
                .into_iter()
                .next()
                .ok_or_else(|| "timestamp missing in BuildLogEntry".to_string())?,
            message: intermediate_rep
                .message
                .into_iter()
                .next()
                .ok_or_else(|| "message missing in BuildLogEntry".to_string())?,
            level: intermediate_rep
                .level
                .into_iter()
                .next()
                .ok_or_else(|| "level missing in BuildLogEntry".to_string())?,
            step: intermediate_rep.step.into_iter().next(),
        })
    }
}

// Methods for converting between header::IntoHeaderValue<BuildLogEntry> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<BuildLogEntry>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<BuildLogEntry>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for BuildLogEntry - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<BuildLogEntry> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => {
                match <BuildLogEntry as std::str::FromStr>::from_str(value) {
                    std::result::Result::Ok(value) => {
                        std::result::Result::Ok(header::IntoHeaderValue(value))
                    }
                    std::result::Result::Err(err) => std::result::Result::Err(format!(
                        r#"Unable to convert header value '{value}' into BuildLogEntry - {err}"#
                    )),
                }
            }
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct BuildStatusReason {
    /// Message with the status reason, currently reporting only for error status
    #[serde(rename = "message")]
    #[validate(custom(function = "check_xss_string"))]
    pub message: String,

    /// Step that failed
    #[serde(rename = "step")]
    #[validate(custom(function = "check_xss_string"))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub step: Option<String>,

    /// Log entries related to the status reason
    #[serde(rename = "logEntries")]
    #[validate(nested)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub log_entries: Option<Vec<models::BuildLogEntry>>,
}

impl BuildStatusReason {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new(message: String) -> BuildStatusReason {
        BuildStatusReason {
            message,
            step: None,
            log_entries: None,
        }
    }
}

/// Converts the BuildStatusReason value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for BuildStatusReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> = vec![
            Some("message".to_string()),
            Some(self.message.to_string()),
            self.step
                .as_ref()
                .map(|step| ["step".to_string(), step.to_string()].join(",")),
            // Skipping logEntries in query parameter serialization
        ];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a BuildStatusReason value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for BuildStatusReason {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {
            pub message: Vec<String>,
            pub step: Vec<String>,
            pub log_entries: Vec<Vec<models::BuildLogEntry>>,
        }

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing BuildStatusReason".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    #[allow(clippy::redundant_clone)]
                    "message" => intermediate_rep.message.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "step" => intermediate_rep.step.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    "logEntries" => return std::result::Result::Err(
                        "Parsing a container in this style is not supported in BuildStatusReason"
                            .to_string(),
                    ),
                    _ => {
                        return std::result::Result::Err(
                            "Unexpected key while parsing BuildStatusReason".to_string(),
                        );
                    }
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(BuildStatusReason {
            message: intermediate_rep
                .message
                .into_iter()
                .next()
                .ok_or_else(|| "message missing in BuildStatusReason".to_string())?,
            step: intermediate_rep.step.into_iter().next(),
            log_entries: intermediate_rep.log_entries.into_iter().next(),
        })
    }
}

// Methods for converting between header::IntoHeaderValue<BuildStatusReason> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<BuildStatusReason>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<BuildStatusReason>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for BuildStatusReason - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<BuildStatusReason> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => {
                match <BuildStatusReason as std::str::FromStr>::from_str(value) {
                    std::result::Result::Ok(value) => {
                        std::result::Result::Ok(header::IntoHeaderValue(value))
                    }
                    std::result::Result::Err(err) => std::result::Result::Err(format!(
                        r#"Unable to convert header value '{value}' into BuildStatusReason - {err}"#
                    )),
                }
            }
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct ConnectSandbox {
    /// Timeout in seconds from the current time after which the sandbox should expire
    #[serde(rename = "timeout")]
    #[validate(range(min = 0u32))]
    pub timeout: u32,
}

impl ConnectSandbox {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new(timeout: u32) -> ConnectSandbox {
        ConnectSandbox { timeout }
    }
}

/// Converts the ConnectSandbox value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for ConnectSandbox {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> =
            vec![Some("timeout".to_string()), Some(self.timeout.to_string())];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a ConnectSandbox value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for ConnectSandbox {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {
            pub timeout: Vec<u32>,
        }

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing ConnectSandbox".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    #[allow(clippy::redundant_clone)]
                    "timeout" => intermediate_rep.timeout.push(
                        <u32 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    _ => {
                        return std::result::Result::Err(
                            "Unexpected key while parsing ConnectSandbox".to_string(),
                        );
                    }
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(ConnectSandbox {
            timeout: intermediate_rep
                .timeout
                .into_iter()
                .next()
                .ok_or_else(|| "timeout missing in ConnectSandbox".to_string())?,
        })
    }
}

// Methods for converting between header::IntoHeaderValue<ConnectSandbox> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<ConnectSandbox>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<ConnectSandbox>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for ConnectSandbox - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<ConnectSandbox> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => {
                match <ConnectSandbox as std::str::FromStr>::from_str(value) {
                    std::result::Result::Ok(value) => {
                        std::result::Result::Ok(header::IntoHeaderValue(value))
                    }
                    std::result::Result::Err(err) => std::result::Result::Err(format!(
                        r#"Unable to convert header value '{value}' into ConnectSandbox - {err}"#
                    )),
                }
            }
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct ConnectSandboxV2 {
    /// Timeout in seconds from the current time after which the sandbox should expire
    #[serde(rename = "timeout")]
    #[validate(range(min = 1u32))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timeout: Option<u32>,
}

impl ConnectSandboxV2 {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new() -> ConnectSandboxV2 {
        ConnectSandboxV2 { timeout: Some(300) }
    }
}

/// Converts the ConnectSandboxV2 value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for ConnectSandboxV2 {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> = vec![
            self.timeout
                .as_ref()
                .map(|timeout| ["timeout".to_string(), timeout.to_string()].join(",")),
        ];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a ConnectSandboxV2 value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for ConnectSandboxV2 {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {
            pub timeout: Vec<u32>,
        }

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing ConnectSandboxV2".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    #[allow(clippy::redundant_clone)]
                    "timeout" => intermediate_rep.timeout.push(
                        <u32 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    _ => {
                        return std::result::Result::Err(
                            "Unexpected key while parsing ConnectSandboxV2".to_string(),
                        );
                    }
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(ConnectSandboxV2 {
            timeout: intermediate_rep.timeout.into_iter().next(),
        })
    }
}

// Methods for converting between header::IntoHeaderValue<ConnectSandboxV2> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<ConnectSandboxV2>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<ConnectSandboxV2>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for ConnectSandboxV2 - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<ConnectSandboxV2> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => {
                match <ConnectSandboxV2 as std::str::FromStr>::from_str(value) {
                    std::result::Result::Ok(value) => {
                        std::result::Result::Ok(header::IntoHeaderValue(value))
                    }
                    std::result::Result::Err(err) => std::result::Result::Err(format!(
                        r#"Unable to convert header value '{value}' into ConnectSandboxV2 - {err}"#
                    )),
                }
            }
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

/// CPU cores for the sandbox
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct CpuCount {}

impl CpuCount {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new() -> CpuCount {
        CpuCount {}
    }
}

/// Converts the CpuCount value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for CpuCount {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> = vec![];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a CpuCount value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for CpuCount {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {}

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing CpuCount".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    _ => {
                        return std::result::Result::Err(
                            "Unexpected key while parsing CpuCount".to_string(),
                        );
                    }
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(CpuCount {})
    }
}

// Methods for converting between header::IntoHeaderValue<CpuCount> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<CpuCount>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<CpuCount>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for CpuCount - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<CpuCount> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => {
                match <CpuCount as std::str::FromStr>::from_str(value) {
                    std::result::Result::Ok(value) => {
                        std::result::Result::Ok(header::IntoHeaderValue(value))
                    }
                    std::result::Result::Err(err) => std::result::Result::Err(format!(
                        r#"Unable to convert header value '{value}' into CpuCount - {err}"#
                    )),
                }
            }
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct CreatedTeamApiKey {
    /// Identifier of the API key
    #[serde(rename = "id")]
    pub id: uuid::Uuid,

    /// Raw value of the API key. Only this response contains it.
    #[serde(rename = "key")]
    #[validate(custom(function = "check_xss_string"))]
    pub key: String,

    #[serde(rename = "mask")]
    #[validate(nested)]
    pub mask: models::IdentifierMaskingDetails,

    /// Name of the API key
    #[serde(rename = "name")]
    #[validate(custom(function = "check_xss_string"))]
    pub name: String,

    /// Timestamp of API key creation
    #[serde(rename = "createdAt")]
    pub created_at: chrono::DateTime<chrono::Utc>,

    #[serde(rename = "createdBy")]
    #[validate(nested)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub created_by: Option<models::TeamUser>,

    /// Last time this API key was used
    #[serde(rename = "lastUsed")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_used: Option<chrono::DateTime<chrono::Utc>>,
}

impl CreatedTeamApiKey {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new(
        id: uuid::Uuid,
        key: String,
        mask: models::IdentifierMaskingDetails,
        name: String,
        created_at: chrono::DateTime<chrono::Utc>,
    ) -> CreatedTeamApiKey {
        CreatedTeamApiKey {
            id,
            key,
            mask,
            name,
            created_at,
            created_by: None,
            last_used: None,
        }
    }
}

/// Converts the CreatedTeamApiKey value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for CreatedTeamApiKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> = vec![
            // Skipping id in query parameter serialization
            Some("key".to_string()),
            Some(self.key.to_string()),
            // Skipping mask in query parameter serialization
            Some("name".to_string()),
            Some(self.name.to_string()),
            // Skipping createdAt in query parameter serialization

            // Skipping createdBy in query parameter serialization

            // Skipping lastUsed in query parameter serialization
        ];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a CreatedTeamApiKey value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for CreatedTeamApiKey {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {
            pub id: Vec<uuid::Uuid>,
            pub key: Vec<String>,
            pub mask: Vec<models::IdentifierMaskingDetails>,
            pub name: Vec<String>,
            pub created_at: Vec<chrono::DateTime<chrono::Utc>>,
            pub created_by: Vec<models::TeamUser>,
            pub last_used: Vec<chrono::DateTime<chrono::Utc>>,
        }

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing CreatedTeamApiKey".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    #[allow(clippy::redundant_clone)]
                    "id" => intermediate_rep.id.push(
                        <uuid::Uuid as std::str::FromStr>::from_str(val)
                            .map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "key" => intermediate_rep.key.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "mask" => intermediate_rep.mask.push(
                        <models::IdentifierMaskingDetails as std::str::FromStr>::from_str(val)
                            .map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "name" => intermediate_rep.name.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "createdAt" => intermediate_rep.created_at.push(
                        <chrono::DateTime<chrono::Utc> as std::str::FromStr>::from_str(val)
                            .map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "createdBy" => intermediate_rep.created_by.push(
                        <models::TeamUser as std::str::FromStr>::from_str(val)
                            .map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "lastUsed" => intermediate_rep.last_used.push(
                        <chrono::DateTime<chrono::Utc> as std::str::FromStr>::from_str(val)
                            .map_err(|x| x.to_string())?,
                    ),
                    _ => {
                        return std::result::Result::Err(
                            "Unexpected key while parsing CreatedTeamApiKey".to_string(),
                        );
                    }
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(CreatedTeamApiKey {
            id: intermediate_rep
                .id
                .into_iter()
                .next()
                .ok_or_else(|| "id missing in CreatedTeamApiKey".to_string())?,
            key: intermediate_rep
                .key
                .into_iter()
                .next()
                .ok_or_else(|| "key missing in CreatedTeamApiKey".to_string())?,
            mask: intermediate_rep
                .mask
                .into_iter()
                .next()
                .ok_or_else(|| "mask missing in CreatedTeamApiKey".to_string())?,
            name: intermediate_rep
                .name
                .into_iter()
                .next()
                .ok_or_else(|| "name missing in CreatedTeamApiKey".to_string())?,
            created_at: intermediate_rep
                .created_at
                .into_iter()
                .next()
                .ok_or_else(|| "createdAt missing in CreatedTeamApiKey".to_string())?,
            created_by: intermediate_rep.created_by.into_iter().next(),
            last_used: intermediate_rep.last_used.into_iter().next(),
        })
    }
}

// Methods for converting between header::IntoHeaderValue<CreatedTeamApiKey> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<CreatedTeamApiKey>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<CreatedTeamApiKey>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for CreatedTeamApiKey - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<CreatedTeamApiKey> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => {
                match <CreatedTeamApiKey as std::str::FromStr>::from_str(value) {
                    std::result::Result::Ok(value) => {
                        std::result::Result::Ok(header::IntoHeaderValue(value))
                    }
                    std::result::Result::Err(err) => std::result::Result::Err(format!(
                        r#"Unable to convert header value '{value}' into CreatedTeamApiKey - {err}"#
                    )),
                }
            }
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct DiskMetrics {
    /// Mount point of the disk
    #[serde(rename = "mountPoint")]
    #[validate(custom(function = "check_xss_string"))]
    pub mount_point: String,

    /// Device name
    #[serde(rename = "device")]
    #[validate(custom(function = "check_xss_string"))]
    pub device: String,

    /// Filesystem type (e.g., ext4, xfs)
    #[serde(rename = "filesystemType")]
    #[validate(custom(function = "check_xss_string"))]
    pub filesystem_type: String,

    /// Used space in bytes
    #[serde(rename = "usedBytes")]
    pub used_bytes: u64,

    /// Total space in bytes
    #[serde(rename = "totalBytes")]
    pub total_bytes: u64,
}

impl DiskMetrics {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new(
        mount_point: String,
        device: String,
        filesystem_type: String,
        used_bytes: u64,
        total_bytes: u64,
    ) -> DiskMetrics {
        DiskMetrics {
            mount_point,
            device,
            filesystem_type,
            used_bytes,
            total_bytes,
        }
    }
}

/// Converts the DiskMetrics value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for DiskMetrics {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> = vec![
            Some("mountPoint".to_string()),
            Some(self.mount_point.to_string()),
            Some("device".to_string()),
            Some(self.device.to_string()),
            Some("filesystemType".to_string()),
            Some(self.filesystem_type.to_string()),
            Some("usedBytes".to_string()),
            Some(self.used_bytes.to_string()),
            Some("totalBytes".to_string()),
            Some(self.total_bytes.to_string()),
        ];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a DiskMetrics value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for DiskMetrics {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {
            pub mount_point: Vec<String>,
            pub device: Vec<String>,
            pub filesystem_type: Vec<String>,
            pub used_bytes: Vec<u64>,
            pub total_bytes: Vec<u64>,
        }

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing DiskMetrics".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    #[allow(clippy::redundant_clone)]
                    "mountPoint" => intermediate_rep.mount_point.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "device" => intermediate_rep.device.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "filesystemType" => intermediate_rep.filesystem_type.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "usedBytes" => intermediate_rep.used_bytes.push(
                        <u64 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "totalBytes" => intermediate_rep.total_bytes.push(
                        <u64 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    _ => {
                        return std::result::Result::Err(
                            "Unexpected key while parsing DiskMetrics".to_string(),
                        );
                    }
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(DiskMetrics {
            mount_point: intermediate_rep
                .mount_point
                .into_iter()
                .next()
                .ok_or_else(|| "mountPoint missing in DiskMetrics".to_string())?,
            device: intermediate_rep
                .device
                .into_iter()
                .next()
                .ok_or_else(|| "device missing in DiskMetrics".to_string())?,
            filesystem_type: intermediate_rep
                .filesystem_type
                .into_iter()
                .next()
                .ok_or_else(|| "filesystemType missing in DiskMetrics".to_string())?,
            used_bytes: intermediate_rep
                .used_bytes
                .into_iter()
                .next()
                .ok_or_else(|| "usedBytes missing in DiskMetrics".to_string())?,
            total_bytes: intermediate_rep
                .total_bytes
                .into_iter()
                .next()
                .ok_or_else(|| "totalBytes missing in DiskMetrics".to_string())?,
        })
    }
}

// Methods for converting between header::IntoHeaderValue<DiskMetrics> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<DiskMetrics>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<DiskMetrics>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for DiskMetrics - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<DiskMetrics> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => {
                match <DiskMetrics as std::str::FromStr>::from_str(value) {
                    std::result::Result::Ok(value) => {
                        std::result::Result::Ok(header::IntoHeaderValue(value))
                    }
                    std::result::Result::Err(err) => std::result::Result::Err(format!(
                        r#"Unable to convert header value '{value}' into DiskMetrics - {err}"#
                    )),
                }
            }
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

/// Disk size for the sandbox in MiB
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct DiskSizeMb {}

impl DiskSizeMb {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new() -> DiskSizeMb {
        DiskSizeMb {}
    }
}

/// Converts the DiskSizeMb value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for DiskSizeMb {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> = vec![];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a DiskSizeMb value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for DiskSizeMb {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {}

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing DiskSizeMb".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    _ => {
                        return std::result::Result::Err(
                            "Unexpected key while parsing DiskSizeMb".to_string(),
                        );
                    }
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(DiskSizeMb {})
    }
}

// Methods for converting between header::IntoHeaderValue<DiskSizeMb> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<DiskSizeMb>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<DiskSizeMb>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for DiskSizeMb - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<DiskSizeMb> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => {
                match <DiskSizeMb as std::str::FromStr>::from_str(value) {
                    std::result::Result::Ok(value) => {
                        std::result::Result::Ok(header::IntoHeaderValue(value))
                    }
                    std::result::Result::Err(err) => std::result::Result::Err(format!(
                        r#"Unable to convert header value '{value}' into DiskSizeMb - {err}"#
                    )),
                }
            }
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

/// Version of the envd running in the sandbox
#[derive(Debug, Clone, PartialEq, PartialOrd, serde::Serialize, serde::Deserialize)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct EnvdVersion(pub String);

impl validator::Validate for EnvdVersion {
    fn validate(&self) -> std::result::Result<(), validator::ValidationErrors> {
        std::result::Result::Ok(())
    }
}

impl std::convert::From<String> for EnvdVersion {
    fn from(x: String) -> Self {
        EnvdVersion(x)
    }
}

impl std::fmt::Display for EnvdVersion {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl std::str::FromStr for EnvdVersion {
    type Err = std::string::ParseError;
    fn from_str(x: &str) -> std::result::Result<Self, Self::Err> {
        std::result::Result::Ok(EnvdVersion(x.to_string()))
    }
}

impl std::convert::From<EnvdVersion> for String {
    fn from(x: EnvdVersion) -> Self {
        x.0
    }
}

impl std::ops::Deref for EnvdVersion {
    type Target = String;
    fn deref(&self) -> &String {
        &self.0
    }
}

impl std::ops::DerefMut for EnvdVersion {
    fn deref_mut(&mut self) -> &mut String {
        &mut self.0
    }
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct Error {
    /// Error code
    #[serde(rename = "code")]
    pub code: i32,

    /// Error
    #[serde(rename = "message")]
    #[validate(custom(function = "check_xss_string"))]
    pub message: String,
}

impl Error {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new(code: i32, message: String) -> Error {
        Error { code, message }
    }
}

/// Converts the Error value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> = vec![
            Some("code".to_string()),
            Some(self.code.to_string()),
            Some("message".to_string()),
            Some(self.message.to_string()),
        ];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a Error value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for Error {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {
            pub code: Vec<i32>,
            pub message: Vec<String>,
        }

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing Error".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    #[allow(clippy::redundant_clone)]
                    "code" => intermediate_rep.code.push(
                        <i32 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "message" => intermediate_rep.message.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    _ => {
                        return std::result::Result::Err(
                            "Unexpected key while parsing Error".to_string(),
                        );
                    }
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(Error {
            code: intermediate_rep
                .code
                .into_iter()
                .next()
                .ok_or_else(|| "code missing in Error".to_string())?,
            message: intermediate_rep
                .message
                .into_iter()
                .next()
                .ok_or_else(|| "message missing in Error".to_string())?,
        })
    }
}

// Methods for converting between header::IntoHeaderValue<Error> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<Error>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<Error>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for Error - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<Error> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => match <Error as std::str::FromStr>::from_str(value) {
                std::result::Result::Ok(value) => {
                    std::result::Result::Ok(header::IntoHeaderValue(value))
                }
                std::result::Result::Err(err) => std::result::Result::Err(format!(
                    r#"Unable to convert header value '{value}' into Error - {err}"#
                )),
            },
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, serde::Deserialize)]
#[serde(tag = "type")]
#[allow(non_camel_case_types, clippy::large_enum_variant)]
pub enum FromImageRegistry {
    #[serde(alias = "aws")]
    AwsRegistry(models::AwsRegistry),
    #[serde(alias = "gcp")]
    GcpRegistry(models::GcpRegistry),
    #[serde(alias = "registry")]
    GeneralRegistry(models::GeneralRegistry),
}

impl validator::Validate for FromImageRegistry {
    fn validate(&self) -> std::result::Result<(), validator::ValidationErrors> {
        match self {
            Self::AwsRegistry(v) => v.validate(),
            Self::GcpRegistry(v) => v.validate(),
            Self::GeneralRegistry(v) => v.validate(),
        }
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a FromImageRegistry value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for FromImageRegistry {
    type Err = serde_json::Error;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        serde_json::from_str(s)
    }
}

impl serde::Serialize for FromImageRegistry {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        match self {
            Self::AwsRegistry(x) => x.serialize(serializer),
            Self::GcpRegistry(x) => x.serialize(serializer),
            Self::GeneralRegistry(x) => x.serialize(serializer),
        }
    }
}

impl From<models::AwsRegistry> for FromImageRegistry {
    fn from(value: models::AwsRegistry) -> Self {
        Self::AwsRegistry(value)
    }
}
impl From<models::GcpRegistry> for FromImageRegistry {
    fn from(value: models::GcpRegistry) -> Self {
        Self::GcpRegistry(value)
    }
}
impl From<models::GeneralRegistry> for FromImageRegistry {
    fn from(value: models::GeneralRegistry) -> Self {
        Self::GeneralRegistry(value)
    }
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct GcpRegistry {
    /// Type of registry authentication
    /// Note: inline enums are not fully supported by openapi-generator
    #[serde(default = "GcpRegistry::_name_for_r_type")]
    #[serde(serialize_with = "GcpRegistry::_serialize_r_type")]
    #[serde(rename = "type")]
    #[validate(custom(function = "check_xss_string"))]
    pub r_type: String,

    /// Service Account JSON for GCP authentication
    #[serde(rename = "serviceAccountJson")]
    #[validate(custom(function = "check_xss_string"))]
    pub service_account_json: String,
}

impl GcpRegistry {
    fn _name_for_r_type() -> String {
        String::from("gcp")
    }

    fn _serialize_r_type<S>(_: &String, s: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        s.serialize_str(&Self::_name_for_r_type())
    }
}

impl GcpRegistry {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new(service_account_json: String) -> GcpRegistry {
        GcpRegistry {
            r_type: Self::_name_for_r_type(),
            service_account_json,
        }
    }
}

/// Converts the GcpRegistry value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for GcpRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> = vec![
            Some("type".to_string()),
            Some(self.r_type.to_string()),
            Some("serviceAccountJson".to_string()),
            Some(self.service_account_json.to_string()),
        ];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a GcpRegistry value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for GcpRegistry {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {
            pub r_type: Vec<String>,
            pub service_account_json: Vec<String>,
        }

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing GcpRegistry".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    #[allow(clippy::redundant_clone)]
                    "type" => intermediate_rep.r_type.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "serviceAccountJson" => intermediate_rep.service_account_json.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    _ => {
                        return std::result::Result::Err(
                            "Unexpected key while parsing GcpRegistry".to_string(),
                        );
                    }
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(GcpRegistry {
            r_type: intermediate_rep
                .r_type
                .into_iter()
                .next()
                .ok_or_else(|| "type missing in GcpRegistry".to_string())?,
            service_account_json: intermediate_rep
                .service_account_json
                .into_iter()
                .next()
                .ok_or_else(|| "serviceAccountJson missing in GcpRegistry".to_string())?,
        })
    }
}

// Methods for converting between header::IntoHeaderValue<GcpRegistry> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<GcpRegistry>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<GcpRegistry>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for GcpRegistry - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<GcpRegistry> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => {
                match <GcpRegistry as std::str::FromStr>::from_str(value) {
                    std::result::Result::Ok(value) => {
                        std::result::Result::Ok(header::IntoHeaderValue(value))
                    }
                    std::result::Result::Err(err) => std::result::Result::Err(format!(
                        r#"Unable to convert header value '{value}' into GcpRegistry - {err}"#
                    )),
                }
            }
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct GeneralRegistry {
    /// Type of registry authentication
    /// Note: inline enums are not fully supported by openapi-generator
    #[serde(default = "GeneralRegistry::_name_for_r_type")]
    #[serde(serialize_with = "GeneralRegistry::_serialize_r_type")]
    #[serde(rename = "type")]
    #[validate(custom(function = "check_xss_string"))]
    pub r_type: String,

    /// Username to use for the registry
    #[serde(rename = "username")]
    #[validate(custom(function = "check_xss_string"))]
    pub username: String,

    /// Password to use for the registry
    #[serde(rename = "password")]
    #[validate(custom(function = "check_xss_string"))]
    pub password: String,
}

impl GeneralRegistry {
    fn _name_for_r_type() -> String {
        String::from("registry")
    }

    fn _serialize_r_type<S>(_: &String, s: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        s.serialize_str(&Self::_name_for_r_type())
    }
}

impl GeneralRegistry {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new(username: String, password: String) -> GeneralRegistry {
        GeneralRegistry {
            r_type: Self::_name_for_r_type(),
            username,
            password,
        }
    }
}

/// Converts the GeneralRegistry value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for GeneralRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> = vec![
            Some("type".to_string()),
            Some(self.r_type.to_string()),
            Some("username".to_string()),
            Some(self.username.to_string()),
            Some("password".to_string()),
            Some(self.password.to_string()),
        ];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a GeneralRegistry value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for GeneralRegistry {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {
            pub r_type: Vec<String>,
            pub username: Vec<String>,
            pub password: Vec<String>,
        }

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing GeneralRegistry".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    #[allow(clippy::redundant_clone)]
                    "type" => intermediate_rep.r_type.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "username" => intermediate_rep.username.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "password" => intermediate_rep.password.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    _ => {
                        return std::result::Result::Err(
                            "Unexpected key while parsing GeneralRegistry".to_string(),
                        );
                    }
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(GeneralRegistry {
            r_type: intermediate_rep
                .r_type
                .into_iter()
                .next()
                .ok_or_else(|| "type missing in GeneralRegistry".to_string())?,
            username: intermediate_rep
                .username
                .into_iter()
                .next()
                .ok_or_else(|| "username missing in GeneralRegistry".to_string())?,
            password: intermediate_rep
                .password
                .into_iter()
                .next()
                .ok_or_else(|| "password missing in GeneralRegistry".to_string())?,
        })
    }
}

// Methods for converting between header::IntoHeaderValue<GeneralRegistry> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<GeneralRegistry>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<GeneralRegistry>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for GeneralRegistry - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<GeneralRegistry> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => {
                match <GeneralRegistry as std::str::FromStr>::from_str(value) {
                    std::result::Result::Ok(value) => {
                        std::result::Result::Ok(header::IntoHeaderValue(value))
                    }
                    std::result::Result::Err(err) => std::result::Result::Err(format!(
                        r#"Unable to convert header value '{value}' into GeneralRegistry - {err}"#
                    )),
                }
            }
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct IdentifierMaskingDetails {
    /// Prefix that identifies the token or key type
    #[serde(rename = "prefix")]
    #[validate(custom(function = "check_xss_string"))]
    pub prefix: String,

    /// Length of the token or key value after the prefix
    #[serde(rename = "valueLength")]
    pub value_length: i32,

    /// Prefix used in masked version of the token or key
    #[serde(rename = "maskedValuePrefix")]
    #[validate(custom(function = "check_xss_string"))]
    pub masked_value_prefix: String,

    /// Suffix used in masked version of the token or key
    #[serde(rename = "maskedValueSuffix")]
    #[validate(custom(function = "check_xss_string"))]
    pub masked_value_suffix: String,
}

impl IdentifierMaskingDetails {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new(
        prefix: String,
        value_length: i32,
        masked_value_prefix: String,
        masked_value_suffix: String,
    ) -> IdentifierMaskingDetails {
        IdentifierMaskingDetails {
            prefix,
            value_length,
            masked_value_prefix,
            masked_value_suffix,
        }
    }
}

/// Converts the IdentifierMaskingDetails value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for IdentifierMaskingDetails {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> = vec![
            Some("prefix".to_string()),
            Some(self.prefix.to_string()),
            Some("valueLength".to_string()),
            Some(self.value_length.to_string()),
            Some("maskedValuePrefix".to_string()),
            Some(self.masked_value_prefix.to_string()),
            Some("maskedValueSuffix".to_string()),
            Some(self.masked_value_suffix.to_string()),
        ];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a IdentifierMaskingDetails value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for IdentifierMaskingDetails {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {
            pub prefix: Vec<String>,
            pub value_length: Vec<i32>,
            pub masked_value_prefix: Vec<String>,
            pub masked_value_suffix: Vec<String>,
        }

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing IdentifierMaskingDetails".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    #[allow(clippy::redundant_clone)]
                    "prefix" => intermediate_rep.prefix.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "valueLength" => intermediate_rep.value_length.push(
                        <i32 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "maskedValuePrefix" => intermediate_rep.masked_value_prefix.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "maskedValueSuffix" => intermediate_rep.masked_value_suffix.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    _ => {
                        return std::result::Result::Err(
                            "Unexpected key while parsing IdentifierMaskingDetails".to_string(),
                        );
                    }
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(IdentifierMaskingDetails {
            prefix: intermediate_rep
                .prefix
                .into_iter()
                .next()
                .ok_or_else(|| "prefix missing in IdentifierMaskingDetails".to_string())?,
            value_length: intermediate_rep
                .value_length
                .into_iter()
                .next()
                .ok_or_else(|| "valueLength missing in IdentifierMaskingDetails".to_string())?,
            masked_value_prefix: intermediate_rep
                .masked_value_prefix
                .into_iter()
                .next()
                .ok_or_else(|| {
                    "maskedValuePrefix missing in IdentifierMaskingDetails".to_string()
                })?,
            masked_value_suffix: intermediate_rep
                .masked_value_suffix
                .into_iter()
                .next()
                .ok_or_else(|| {
                    "maskedValueSuffix missing in IdentifierMaskingDetails".to_string()
                })?,
        })
    }
}

// Methods for converting between header::IntoHeaderValue<IdentifierMaskingDetails> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<IdentifierMaskingDetails>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<IdentifierMaskingDetails>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for IdentifierMaskingDetails - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<IdentifierMaskingDetails> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => {
                match <IdentifierMaskingDetails as std::str::FromStr>::from_str(value) {
                    std::result::Result::Ok(value) => {
                        std::result::Result::Ok(header::IntoHeaderValue(value))
                    }
                    std::result::Result::Err(err) => std::result::Result::Err(format!(
                        r#"Unable to convert header value '{value}' into IdentifierMaskingDetails - {err}"#
                    )),
                }
            }
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

/// AgentENV extension.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct ImagePullRequest {
    /// Registry image reference, such as `python:3.12` or `docker.io/library/python:3.12`. Short references resolve as for cold starts.
    #[serde(rename = "image")]
    #[validate(custom(function = "check_xss_string"))]
    pub image: String,
}

impl ImagePullRequest {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new(image: String) -> ImagePullRequest {
        ImagePullRequest { image }
    }
}

/// Converts the ImagePullRequest value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for ImagePullRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> =
            vec![Some("image".to_string()), Some(self.image.to_string())];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a ImagePullRequest value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for ImagePullRequest {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {
            pub image: Vec<String>,
        }

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing ImagePullRequest".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    #[allow(clippy::redundant_clone)]
                    "image" => intermediate_rep.image.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    _ => {
                        return std::result::Result::Err(
                            "Unexpected key while parsing ImagePullRequest".to_string(),
                        );
                    }
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(ImagePullRequest {
            image: intermediate_rep
                .image
                .into_iter()
                .next()
                .ok_or_else(|| "image missing in ImagePullRequest".to_string())?,
        })
    }
}

// Methods for converting between header::IntoHeaderValue<ImagePullRequest> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<ImagePullRequest>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<ImagePullRequest>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for ImagePullRequest - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<ImagePullRequest> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => {
                match <ImagePullRequest as std::str::FromStr>::from_str(value) {
                    std::result::Result::Ok(value) => {
                        std::result::Result::Ok(header::IntoHeaderValue(value))
                    }
                    std::result::Result::Err(err) => std::result::Result::Err(format!(
                        r#"Unable to convert header value '{value}' into ImagePullRequest - {err}"#
                    )),
                }
            }
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct ListedSandbox {
    /// Identifier of the template from which is the sandbox created
    #[serde(rename = "templateID")]
    #[validate(custom(function = "check_xss_string"))]
    pub template_id: String,

    /// Alias of the template
    #[serde(rename = "alias")]
    #[validate(custom(function = "check_xss_string"))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub alias: Option<String>,

    /// Identifier of the sandbox
    #[serde(rename = "sandboxID")]
    #[validate(custom(function = "check_xss_string"))]
    pub sandbox_id: String,

    /// Identifier of the client
    #[serde(rename = "clientID")]
    #[validate(custom(function = "check_xss_string"))]
    pub client_id: String,

    /// Time when the sandbox was started
    #[serde(rename = "startedAt")]
    pub started_at: chrono::DateTime<chrono::Utc>,

    /// Time when the sandbox will expire
    #[serde(rename = "endAt")]
    pub end_at: chrono::DateTime<chrono::Utc>,

    /// CPU cores for the sandbox
    #[serde(rename = "cpuCount")]
    #[validate(range(min = 1u32))]
    pub cpu_count: u32,

    /// Memory for the sandbox in MiB
    #[serde(rename = "memoryMB")]
    #[validate(range(min = 128u32))]
    pub memory_mb: u32,

    /// Disk size for the sandbox in MiB
    #[serde(rename = "diskSizeMB")]
    #[validate(range(min = 0u32))]
    pub disk_size_mb: u32,

    #[serde(rename = "metadata")]
    #[validate(custom(function = "check_xss_map_string"))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub metadata: Option<std::collections::HashMap<String, String>>,

    #[serde(rename = "state")]
    #[validate(nested)]
    pub state: models::SandboxState,

    /// Version of the envd running in the sandbox
    #[serde(rename = "envdVersion")]
    #[validate(custom(function = "check_xss_string"))]
    pub envd_version: String,

    /// Seconds the sandbox may stay paused and unused before it is deleted. Null when no retention is set.
    #[serde(rename = "pausedRetentionSeconds")]
    pub paused_retention_seconds: Nullable<i64>,

    /// When the paused sandbox will be deleted. Null while the sandbox is not paused. For a paused sandbox it is the earlier of the paused retention deadline and, when the timeout action is kill (autoPause false), the timeout deadline (endAt); null when neither applies.
    #[serde(rename = "expiresAt")]
    pub expires_at: Nullable<chrono::DateTime<chrono::Utc>>,

    #[serde(rename = "volumeMounts")]
    #[validate(nested)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub volume_mounts: Option<Vec<models::SandboxVolumeMount>>,
}

impl ListedSandbox {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new(
        template_id: String,
        sandbox_id: String,
        client_id: String,
        started_at: chrono::DateTime<chrono::Utc>,
        end_at: chrono::DateTime<chrono::Utc>,
        cpu_count: u32,
        memory_mb: u32,
        disk_size_mb: u32,
        state: models::SandboxState,
        envd_version: String,
        paused_retention_seconds: Nullable<i64>,
        expires_at: Nullable<chrono::DateTime<chrono::Utc>>,
    ) -> ListedSandbox {
        ListedSandbox {
            template_id,
            alias: None,
            sandbox_id,
            client_id,
            started_at,
            end_at,
            cpu_count,
            memory_mb,
            disk_size_mb,
            metadata: None,
            state,
            envd_version,
            paused_retention_seconds,
            expires_at,
            volume_mounts: None,
        }
    }
}

/// Converts the ListedSandbox value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for ListedSandbox {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> = vec![
            Some("templateID".to_string()),
            Some(self.template_id.to_string()),
            self.alias
                .as_ref()
                .map(|alias| ["alias".to_string(), alias.to_string()].join(",")),
            Some("sandboxID".to_string()),
            Some(self.sandbox_id.to_string()),
            Some("clientID".to_string()),
            Some(self.client_id.to_string()),
            // Skipping startedAt in query parameter serialization

            // Skipping endAt in query parameter serialization
            Some("cpuCount".to_string()),
            Some(self.cpu_count.to_string()),
            Some("memoryMB".to_string()),
            Some(self.memory_mb.to_string()),
            Some("diskSizeMB".to_string()),
            Some(self.disk_size_mb.to_string()),
            // Skipping metadata in query parameter serialization

            // Skipping state in query parameter serialization
            Some("envdVersion".to_string()),
            Some(self.envd_version.to_string()),
            Some("pausedRetentionSeconds".to_string()),
            Some(
                self.paused_retention_seconds
                    .as_ref()
                    .map_or("null".to_string(), |x| x.to_string()),
            ),
            // Skipping expiresAt in query parameter serialization

            // Skipping volumeMounts in query parameter serialization
        ];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a ListedSandbox value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for ListedSandbox {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {
            pub template_id: Vec<String>,
            pub alias: Vec<String>,
            pub sandbox_id: Vec<String>,
            pub client_id: Vec<String>,
            pub started_at: Vec<chrono::DateTime<chrono::Utc>>,
            pub end_at: Vec<chrono::DateTime<chrono::Utc>>,
            pub cpu_count: Vec<u32>,
            pub memory_mb: Vec<u32>,
            pub disk_size_mb: Vec<u32>,
            pub metadata: Vec<std::collections::HashMap<String, String>>,
            pub state: Vec<models::SandboxState>,
            pub envd_version: Vec<String>,
            pub paused_retention_seconds: Vec<i64>,
            pub expires_at: Vec<chrono::DateTime<chrono::Utc>>,
            pub volume_mounts: Vec<Vec<models::SandboxVolumeMount>>,
        }

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing ListedSandbox".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    #[allow(clippy::redundant_clone)]
                    "templateID" => intermediate_rep.template_id.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "alias" => intermediate_rep.alias.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "sandboxID" => intermediate_rep.sandbox_id.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "clientID" => intermediate_rep.client_id.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "startedAt" => intermediate_rep.started_at.push(
                        <chrono::DateTime<chrono::Utc> as std::str::FromStr>::from_str(val)
                            .map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "endAt" => intermediate_rep.end_at.push(
                        <chrono::DateTime<chrono::Utc> as std::str::FromStr>::from_str(val)
                            .map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "cpuCount" => intermediate_rep.cpu_count.push(
                        <u32 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "memoryMB" => intermediate_rep.memory_mb.push(
                        <u32 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "diskSizeMB" => intermediate_rep.disk_size_mb.push(
                        <u32 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    "metadata" => {
                        return std::result::Result::Err(
                            "Parsing a container in this style is not supported in ListedSandbox"
                                .to_string(),
                        );
                    }
                    #[allow(clippy::redundant_clone)]
                    "state" => intermediate_rep.state.push(
                        <models::SandboxState as std::str::FromStr>::from_str(val)
                            .map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "envdVersion" => intermediate_rep.envd_version.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    "pausedRetentionSeconds" => return std::result::Result::Err(
                        "Parsing a nullable type in this style is not supported in ListedSandbox"
                            .to_string(),
                    ),
                    "expiresAt" => return std::result::Result::Err(
                        "Parsing a nullable type in this style is not supported in ListedSandbox"
                            .to_string(),
                    ),
                    "volumeMounts" => {
                        return std::result::Result::Err(
                            "Parsing a container in this style is not supported in ListedSandbox"
                                .to_string(),
                        );
                    }
                    _ => {
                        return std::result::Result::Err(
                            "Unexpected key while parsing ListedSandbox".to_string(),
                        );
                    }
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(ListedSandbox {
            template_id: intermediate_rep
                .template_id
                .into_iter()
                .next()
                .ok_or_else(|| "templateID missing in ListedSandbox".to_string())?,
            alias: intermediate_rep.alias.into_iter().next(),
            sandbox_id: intermediate_rep
                .sandbox_id
                .into_iter()
                .next()
                .ok_or_else(|| "sandboxID missing in ListedSandbox".to_string())?,
            client_id: intermediate_rep
                .client_id
                .into_iter()
                .next()
                .ok_or_else(|| "clientID missing in ListedSandbox".to_string())?,
            started_at: intermediate_rep
                .started_at
                .into_iter()
                .next()
                .ok_or_else(|| "startedAt missing in ListedSandbox".to_string())?,
            end_at: intermediate_rep
                .end_at
                .into_iter()
                .next()
                .ok_or_else(|| "endAt missing in ListedSandbox".to_string())?,
            cpu_count: intermediate_rep
                .cpu_count
                .into_iter()
                .next()
                .ok_or_else(|| "cpuCount missing in ListedSandbox".to_string())?,
            memory_mb: intermediate_rep
                .memory_mb
                .into_iter()
                .next()
                .ok_or_else(|| "memoryMB missing in ListedSandbox".to_string())?,
            disk_size_mb: intermediate_rep
                .disk_size_mb
                .into_iter()
                .next()
                .ok_or_else(|| "diskSizeMB missing in ListedSandbox".to_string())?,
            metadata: intermediate_rep.metadata.into_iter().next(),
            state: intermediate_rep
                .state
                .into_iter()
                .next()
                .ok_or_else(|| "state missing in ListedSandbox".to_string())?,
            envd_version: intermediate_rep
                .envd_version
                .into_iter()
                .next()
                .ok_or_else(|| "envdVersion missing in ListedSandbox".to_string())?,
            paused_retention_seconds: std::result::Result::Err(
                "Nullable types not supported in ListedSandbox".to_string(),
            )?,
            expires_at: std::result::Result::Err(
                "Nullable types not supported in ListedSandbox".to_string(),
            )?,
            volume_mounts: intermediate_rep.volume_mounts.into_iter().next(),
        })
    }
}

// Methods for converting between header::IntoHeaderValue<ListedSandbox> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<ListedSandbox>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<ListedSandbox>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for ListedSandbox - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<ListedSandbox> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => {
                match <ListedSandbox as std::str::FromStr>::from_str(value) {
                    std::result::Result::Ok(value) => {
                        std::result::Result::Ok(header::IntoHeaderValue(value))
                    }
                    std::result::Result::Err(err) => std::result::Result::Err(format!(
                        r#"Unable to convert header value '{value}' into ListedSandbox - {err}"#
                    )),
                }
            }
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

/// State of the sandbox
/// Enumeration of values.
/// Since this enum's variants do not hold data, we can easily define them as `#[repr(C)]`
/// which helps with FFI.
#[allow(non_camel_case_types, clippy::large_enum_variant)]
#[repr(C)]
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, serde::Serialize, serde::Deserialize,
)]
#[cfg_attr(feature = "conversion", derive(frunk_enum_derive::LabelledGenericEnum))]
pub enum LogLevel {
    #[serde(rename = "debug")]
    Debug,
    #[serde(rename = "info")]
    Info,
    #[serde(rename = "warn")]
    Warn,
    #[serde(rename = "error")]
    Error,
}

impl validator::Validate for LogLevel {
    fn validate(&self) -> std::result::Result<(), validator::ValidationErrors> {
        std::result::Result::Ok(())
    }
}

impl std::fmt::Display for LogLevel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match *self {
            LogLevel::Debug => write!(f, "debug"),
            LogLevel::Info => write!(f, "info"),
            LogLevel::Warn => write!(f, "warn"),
            LogLevel::Error => write!(f, "error"),
        }
    }
}

impl std::str::FromStr for LogLevel {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        match s {
            "debug" => std::result::Result::Ok(LogLevel::Debug),
            "info" => std::result::Result::Ok(LogLevel::Info),
            "warn" => std::result::Result::Ok(LogLevel::Warn),
            "error" => std::result::Result::Ok(LogLevel::Error),
            _ => std::result::Result::Err(format!(r#"Value not valid: {s}"#)),
        }
    }
}

/// Direction of the logs that should be returned
/// Enumeration of values.
/// Since this enum's variants do not hold data, we can easily define them as `#[repr(C)]`
/// which helps with FFI.
#[allow(non_camel_case_types, clippy::large_enum_variant)]
#[repr(C)]
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, serde::Serialize, serde::Deserialize,
)]
#[cfg_attr(feature = "conversion", derive(frunk_enum_derive::LabelledGenericEnum))]
pub enum LogsDirection {
    #[serde(rename = "forward")]
    LogsDirectionForward,
    #[serde(rename = "backward")]
    LogsDirectionBackward,
}

impl validator::Validate for LogsDirection {
    fn validate(&self) -> std::result::Result<(), validator::ValidationErrors> {
        std::result::Result::Ok(())
    }
}

impl std::fmt::Display for LogsDirection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match *self {
            LogsDirection::LogsDirectionForward => write!(f, "forward"),
            LogsDirection::LogsDirectionBackward => write!(f, "backward"),
        }
    }
}

impl std::str::FromStr for LogsDirection {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        match s {
            "forward" => std::result::Result::Ok(LogsDirection::LogsDirectionForward),
            "backward" => std::result::Result::Ok(LogsDirection::LogsDirectionBackward),
            _ => std::result::Result::Err(format!(r#"Value not valid: {s}"#)),
        }
    }
}

/// Source of the logs that should be returned
/// Enumeration of values.
/// Since this enum's variants do not hold data, we can easily define them as `#[repr(C)]`
/// which helps with FFI.
#[allow(non_camel_case_types, clippy::large_enum_variant)]
#[repr(C)]
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, serde::Serialize, serde::Deserialize,
)]
#[cfg_attr(feature = "conversion", derive(frunk_enum_derive::LabelledGenericEnum))]
pub enum LogsSource {
    #[serde(rename = "temporary")]
    LogsSourceTemporary,
    #[serde(rename = "persistent")]
    LogsSourcePersistent,
}

impl validator::Validate for LogsSource {
    fn validate(&self) -> std::result::Result<(), validator::ValidationErrors> {
        std::result::Result::Ok(())
    }
}

impl std::fmt::Display for LogsSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match *self {
            LogsSource::LogsSourceTemporary => write!(f, "temporary"),
            LogsSource::LogsSourcePersistent => write!(f, "persistent"),
        }
    }
}

impl std::str::FromStr for LogsSource {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        match s {
            "temporary" => std::result::Result::Ok(LogsSource::LogsSourceTemporary),
            "persistent" => std::result::Result::Ok(LogsSource::LogsSourcePersistent),
            _ => std::result::Result::Err(format!(r#"Value not valid: {s}"#)),
        }
    }
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct MachineInfo {
    /// CPU family of the node
    #[serde(rename = "cpuFamily")]
    #[validate(custom(function = "check_xss_string"))]
    pub cpu_family: String,

    /// CPU model of the node
    #[serde(rename = "cpuModel")]
    #[validate(custom(function = "check_xss_string"))]
    pub cpu_model: String,

    /// CPU model name of the node
    #[serde(rename = "cpuModelName")]
    #[validate(custom(function = "check_xss_string"))]
    pub cpu_model_name: String,

    /// CPU architecture of the node
    #[serde(rename = "cpuArchitecture")]
    #[validate(custom(function = "check_xss_string"))]
    pub cpu_architecture: String,

    /// Cluster-level CPU configuration assigned by the scheduler; empty until the node reports one
    #[serde(rename = "cpuConfigJSON")]
    #[validate(custom(function = "check_xss_string"))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cpu_config_json: Option<String>,
}

impl MachineInfo {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new(
        cpu_family: String,
        cpu_model: String,
        cpu_model_name: String,
        cpu_architecture: String,
    ) -> MachineInfo {
        MachineInfo {
            cpu_family,
            cpu_model,
            cpu_model_name,
            cpu_architecture,
            cpu_config_json: None,
        }
    }
}

/// Converts the MachineInfo value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for MachineInfo {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> = vec![
            Some("cpuFamily".to_string()),
            Some(self.cpu_family.to_string()),
            Some("cpuModel".to_string()),
            Some(self.cpu_model.to_string()),
            Some("cpuModelName".to_string()),
            Some(self.cpu_model_name.to_string()),
            Some("cpuArchitecture".to_string()),
            Some(self.cpu_architecture.to_string()),
            self.cpu_config_json.as_ref().map(|cpu_config_json| {
                ["cpuConfigJSON".to_string(), cpu_config_json.to_string()].join(",")
            }),
        ];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a MachineInfo value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for MachineInfo {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {
            pub cpu_family: Vec<String>,
            pub cpu_model: Vec<String>,
            pub cpu_model_name: Vec<String>,
            pub cpu_architecture: Vec<String>,
            pub cpu_config_json: Vec<String>,
        }

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing MachineInfo".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    #[allow(clippy::redundant_clone)]
                    "cpuFamily" => intermediate_rep.cpu_family.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "cpuModel" => intermediate_rep.cpu_model.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "cpuModelName" => intermediate_rep.cpu_model_name.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "cpuArchitecture" => intermediate_rep.cpu_architecture.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "cpuConfigJSON" => intermediate_rep.cpu_config_json.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    _ => {
                        return std::result::Result::Err(
                            "Unexpected key while parsing MachineInfo".to_string(),
                        );
                    }
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(MachineInfo {
            cpu_family: intermediate_rep
                .cpu_family
                .into_iter()
                .next()
                .ok_or_else(|| "cpuFamily missing in MachineInfo".to_string())?,
            cpu_model: intermediate_rep
                .cpu_model
                .into_iter()
                .next()
                .ok_or_else(|| "cpuModel missing in MachineInfo".to_string())?,
            cpu_model_name: intermediate_rep
                .cpu_model_name
                .into_iter()
                .next()
                .ok_or_else(|| "cpuModelName missing in MachineInfo".to_string())?,
            cpu_architecture: intermediate_rep
                .cpu_architecture
                .into_iter()
                .next()
                .ok_or_else(|| "cpuArchitecture missing in MachineInfo".to_string())?,
            cpu_config_json: intermediate_rep.cpu_config_json.into_iter().next(),
        })
    }
}

// Methods for converting between header::IntoHeaderValue<MachineInfo> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<MachineInfo>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<MachineInfo>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for MachineInfo - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<MachineInfo> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => {
                match <MachineInfo as std::str::FromStr>::from_str(value) {
                    std::result::Result::Ok(value) => {
                        std::result::Result::Ok(header::IntoHeaderValue(value))
                    }
                    std::result::Result::Err(err) => std::result::Result::Err(format!(
                        r#"Unable to convert header value '{value}' into MachineInfo - {err}"#
                    )),
                }
            }
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct ManagementProject {
    #[serde(rename = "id")]
    #[validate(custom(function = "check_xss_string"))]
    pub id: String,

    #[serde(rename = "cluster_id")]
    #[validate(custom(function = "check_xss_string"))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cluster_id: Option<String>,

    #[serde(rename = "name")]
    #[validate(custom(function = "check_xss_string"))]
    pub name: String,

    #[serde(rename = "slug")]
    #[validate(custom(function = "check_xss_string"))]
    pub slug: String,

    #[serde(rename = "email")]
    #[validate(custom(function = "check_xss_string"))]
    pub email: String,
}

impl ManagementProject {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new(id: String, name: String, slug: String, email: String) -> ManagementProject {
        ManagementProject {
            id,
            cluster_id: None,
            name,
            slug,
            email,
        }
    }
}

/// Converts the ManagementProject value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for ManagementProject {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> = vec![
            Some("id".to_string()),
            Some(self.id.to_string()),
            self.cluster_id
                .as_ref()
                .map(|cluster_id| ["cluster_id".to_string(), cluster_id.to_string()].join(",")),
            Some("name".to_string()),
            Some(self.name.to_string()),
            Some("slug".to_string()),
            Some(self.slug.to_string()),
            Some("email".to_string()),
            Some(self.email.to_string()),
        ];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a ManagementProject value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for ManagementProject {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {
            pub id: Vec<String>,
            pub cluster_id: Vec<String>,
            pub name: Vec<String>,
            pub slug: Vec<String>,
            pub email: Vec<String>,
        }

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing ManagementProject".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    #[allow(clippy::redundant_clone)]
                    "id" => intermediate_rep.id.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "cluster_id" => intermediate_rep.cluster_id.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "name" => intermediate_rep.name.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "slug" => intermediate_rep.slug.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "email" => intermediate_rep.email.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    _ => {
                        return std::result::Result::Err(
                            "Unexpected key while parsing ManagementProject".to_string(),
                        );
                    }
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(ManagementProject {
            id: intermediate_rep
                .id
                .into_iter()
                .next()
                .ok_or_else(|| "id missing in ManagementProject".to_string())?,
            cluster_id: intermediate_rep.cluster_id.into_iter().next(),
            name: intermediate_rep
                .name
                .into_iter()
                .next()
                .ok_or_else(|| "name missing in ManagementProject".to_string())?,
            slug: intermediate_rep
                .slug
                .into_iter()
                .next()
                .ok_or_else(|| "slug missing in ManagementProject".to_string())?,
            email: intermediate_rep
                .email
                .into_iter()
                .next()
                .ok_or_else(|| "email missing in ManagementProject".to_string())?,
        })
    }
}

// Methods for converting between header::IntoHeaderValue<ManagementProject> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<ManagementProject>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<ManagementProject>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for ManagementProject - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<ManagementProject> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => {
                match <ManagementProject as std::str::FromStr>::from_str(value) {
                    std::result::Result::Ok(value) => {
                        std::result::Result::Ok(header::IntoHeaderValue(value))
                    }
                    std::result::Result::Err(err) => std::result::Result::Err(format!(
                        r#"Unable to convert header value '{value}' into ManagementProject - {err}"#
                    )),
                }
            }
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

/// Effective limits for a project. Setting `max_vcpu`, `max_ram_mb`, or `max_sandbox_length_hours` to `0` disables that limit (unlimited).
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct ManagementProjectLimits {
    #[serde(rename = "revision")]
    pub revision: i64,

    #[serde(rename = "concurrent_sandboxes")]
    pub concurrent_sandboxes: i32,

    #[serde(rename = "max_sandbox_length_hours")]
    pub max_sandbox_length_hours: i32,

    #[serde(rename = "max_vcpu")]
    pub max_vcpu: i32,

    #[serde(rename = "max_ram_mb")]
    pub max_ram_mb: i64,

    #[serde(rename = "disk_mb")]
    pub disk_mb: i64,

    #[serde(rename = "concurrent_template_builds")]
    pub concurrent_template_builds: i32,

    #[serde(rename = "events_ttl_days")]
    pub events_ttl_days: i32,

    #[serde(rename = "default_free_disk_size_mb")]
    pub default_free_disk_size_mb: i64,

    #[serde(rename = "max_free_disk_size_mb")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_free_disk_size_mb: Option<i64>,

    #[serde(rename = "max_disk_size_mb")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_disk_size_mb: Option<i64>,

    #[serde(rename = "api_team_rps_list")]
    pub api_team_rps_list: i64,

    #[serde(rename = "api_team_rps_delete")]
    pub api_team_rps_delete: i64,

    #[serde(rename = "max_secrets")]
    pub max_secrets: i32,

    #[serde(rename = "decided_at")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub decided_at: Option<chrono::DateTime<chrono::Utc>>,
}

impl ManagementProjectLimits {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new(
        revision: i64,
        concurrent_sandboxes: i32,
        max_sandbox_length_hours: i32,
        max_vcpu: i32,
        max_ram_mb: i64,
        disk_mb: i64,
        concurrent_template_builds: i32,
        events_ttl_days: i32,
        default_free_disk_size_mb: i64,
        api_team_rps_list: i64,
        api_team_rps_delete: i64,
        max_secrets: i32,
    ) -> ManagementProjectLimits {
        ManagementProjectLimits {
            revision,
            concurrent_sandboxes,
            max_sandbox_length_hours,
            max_vcpu,
            max_ram_mb,
            disk_mb,
            concurrent_template_builds,
            events_ttl_days,
            default_free_disk_size_mb,
            max_free_disk_size_mb: None,
            max_disk_size_mb: None,
            api_team_rps_list,
            api_team_rps_delete,
            max_secrets,
            decided_at: None,
        }
    }
}

/// Converts the ManagementProjectLimits value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for ManagementProjectLimits {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> = vec![
            Some("revision".to_string()),
            Some(self.revision.to_string()),
            Some("concurrent_sandboxes".to_string()),
            Some(self.concurrent_sandboxes.to_string()),
            Some("max_sandbox_length_hours".to_string()),
            Some(self.max_sandbox_length_hours.to_string()),
            Some("max_vcpu".to_string()),
            Some(self.max_vcpu.to_string()),
            Some("max_ram_mb".to_string()),
            Some(self.max_ram_mb.to_string()),
            Some("disk_mb".to_string()),
            Some(self.disk_mb.to_string()),
            Some("concurrent_template_builds".to_string()),
            Some(self.concurrent_template_builds.to_string()),
            Some("events_ttl_days".to_string()),
            Some(self.events_ttl_days.to_string()),
            Some("default_free_disk_size_mb".to_string()),
            Some(self.default_free_disk_size_mb.to_string()),
            self.max_free_disk_size_mb
                .as_ref()
                .map(|max_free_disk_size_mb| {
                    [
                        "max_free_disk_size_mb".to_string(),
                        max_free_disk_size_mb.to_string(),
                    ]
                    .join(",")
                }),
            self.max_disk_size_mb.as_ref().map(|max_disk_size_mb| {
                ["max_disk_size_mb".to_string(), max_disk_size_mb.to_string()].join(",")
            }),
            Some("api_team_rps_list".to_string()),
            Some(self.api_team_rps_list.to_string()),
            Some("api_team_rps_delete".to_string()),
            Some(self.api_team_rps_delete.to_string()),
            Some("max_secrets".to_string()),
            Some(self.max_secrets.to_string()),
            // Skipping decided_at in query parameter serialization
        ];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a ManagementProjectLimits value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for ManagementProjectLimits {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {
            pub revision: Vec<i64>,
            pub concurrent_sandboxes: Vec<i32>,
            pub max_sandbox_length_hours: Vec<i32>,
            pub max_vcpu: Vec<i32>,
            pub max_ram_mb: Vec<i64>,
            pub disk_mb: Vec<i64>,
            pub concurrent_template_builds: Vec<i32>,
            pub events_ttl_days: Vec<i32>,
            pub default_free_disk_size_mb: Vec<i64>,
            pub max_free_disk_size_mb: Vec<i64>,
            pub max_disk_size_mb: Vec<i64>,
            pub api_team_rps_list: Vec<i64>,
            pub api_team_rps_delete: Vec<i64>,
            pub max_secrets: Vec<i32>,
            pub decided_at: Vec<chrono::DateTime<chrono::Utc>>,
        }

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing ManagementProjectLimits".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    #[allow(clippy::redundant_clone)]
                    "revision" => intermediate_rep.revision.push(
                        <i64 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "concurrent_sandboxes" => intermediate_rep.concurrent_sandboxes.push(
                        <i32 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "max_sandbox_length_hours" => intermediate_rep.max_sandbox_length_hours.push(
                        <i32 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "max_vcpu" => intermediate_rep.max_vcpu.push(
                        <i32 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "max_ram_mb" => intermediate_rep.max_ram_mb.push(
                        <i64 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "disk_mb" => intermediate_rep.disk_mb.push(
                        <i64 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "concurrent_template_builds" => {
                        intermediate_rep.concurrent_template_builds.push(
                            <i32 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                        )
                    }
                    #[allow(clippy::redundant_clone)]
                    "events_ttl_days" => intermediate_rep.events_ttl_days.push(
                        <i32 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "default_free_disk_size_mb" => intermediate_rep.default_free_disk_size_mb.push(
                        <i64 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "max_free_disk_size_mb" => intermediate_rep.max_free_disk_size_mb.push(
                        <i64 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "max_disk_size_mb" => intermediate_rep.max_disk_size_mb.push(
                        <i64 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "api_team_rps_list" => intermediate_rep.api_team_rps_list.push(
                        <i64 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "api_team_rps_delete" => intermediate_rep.api_team_rps_delete.push(
                        <i64 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "max_secrets" => intermediate_rep.max_secrets.push(
                        <i32 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "decided_at" => intermediate_rep.decided_at.push(
                        <chrono::DateTime<chrono::Utc> as std::str::FromStr>::from_str(val)
                            .map_err(|x| x.to_string())?,
                    ),
                    _ => {
                        return std::result::Result::Err(
                            "Unexpected key while parsing ManagementProjectLimits".to_string(),
                        );
                    }
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(ManagementProjectLimits {
            revision: intermediate_rep
                .revision
                .into_iter()
                .next()
                .ok_or_else(|| "revision missing in ManagementProjectLimits".to_string())?,
            concurrent_sandboxes: intermediate_rep
                .concurrent_sandboxes
                .into_iter()
                .next()
                .ok_or_else(|| {
                    "concurrent_sandboxes missing in ManagementProjectLimits".to_string()
                })?,
            max_sandbox_length_hours: intermediate_rep
                .max_sandbox_length_hours
                .into_iter()
                .next()
                .ok_or_else(|| {
                    "max_sandbox_length_hours missing in ManagementProjectLimits".to_string()
                })?,
            max_vcpu: intermediate_rep
                .max_vcpu
                .into_iter()
                .next()
                .ok_or_else(|| "max_vcpu missing in ManagementProjectLimits".to_string())?,
            max_ram_mb: intermediate_rep
                .max_ram_mb
                .into_iter()
                .next()
                .ok_or_else(|| "max_ram_mb missing in ManagementProjectLimits".to_string())?,
            disk_mb: intermediate_rep
                .disk_mb
                .into_iter()
                .next()
                .ok_or_else(|| "disk_mb missing in ManagementProjectLimits".to_string())?,
            concurrent_template_builds: intermediate_rep
                .concurrent_template_builds
                .into_iter()
                .next()
                .ok_or_else(|| {
                    "concurrent_template_builds missing in ManagementProjectLimits".to_string()
                })?,
            events_ttl_days: intermediate_rep
                .events_ttl_days
                .into_iter()
                .next()
                .ok_or_else(|| "events_ttl_days missing in ManagementProjectLimits".to_string())?,
            default_free_disk_size_mb: intermediate_rep
                .default_free_disk_size_mb
                .into_iter()
                .next()
                .ok_or_else(|| {
                    "default_free_disk_size_mb missing in ManagementProjectLimits".to_string()
                })?,
            max_free_disk_size_mb: intermediate_rep.max_free_disk_size_mb.into_iter().next(),
            max_disk_size_mb: intermediate_rep.max_disk_size_mb.into_iter().next(),
            api_team_rps_list: intermediate_rep
                .api_team_rps_list
                .into_iter()
                .next()
                .ok_or_else(|| {
                    "api_team_rps_list missing in ManagementProjectLimits".to_string()
                })?,
            api_team_rps_delete: intermediate_rep
                .api_team_rps_delete
                .into_iter()
                .next()
                .ok_or_else(|| {
                    "api_team_rps_delete missing in ManagementProjectLimits".to_string()
                })?,
            max_secrets: intermediate_rep
                .max_secrets
                .into_iter()
                .next()
                .ok_or_else(|| "max_secrets missing in ManagementProjectLimits".to_string())?,
            decided_at: intermediate_rep.decided_at.into_iter().next(),
        })
    }
}

// Methods for converting between header::IntoHeaderValue<ManagementProjectLimits> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<ManagementProjectLimits>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<ManagementProjectLimits>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for ManagementProjectLimits - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<ManagementProjectLimits> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => {
                match <ManagementProjectLimits as std::str::FromStr>::from_str(value) {
                    std::result::Result::Ok(value) => {
                        std::result::Result::Ok(header::IntoHeaderValue(value))
                    }
                    std::result::Result::Err(err) => std::result::Result::Err(format!(
                        r#"Unable to convert header value '{value}' into ManagementProjectLimits - {err}"#
                    )),
                }
            }
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct ManagementProjectUpsertRequest {
    #[serde(rename = "cluster_id")]
    #[validate(custom(function = "check_xss_string"))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cluster_id: Option<String>,

    #[serde(rename = "name")]
    #[validate(length(min = 1, max = 255), custom(function = "check_xss_string"))]
    pub name: String,

    #[serde(rename = "slug")]
    #[validate(length(min = 1, max = 63), custom(function = "check_xss_string"))]
    pub slug: String,

    /// Contact address recorded on the project.
    #[serde(rename = "email")]
    #[validate(length(max = 255), custom(function = "check_xss_string"))]
    pub email: String,
}

impl ManagementProjectUpsertRequest {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new(name: String, slug: String, email: String) -> ManagementProjectUpsertRequest {
        ManagementProjectUpsertRequest {
            cluster_id: None,
            name,
            slug,
            email,
        }
    }
}

/// Converts the ManagementProjectUpsertRequest value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for ManagementProjectUpsertRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> = vec![
            self.cluster_id
                .as_ref()
                .map(|cluster_id| ["cluster_id".to_string(), cluster_id.to_string()].join(",")),
            Some("name".to_string()),
            Some(self.name.to_string()),
            Some("slug".to_string()),
            Some(self.slug.to_string()),
            Some("email".to_string()),
            Some(self.email.to_string()),
        ];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a ManagementProjectUpsertRequest value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for ManagementProjectUpsertRequest {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {
            pub cluster_id: Vec<String>,
            pub name: Vec<String>,
            pub slug: Vec<String>,
            pub email: Vec<String>,
        }

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing ManagementProjectUpsertRequest".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    #[allow(clippy::redundant_clone)]
                    "cluster_id" => intermediate_rep.cluster_id.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "name" => intermediate_rep.name.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "slug" => intermediate_rep.slug.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "email" => intermediate_rep.email.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    _ => {
                        return std::result::Result::Err(
                            "Unexpected key while parsing ManagementProjectUpsertRequest"
                                .to_string(),
                        );
                    }
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(ManagementProjectUpsertRequest {
            cluster_id: intermediate_rep.cluster_id.into_iter().next(),
            name: intermediate_rep
                .name
                .into_iter()
                .next()
                .ok_or_else(|| "name missing in ManagementProjectUpsertRequest".to_string())?,
            slug: intermediate_rep
                .slug
                .into_iter()
                .next()
                .ok_or_else(|| "slug missing in ManagementProjectUpsertRequest".to_string())?,
            email: intermediate_rep
                .email
                .into_iter()
                .next()
                .ok_or_else(|| "email missing in ManagementProjectUpsertRequest".to_string())?,
        })
    }
}

// Methods for converting between header::IntoHeaderValue<ManagementProjectUpsertRequest> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<ManagementProjectUpsertRequest>>
    for HeaderValue
{
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<ManagementProjectUpsertRequest>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for ManagementProjectUpsertRequest - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue>
    for header::IntoHeaderValue<ManagementProjectUpsertRequest>
{
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => {
                match <ManagementProjectUpsertRequest as std::str::FromStr>::from_str(value) {
                    std::result::Result::Ok(value) => {
                        std::result::Result::Ok(header::IntoHeaderValue(value))
                    }
                    std::result::Result::Err(err) => std::result::Result::Err(format!(
                        r#"Unable to convert header value '{value}' into ManagementProjectUpsertRequest - {err}"#
                    )),
                }
            }
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

/// Memory for the sandbox in MiB
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct MemoryMb {}

impl MemoryMb {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new() -> MemoryMb {
        MemoryMb {}
    }
}

/// Converts the MemoryMb value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for MemoryMb {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> = vec![];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a MemoryMb value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for MemoryMb {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {}

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing MemoryMb".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    _ => {
                        return std::result::Result::Err(
                            "Unexpected key while parsing MemoryMb".to_string(),
                        );
                    }
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(MemoryMb {})
    }
}

// Methods for converting between header::IntoHeaderValue<MemoryMb> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<MemoryMb>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<MemoryMb>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for MemoryMb - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<MemoryMb> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => {
                match <MemoryMb as std::str::FromStr>::from_str(value) {
                    std::result::Result::Ok(value) => {
                        std::result::Result::Ok(header::IntoHeaderValue(value))
                    }
                    std::result::Result::Err(err) => std::result::Result::Err(format!(
                        r#"Unable to convert header value '{value}' into MemoryMb - {err}"#
                    )),
                }
            }
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct NewColdSandbox {
    /// External OCI image reference, published OverlayBD description digest (sha256:...), or image tag (aenv/name[:tag]) to use as the sandbox rootfs. Published images and tags are resolved from the configured shared repository. Cold starts may pull and convert OCI layers on a cache miss and can take tens of seconds.
    #[serde(rename = "image")]
    #[validate(custom(function = "check_xss_string"))]
    pub image: String,

    /// Time to live for the sandbox in seconds.
    #[serde(rename = "timeout")]
    #[validate(range(min = 0u32))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timeout: Option<u32>,

    /// Automatically pauses the sandbox after the timeout
    #[serde(rename = "autoPause")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub auto_pause: Option<bool>,

    #[serde(rename = "autoResume")]
    #[validate(nested)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub auto_resume: Option<models::SandboxAutoResumeConfig>,

    /// Seconds a paused sandbox may stay unused before it is deleted, from 1 hour to 100 years. The clock restarts every time the sandbox is paused. Null means the sandbox is never deleted automatically for being paused.
    #[serde(rename = "pausedRetentionSeconds")]
    #[validate(range(min = 3600u64, max = 3153600000u64))]
    #[serde(deserialize_with = "deserialize_optional_nullable")]
    #[serde(default = "default_optional_nullable")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub paused_retention_seconds: Option<Nullable<u64>>,

    /// Secure all system communication with sandbox
    #[serde(rename = "secure")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub secure: Option<bool>,

    /// Allow sandbox to access the internet. When set to false, it behaves the same as specifying denyOut to 0.0.0.0/0 in the network config.
    #[serde(rename = "allowInternetAccess")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub allow_internet_access: Option<bool>,

    #[serde(rename = "network")]
    #[validate(nested)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub network: Option<models::SandboxNetworkConfig>,

    #[serde(rename = "metadata")]
    #[validate(custom(function = "check_xss_map_string"))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub metadata: Option<std::collections::HashMap<String, String>>,

    #[serde(rename = "envVars")]
    #[validate(custom(function = "check_xss_map_string"))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub env_vars: Option<std::collections::HashMap<String, String>>,

    /// Opaque JSON object interpreted only by the custom extension. An absent value and an empty object are equivalent: both mean empty params.
    #[serde(rename = "customExtensionParams")]
    #[validate(custom(function = "check_xss_map"))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub custom_extension_params: Option<std::collections::HashMap<String, crate::types::Object>>,

    #[serde(rename = "volumeMounts")]
    #[validate(nested)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub volume_mounts: Option<Vec<models::SandboxVolumeMount>>,

    /// CPU cores for the cold-start sandbox.
    #[serde(rename = "cpuCount")]
    #[validate(range(min = 1u32))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cpu_count: Option<u32>,

    /// Memory for the cold-start sandbox in MiB.
    #[serde(rename = "memoryMB")]
    #[validate(range(min = 128u32))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub memory_mb: Option<u32>,

    /// Disk size for the sandbox in MiB
    #[serde(rename = "diskSizeMB")]
    #[validate(range(min = 0u32))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub disk_size_mb: Option<u32>,

    /// Attached drives for the cold-start sandbox. If the sandbox is later snapshotted, current drive state is captured into the snapshot.
    #[serde(rename = "attachedDrives")]
    #[validate(nested)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub attached_drives: Option<Vec<models::AttachedDrive>>,

    /// Additional kernel command-line arguments appended to the Firecracker boot args for this cold-start sandbox. Arguments are whitespace-separated and may contain only 0-9, a-z, A-Z, underscore, hyphen, dot, slash, plus, or equals sign, so base64 values are allowed. The server also applies the firecracker.allowed_extra_boot_args_prefixes allowlist; non-matching or invalid arguments are silently ignored.
    #[serde(rename = "extraBootArgs")]
    #[validate(custom(function = "check_xss_string"))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub extra_boot_args: Option<String>,
}

impl NewColdSandbox {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new(image: String) -> NewColdSandbox {
        NewColdSandbox {
            image,
            timeout: Some(15),
            auto_pause: Some(true),
            auto_resume: None,
            paused_retention_seconds: None,
            secure: None,
            allow_internet_access: None,
            network: None,
            metadata: None,
            env_vars: None,
            custom_extension_params: None,
            volume_mounts: None,
            cpu_count: None,
            memory_mb: None,
            disk_size_mb: None,
            attached_drives: None,
            extra_boot_args: None,
        }
    }
}

/// Converts the NewColdSandbox value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for NewColdSandbox {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> = vec![
            Some("image".to_string()),
            Some(self.image.to_string()),
            self.timeout
                .as_ref()
                .map(|timeout| ["timeout".to_string(), timeout.to_string()].join(",")),
            self.auto_pause
                .as_ref()
                .map(|auto_pause| ["autoPause".to_string(), auto_pause.to_string()].join(",")),
            // Skipping autoResume in query parameter serialization
            self.paused_retention_seconds
                .as_ref()
                .map(|paused_retention_seconds| {
                    [
                        "pausedRetentionSeconds".to_string(),
                        paused_retention_seconds
                            .as_ref()
                            .map_or("null".to_string(), |x| x.to_string()),
                    ]
                    .join(",")
                }),
            self.secure
                .as_ref()
                .map(|secure| ["secure".to_string(), secure.to_string()].join(",")),
            self.allow_internet_access
                .as_ref()
                .map(|allow_internet_access| {
                    [
                        "allowInternetAccess".to_string(),
                        allow_internet_access.to_string(),
                    ]
                    .join(",")
                }),
            // Skipping network in query parameter serialization

            // Skipping metadata in query parameter serialization

            // Skipping envVars in query parameter serialization

            // Skipping customExtensionParams in query parameter serialization
            // Skipping customExtensionParams in query parameter serialization

            // Skipping volumeMounts in query parameter serialization
            self.cpu_count
                .as_ref()
                .map(|cpu_count| ["cpuCount".to_string(), cpu_count.to_string()].join(",")),
            self.memory_mb
                .as_ref()
                .map(|memory_mb| ["memoryMB".to_string(), memory_mb.to_string()].join(",")),
            self.disk_size_mb
                .as_ref()
                .map(|disk_size_mb| ["diskSizeMB".to_string(), disk_size_mb.to_string()].join(",")),
            // Skipping attachedDrives in query parameter serialization
            self.extra_boot_args.as_ref().map(|extra_boot_args| {
                ["extraBootArgs".to_string(), extra_boot_args.to_string()].join(",")
            }),
        ];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a NewColdSandbox value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for NewColdSandbox {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {
            pub image: Vec<String>,
            pub timeout: Vec<u32>,
            pub auto_pause: Vec<bool>,
            pub auto_resume: Vec<models::SandboxAutoResumeConfig>,
            pub paused_retention_seconds: Vec<u64>,
            pub secure: Vec<bool>,
            pub allow_internet_access: Vec<bool>,
            pub network: Vec<models::SandboxNetworkConfig>,
            pub metadata: Vec<std::collections::HashMap<String, String>>,
            pub env_vars: Vec<std::collections::HashMap<String, String>>,
            pub custom_extension_params:
                Vec<std::collections::HashMap<String, crate::types::Object>>,
            pub volume_mounts: Vec<Vec<models::SandboxVolumeMount>>,
            pub cpu_count: Vec<u32>,
            pub memory_mb: Vec<u32>,
            pub disk_size_mb: Vec<u32>,
            pub attached_drives: Vec<Vec<models::AttachedDrive>>,
            pub extra_boot_args: Vec<String>,
        }

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing NewColdSandbox".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    #[allow(clippy::redundant_clone)]
                    "image" => intermediate_rep.image.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "timeout" => intermediate_rep.timeout.push(
                        <u32 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "autoPause" => intermediate_rep.auto_pause.push(
                        <bool as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "autoResume" => intermediate_rep.auto_resume.push(
                        <models::SandboxAutoResumeConfig as std::str::FromStr>::from_str(val)
                            .map_err(|x| x.to_string())?,
                    ),
                    "pausedRetentionSeconds" => return std::result::Result::Err(
                        "Parsing a nullable type in this style is not supported in NewColdSandbox"
                            .to_string(),
                    ),
                    #[allow(clippy::redundant_clone)]
                    "secure" => intermediate_rep.secure.push(
                        <bool as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "allowInternetAccess" => intermediate_rep.allow_internet_access.push(
                        <bool as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "network" => intermediate_rep.network.push(
                        <models::SandboxNetworkConfig as std::str::FromStr>::from_str(val)
                            .map_err(|x| x.to_string())?,
                    ),
                    "metadata" => {
                        return std::result::Result::Err(
                            "Parsing a container in this style is not supported in NewColdSandbox"
                                .to_string(),
                        );
                    }
                    "envVars" => {
                        return std::result::Result::Err(
                            "Parsing a container in this style is not supported in NewColdSandbox"
                                .to_string(),
                        );
                    }
                    "customExtensionParams" => {
                        return std::result::Result::Err(
                            "Parsing a container in this style is not supported in NewColdSandbox"
                                .to_string(),
                        );
                    }
                    "volumeMounts" => {
                        return std::result::Result::Err(
                            "Parsing a container in this style is not supported in NewColdSandbox"
                                .to_string(),
                        );
                    }
                    #[allow(clippy::redundant_clone)]
                    "cpuCount" => intermediate_rep.cpu_count.push(
                        <u32 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "memoryMB" => intermediate_rep.memory_mb.push(
                        <u32 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "diskSizeMB" => intermediate_rep.disk_size_mb.push(
                        <u32 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    "attachedDrives" => {
                        return std::result::Result::Err(
                            "Parsing a container in this style is not supported in NewColdSandbox"
                                .to_string(),
                        );
                    }
                    #[allow(clippy::redundant_clone)]
                    "extraBootArgs" => intermediate_rep.extra_boot_args.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    _ => {
                        return std::result::Result::Err(
                            "Unexpected key while parsing NewColdSandbox".to_string(),
                        );
                    }
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(NewColdSandbox {
            image: intermediate_rep
                .image
                .into_iter()
                .next()
                .ok_or_else(|| "image missing in NewColdSandbox".to_string())?,
            timeout: intermediate_rep.timeout.into_iter().next(),
            auto_pause: intermediate_rep.auto_pause.into_iter().next(),
            auto_resume: intermediate_rep.auto_resume.into_iter().next(),
            paused_retention_seconds: std::result::Result::Err(
                "Nullable types not supported in NewColdSandbox".to_string(),
            )?,
            secure: intermediate_rep.secure.into_iter().next(),
            allow_internet_access: intermediate_rep.allow_internet_access.into_iter().next(),
            network: intermediate_rep.network.into_iter().next(),
            metadata: intermediate_rep.metadata.into_iter().next(),
            env_vars: intermediate_rep.env_vars.into_iter().next(),
            custom_extension_params: intermediate_rep.custom_extension_params.into_iter().next(),
            volume_mounts: intermediate_rep.volume_mounts.into_iter().next(),
            cpu_count: intermediate_rep.cpu_count.into_iter().next(),
            memory_mb: intermediate_rep.memory_mb.into_iter().next(),
            disk_size_mb: intermediate_rep.disk_size_mb.into_iter().next(),
            attached_drives: intermediate_rep.attached_drives.into_iter().next(),
            extra_boot_args: intermediate_rep.extra_boot_args.into_iter().next(),
        })
    }
}

// Methods for converting between header::IntoHeaderValue<NewColdSandbox> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<NewColdSandbox>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<NewColdSandbox>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for NewColdSandbox - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<NewColdSandbox> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => {
                match <NewColdSandbox as std::str::FromStr>::from_str(value) {
                    std::result::Result::Ok(value) => {
                        std::result::Result::Ok(header::IntoHeaderValue(value))
                    }
                    std::result::Result::Err(err) => std::result::Result::Err(format!(
                        r#"Unable to convert header value '{value}' into NewColdSandbox - {err}"#
                    )),
                }
            }
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct NewSandbox {
    /// Identifier of the required Distributed template/snapshot. Local snapshots must be promoted first. Use POST /sandboxes-cold to create a sandbox directly from an external OCI image.
    #[serde(rename = "templateID")]
    #[validate(custom(function = "check_xss_string"))]
    pub template_id: String,

    /// Time to live for the sandbox in seconds.
    #[serde(rename = "timeout")]
    #[validate(range(min = 0u32))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timeout: Option<u32>,

    /// Automatically pauses the sandbox after the timeout
    #[serde(rename = "autoPause")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub auto_pause: Option<bool>,

    #[serde(rename = "autoResume")]
    #[validate(nested)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub auto_resume: Option<models::SandboxAutoResumeConfig>,

    /// Seconds a paused sandbox may stay unused before it is deleted, from 1 hour to 100 years. The clock restarts every time the sandbox is paused. Null means the sandbox is never deleted automatically for being paused.
    #[serde(rename = "pausedRetentionSeconds")]
    #[validate(range(min = 3600u64, max = 3153600000u64))]
    #[serde(deserialize_with = "deserialize_optional_nullable")]
    #[serde(default = "default_optional_nullable")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub paused_retention_seconds: Option<Nullable<u64>>,

    /// Secure all system communication with sandbox
    #[serde(rename = "secure")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub secure: Option<bool>,

    /// Allow sandbox to access the internet. When set to false, it behaves the same as specifying denyOut to 0.0.0.0/0 in the network config.
    #[serde(rename = "allow_internet_access")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub allow_internet_access: Option<bool>,

    #[serde(rename = "network")]
    #[validate(nested)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub network: Option<models::SandboxNetworkConfig>,

    #[serde(rename = "metadata")]
    #[validate(custom(function = "check_xss_map_string"))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub metadata: Option<std::collections::HashMap<String, String>>,

    #[serde(rename = "envVars")]
    #[validate(custom(function = "check_xss_map_string"))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub env_vars: Option<std::collections::HashMap<String, String>>,

    /// Opaque JSON object interpreted only by the custom extension. An absent value and an empty object are equivalent: both mean empty params.
    #[serde(rename = "customExtensionParams")]
    #[validate(custom(function = "check_xss_map"))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub custom_extension_params: Option<std::collections::HashMap<String, crate::types::Object>>,

    /// MCP configuration for the sandbox
    #[serde(rename = "mcp")]
    #[serde(deserialize_with = "deserialize_optional_nullable")]
    #[serde(default = "default_optional_nullable")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mcp: Option<Nullable<std::collections::HashMap<String, crate::types::Object>>>,

    /// Volumes to mount. If the snapshot already has volume mounts, providing this field, including an empty array, returns HTTP 400. Omit this field to restore the snapshot's volumes.
    #[serde(rename = "volumeMounts")]
    #[validate(nested)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub volume_mounts: Option<Vec<models::SandboxVolumeMount>>,
}

impl NewSandbox {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new(template_id: String) -> NewSandbox {
        NewSandbox {
            template_id,
            timeout: Some(15),
            auto_pause: Some(true),
            auto_resume: None,
            paused_retention_seconds: None,
            secure: None,
            allow_internet_access: None,
            network: None,
            metadata: None,
            env_vars: None,
            custom_extension_params: None,
            mcp: None,
            volume_mounts: None,
        }
    }
}

/// Converts the NewSandbox value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for NewSandbox {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> = vec![
            Some("templateID".to_string()),
            Some(self.template_id.to_string()),
            self.timeout
                .as_ref()
                .map(|timeout| ["timeout".to_string(), timeout.to_string()].join(",")),
            self.auto_pause
                .as_ref()
                .map(|auto_pause| ["autoPause".to_string(), auto_pause.to_string()].join(",")),
            // Skipping autoResume in query parameter serialization
            self.paused_retention_seconds
                .as_ref()
                .map(|paused_retention_seconds| {
                    [
                        "pausedRetentionSeconds".to_string(),
                        paused_retention_seconds
                            .as_ref()
                            .map_or("null".to_string(), |x| x.to_string()),
                    ]
                    .join(",")
                }),
            self.secure
                .as_ref()
                .map(|secure| ["secure".to_string(), secure.to_string()].join(",")),
            self.allow_internet_access
                .as_ref()
                .map(|allow_internet_access| {
                    [
                        "allow_internet_access".to_string(),
                        allow_internet_access.to_string(),
                    ]
                    .join(",")
                }),
            // Skipping network in query parameter serialization

            // Skipping metadata in query parameter serialization

            // Skipping envVars in query parameter serialization

            // Skipping customExtensionParams in query parameter serialization
            // Skipping customExtensionParams in query parameter serialization

            // Skipping mcp in query parameter serialization
            // Skipping mcp in query parameter serialization

            // Skipping volumeMounts in query parameter serialization
        ];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a NewSandbox value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for NewSandbox {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {
            pub template_id: Vec<String>,
            pub timeout: Vec<u32>,
            pub auto_pause: Vec<bool>,
            pub auto_resume: Vec<models::SandboxAutoResumeConfig>,
            pub paused_retention_seconds: Vec<u64>,
            pub secure: Vec<bool>,
            pub allow_internet_access: Vec<bool>,
            pub network: Vec<models::SandboxNetworkConfig>,
            pub metadata: Vec<std::collections::HashMap<String, String>>,
            pub env_vars: Vec<std::collections::HashMap<String, String>>,
            pub custom_extension_params:
                Vec<std::collections::HashMap<String, crate::types::Object>>,
            pub mcp: Vec<std::collections::HashMap<String, crate::types::Object>>,
            pub volume_mounts: Vec<Vec<models::SandboxVolumeMount>>,
        }

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing NewSandbox".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    #[allow(clippy::redundant_clone)]
                    "templateID" => intermediate_rep.template_id.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "timeout" => intermediate_rep.timeout.push(
                        <u32 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "autoPause" => intermediate_rep.auto_pause.push(
                        <bool as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "autoResume" => intermediate_rep.auto_resume.push(
                        <models::SandboxAutoResumeConfig as std::str::FromStr>::from_str(val)
                            .map_err(|x| x.to_string())?,
                    ),
                    "pausedRetentionSeconds" => {
                        return std::result::Result::Err(
                            "Parsing a nullable type in this style is not supported in NewSandbox"
                                .to_string(),
                        );
                    }
                    #[allow(clippy::redundant_clone)]
                    "secure" => intermediate_rep.secure.push(
                        <bool as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "allow_internet_access" => intermediate_rep.allow_internet_access.push(
                        <bool as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "network" => intermediate_rep.network.push(
                        <models::SandboxNetworkConfig as std::str::FromStr>::from_str(val)
                            .map_err(|x| x.to_string())?,
                    ),
                    "metadata" => {
                        return std::result::Result::Err(
                            "Parsing a container in this style is not supported in NewSandbox"
                                .to_string(),
                        );
                    }
                    "envVars" => {
                        return std::result::Result::Err(
                            "Parsing a container in this style is not supported in NewSandbox"
                                .to_string(),
                        );
                    }
                    "customExtensionParams" => {
                        return std::result::Result::Err(
                            "Parsing a container in this style is not supported in NewSandbox"
                                .to_string(),
                        );
                    }
                    "mcp" => {
                        return std::result::Result::Err(
                            "Parsing a container in this style is not supported in NewSandbox"
                                .to_string(),
                        );
                    }
                    "volumeMounts" => {
                        return std::result::Result::Err(
                            "Parsing a container in this style is not supported in NewSandbox"
                                .to_string(),
                        );
                    }
                    _ => {
                        return std::result::Result::Err(
                            "Unexpected key while parsing NewSandbox".to_string(),
                        );
                    }
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(NewSandbox {
            template_id: intermediate_rep
                .template_id
                .into_iter()
                .next()
                .ok_or_else(|| "templateID missing in NewSandbox".to_string())?,
            timeout: intermediate_rep.timeout.into_iter().next(),
            auto_pause: intermediate_rep.auto_pause.into_iter().next(),
            auto_resume: intermediate_rep.auto_resume.into_iter().next(),
            paused_retention_seconds: std::result::Result::Err(
                "Nullable types not supported in NewSandbox".to_string(),
            )?,
            secure: intermediate_rep.secure.into_iter().next(),
            allow_internet_access: intermediate_rep.allow_internet_access.into_iter().next(),
            network: intermediate_rep.network.into_iter().next(),
            metadata: intermediate_rep.metadata.into_iter().next(),
            env_vars: intermediate_rep.env_vars.into_iter().next(),
            custom_extension_params: intermediate_rep.custom_extension_params.into_iter().next(),
            mcp: std::result::Result::Err(
                "Nullable types not supported in NewSandbox".to_string(),
            )?,
            volume_mounts: intermediate_rep.volume_mounts.into_iter().next(),
        })
    }
}

// Methods for converting between header::IntoHeaderValue<NewSandbox> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<NewSandbox>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<NewSandbox>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for NewSandbox - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<NewSandbox> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => {
                match <NewSandbox as std::str::FromStr>::from_str(value) {
                    std::result::Result::Ok(value) => {
                        std::result::Result::Ok(header::IntoHeaderValue(value))
                    }
                    std::result::Result::Err(err) => std::result::Result::Err(format!(
                        r#"Unable to convert header value '{value}' into NewSandbox - {err}"#
                    )),
                }
            }
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

/// Sandbox creation request. All system communication with the sandbox is always secured; the template's envd version must support secured access.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct NewSandboxV2 {
    /// Identifier of the required template
    #[serde(rename = "templateID")]
    #[validate(custom(function = "check_xss_string"))]
    pub template_id: String,

    /// Time to live for the sandbox in seconds.
    #[serde(rename = "timeout")]
    #[validate(range(min = 1u32))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timeout: Option<u32>,

    /// Automatically pauses the sandbox after the timeout
    #[serde(rename = "autoPause")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub auto_pause: Option<bool>,

    #[serde(rename = "autoResume")]
    #[validate(nested)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub auto_resume: Option<models::SandboxAutoResumeConfig>,

    /// Seconds a paused sandbox may stay unused before it is deleted, from 1 hour to 100 years. The clock restarts every time the sandbox is paused. Null means the sandbox is never deleted automatically for being paused.
    #[serde(rename = "pausedRetentionSeconds")]
    #[validate(range(min = 3600u64, max = 3153600000u64))]
    #[serde(deserialize_with = "deserialize_optional_nullable")]
    #[serde(default = "default_optional_nullable")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub paused_retention_seconds: Option<Nullable<u64>>,

    /// Allow sandbox to access the internet. When set to false, it behaves the same as specifying denyOut to 0.0.0.0/0 in the network config.
    #[serde(rename = "allow_internet_access")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub allow_internet_access: Option<bool>,

    #[serde(rename = "network")]
    #[validate(nested)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub network: Option<models::SandboxNetworkConfig>,

    #[serde(rename = "metadata")]
    #[validate(custom(function = "check_xss_map_string"))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub metadata: Option<std::collections::HashMap<String, String>>,

    #[serde(rename = "envVars")]
    #[validate(custom(function = "check_xss_map_string"))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub env_vars: Option<std::collections::HashMap<String, String>>,

    /// Opaque JSON object interpreted only by the custom extension. An absent value and an empty object are equivalent: both mean empty params.
    #[serde(rename = "customExtensionParams")]
    #[validate(custom(function = "check_xss_map"))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub custom_extension_params: Option<std::collections::HashMap<String, crate::types::Object>>,

    /// MCP configuration for the sandbox
    #[serde(rename = "mcp")]
    #[serde(deserialize_with = "deserialize_optional_nullable")]
    #[serde(default = "default_optional_nullable")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mcp: Option<Nullable<std::collections::HashMap<String, crate::types::Object>>>,

    /// Volumes to mount. If the snapshot already has volume mounts, providing this field, including an empty array, returns HTTP 400. Omit this field to restore the snapshot's volumes.
    #[serde(rename = "volumeMounts")]
    #[validate(nested)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub volume_mounts: Option<Vec<models::SandboxVolumeMount>>,

    /// Drives to attach at launch. If the snapshot already has volume mounts or attached drives, providing this field, including an empty array, returns HTTP 400. Omit this field to restore the snapshot's drives. If the sandbox is later snapshotted, current drive state is captured into the snapshot.
    #[serde(rename = "attachedDrives")]
    #[validate(nested)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub attached_drives: Option<Vec<models::AttachedDrive>>,
}

impl NewSandboxV2 {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new(template_id: String) -> NewSandboxV2 {
        NewSandboxV2 {
            template_id,
            timeout: Some(300),
            auto_pause: Some(true),
            auto_resume: None,
            paused_retention_seconds: None,
            allow_internet_access: None,
            network: None,
            metadata: None,
            env_vars: None,
            custom_extension_params: None,
            mcp: None,
            volume_mounts: None,
            attached_drives: None,
        }
    }
}

/// Converts the NewSandboxV2 value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for NewSandboxV2 {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> = vec![
            Some("templateID".to_string()),
            Some(self.template_id.to_string()),
            self.timeout
                .as_ref()
                .map(|timeout| ["timeout".to_string(), timeout.to_string()].join(",")),
            self.auto_pause
                .as_ref()
                .map(|auto_pause| ["autoPause".to_string(), auto_pause.to_string()].join(",")),
            // Skipping autoResume in query parameter serialization
            self.paused_retention_seconds
                .as_ref()
                .map(|paused_retention_seconds| {
                    [
                        "pausedRetentionSeconds".to_string(),
                        paused_retention_seconds
                            .as_ref()
                            .map_or("null".to_string(), |x| x.to_string()),
                    ]
                    .join(",")
                }),
            self.allow_internet_access
                .as_ref()
                .map(|allow_internet_access| {
                    [
                        "allow_internet_access".to_string(),
                        allow_internet_access.to_string(),
                    ]
                    .join(",")
                }),
            // Skipping network in query parameter serialization

            // Skipping metadata in query parameter serialization

            // Skipping envVars in query parameter serialization

            // Skipping customExtensionParams in query parameter serialization
            // Skipping customExtensionParams in query parameter serialization

            // Skipping mcp in query parameter serialization
            // Skipping mcp in query parameter serialization

            // Skipping volumeMounts in query parameter serialization

            // Skipping attachedDrives in query parameter serialization
        ];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a NewSandboxV2 value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for NewSandboxV2 {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {
            pub template_id: Vec<String>,
            pub timeout: Vec<u32>,
            pub auto_pause: Vec<bool>,
            pub auto_resume: Vec<models::SandboxAutoResumeConfig>,
            pub paused_retention_seconds: Vec<u64>,
            pub allow_internet_access: Vec<bool>,
            pub network: Vec<models::SandboxNetworkConfig>,
            pub metadata: Vec<std::collections::HashMap<String, String>>,
            pub env_vars: Vec<std::collections::HashMap<String, String>>,
            pub custom_extension_params:
                Vec<std::collections::HashMap<String, crate::types::Object>>,
            pub mcp: Vec<std::collections::HashMap<String, crate::types::Object>>,
            pub volume_mounts: Vec<Vec<models::SandboxVolumeMount>>,
            pub attached_drives: Vec<Vec<models::AttachedDrive>>,
        }

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing NewSandboxV2".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    #[allow(clippy::redundant_clone)]
                    "templateID" => intermediate_rep.template_id.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "timeout" => intermediate_rep.timeout.push(
                        <u32 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "autoPause" => intermediate_rep.auto_pause.push(
                        <bool as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "autoResume" => intermediate_rep.auto_resume.push(
                        <models::SandboxAutoResumeConfig as std::str::FromStr>::from_str(val)
                            .map_err(|x| x.to_string())?,
                    ),
                    "pausedRetentionSeconds" => return std::result::Result::Err(
                        "Parsing a nullable type in this style is not supported in NewSandboxV2"
                            .to_string(),
                    ),
                    #[allow(clippy::redundant_clone)]
                    "allow_internet_access" => intermediate_rep.allow_internet_access.push(
                        <bool as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "network" => intermediate_rep.network.push(
                        <models::SandboxNetworkConfig as std::str::FromStr>::from_str(val)
                            .map_err(|x| x.to_string())?,
                    ),
                    "metadata" => {
                        return std::result::Result::Err(
                            "Parsing a container in this style is not supported in NewSandboxV2"
                                .to_string(),
                        );
                    }
                    "envVars" => {
                        return std::result::Result::Err(
                            "Parsing a container in this style is not supported in NewSandboxV2"
                                .to_string(),
                        );
                    }
                    "customExtensionParams" => {
                        return std::result::Result::Err(
                            "Parsing a container in this style is not supported in NewSandboxV2"
                                .to_string(),
                        );
                    }
                    "mcp" => {
                        return std::result::Result::Err(
                            "Parsing a container in this style is not supported in NewSandboxV2"
                                .to_string(),
                        );
                    }
                    "volumeMounts" => {
                        return std::result::Result::Err(
                            "Parsing a container in this style is not supported in NewSandboxV2"
                                .to_string(),
                        );
                    }
                    "attachedDrives" => {
                        return std::result::Result::Err(
                            "Parsing a container in this style is not supported in NewSandboxV2"
                                .to_string(),
                        );
                    }
                    _ => {
                        return std::result::Result::Err(
                            "Unexpected key while parsing NewSandboxV2".to_string(),
                        );
                    }
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(NewSandboxV2 {
            template_id: intermediate_rep
                .template_id
                .into_iter()
                .next()
                .ok_or_else(|| "templateID missing in NewSandboxV2".to_string())?,
            timeout: intermediate_rep.timeout.into_iter().next(),
            auto_pause: intermediate_rep.auto_pause.into_iter().next(),
            auto_resume: intermediate_rep.auto_resume.into_iter().next(),
            paused_retention_seconds: std::result::Result::Err(
                "Nullable types not supported in NewSandboxV2".to_string(),
            )?,
            allow_internet_access: intermediate_rep.allow_internet_access.into_iter().next(),
            network: intermediate_rep.network.into_iter().next(),
            metadata: intermediate_rep.metadata.into_iter().next(),
            env_vars: intermediate_rep.env_vars.into_iter().next(),
            custom_extension_params: intermediate_rep.custom_extension_params.into_iter().next(),
            mcp: std::result::Result::Err(
                "Nullable types not supported in NewSandboxV2".to_string(),
            )?,
            volume_mounts: intermediate_rep.volume_mounts.into_iter().next(),
            attached_drives: intermediate_rep.attached_drives.into_iter().next(),
        })
    }
}

// Methods for converting between header::IntoHeaderValue<NewSandboxV2> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<NewSandboxV2>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<NewSandboxV2>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for NewSandboxV2 - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<NewSandboxV2> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => {
                match <NewSandboxV2 as std::str::FromStr>::from_str(value) {
                    std::result::Result::Ok(value) => {
                        std::result::Result::Ok(header::IntoHeaderValue(value))
                    }
                    std::result::Result::Err(err) => std::result::Result::Err(format!(
                        r#"Unable to convert header value '{value}' into NewSandboxV2 - {err}"#
                    )),
                }
            }
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

/// AgentENV extension. Creates a team with a server-assigned auto-incremented ID.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct NewTeam {
    /// Immutable namespace of the team's template names (`slug/alias`): 1-63 lowercase letters, digits, or inner hyphens.
    #[serde(rename = "slug")]
    #[validate(length(min = 1, max = 63), custom(function = "check_xss_string"))]
    pub slug: String,

    /// Display name of the team
    #[serde(rename = "name")]
    #[validate(length(min = 1, max = 255), custom(function = "check_xss_string"))]
    pub name: String,

    /// Contact email recorded on the team
    #[serde(rename = "email")]
    #[validate(length(max = 255), custom(function = "check_xss_string"))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub email: Option<String>,
}

impl NewTeam {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new(slug: String, name: String) -> NewTeam {
        NewTeam {
            slug,
            name,
            email: None,
        }
    }
}

/// Converts the NewTeam value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for NewTeam {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> = vec![
            Some("slug".to_string()),
            Some(self.slug.to_string()),
            Some("name".to_string()),
            Some(self.name.to_string()),
            self.email
                .as_ref()
                .map(|email| ["email".to_string(), email.to_string()].join(",")),
        ];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a NewTeam value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for NewTeam {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {
            pub slug: Vec<String>,
            pub name: Vec<String>,
            pub email: Vec<String>,
        }

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing NewTeam".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    #[allow(clippy::redundant_clone)]
                    "slug" => intermediate_rep.slug.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "name" => intermediate_rep.name.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "email" => intermediate_rep.email.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    _ => {
                        return std::result::Result::Err(
                            "Unexpected key while parsing NewTeam".to_string(),
                        );
                    }
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(NewTeam {
            slug: intermediate_rep
                .slug
                .into_iter()
                .next()
                .ok_or_else(|| "slug missing in NewTeam".to_string())?,
            name: intermediate_rep
                .name
                .into_iter()
                .next()
                .ok_or_else(|| "name missing in NewTeam".to_string())?,
            email: intermediate_rep.email.into_iter().next(),
        })
    }
}

// Methods for converting between header::IntoHeaderValue<NewTeam> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<NewTeam>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<NewTeam>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for NewTeam - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<NewTeam> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => {
                match <NewTeam as std::str::FromStr>::from_str(value) {
                    std::result::Result::Ok(value) => {
                        std::result::Result::Ok(header::IntoHeaderValue(value))
                    }
                    std::result::Result::Err(err) => std::result::Result::Err(format!(
                        r#"Unable to convert header value '{value}' into NewTeam - {err}"#
                    )),
                }
            }
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct NewTeamApiKey {
    /// Name of the API key
    #[serde(rename = "name")]
    #[validate(custom(function = "check_xss_string"))]
    pub name: String,
}

impl NewTeamApiKey {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new(name: String) -> NewTeamApiKey {
        NewTeamApiKey { name }
    }
}

/// Converts the NewTeamApiKey value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for NewTeamApiKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> =
            vec![Some("name".to_string()), Some(self.name.to_string())];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a NewTeamApiKey value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for NewTeamApiKey {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {
            pub name: Vec<String>,
        }

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing NewTeamApiKey".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    #[allow(clippy::redundant_clone)]
                    "name" => intermediate_rep.name.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    _ => {
                        return std::result::Result::Err(
                            "Unexpected key while parsing NewTeamApiKey".to_string(),
                        );
                    }
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(NewTeamApiKey {
            name: intermediate_rep
                .name
                .into_iter()
                .next()
                .ok_or_else(|| "name missing in NewTeamApiKey".to_string())?,
        })
    }
}

// Methods for converting between header::IntoHeaderValue<NewTeamApiKey> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<NewTeamApiKey>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<NewTeamApiKey>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for NewTeamApiKey - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<NewTeamApiKey> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => {
                match <NewTeamApiKey as std::str::FromStr>::from_str(value) {
                    std::result::Result::Ok(value) => {
                        std::result::Result::Ok(header::IntoHeaderValue(value))
                    }
                    std::result::Result::Err(err) => std::result::Result::Err(format!(
                        r#"Unable to convert header value '{value}' into NewTeamApiKey - {err}"#
                    )),
                }
            }
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct NewVolume {
    /// Name of the volume
    #[serde(rename = "name")]
    #[validate(
            regex(path = *RE_NEWVOLUME_NAME),
          custom(function = "check_xss_string"),
    )]
    pub name: String,

    /// Volume size in MiB. Defaults to 65536 MiB (64 GiB).
    #[serde(rename = "sizeMB")]
    #[validate(range(min = 1u64))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub size_mb: Option<u64>,

    /// Access mode (`ro` or `exclusive`).
    #[serde(rename = "mode")]
    #[validate(custom(function = "check_xss_string"))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mode: Option<String>,

    /// Existing volume ID or name to use as a COW source. An exclusive source must not be mounted by a sandbox; sandbox fork snapshots and publishes its owned volumes internally before creating child volumes.
    #[serde(rename = "fromVolume")]
    #[validate(custom(function = "check_xss_string"))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub from_volume: Option<String>,

    /// OCI or OverlayBD image reference for the initial content.
    #[serde(rename = "image")]
    #[validate(custom(function = "check_xss_string"))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub image: Option<String>,
}

lazy_static::lazy_static! {
    static ref RE_NEWVOLUME_NAME: regex::Regex = regex::Regex::new("^[a-zA-Z0-9_-]+$").unwrap();
}

impl NewVolume {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new(name: String) -> NewVolume {
        NewVolume {
            name,
            size_mb: Some(65536),
            mode: None,
            from_volume: None,
            image: None,
        }
    }
}

/// Converts the NewVolume value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for NewVolume {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> = vec![
            Some("name".to_string()),
            Some(self.name.to_string()),
            self.size_mb
                .as_ref()
                .map(|size_mb| ["sizeMB".to_string(), size_mb.to_string()].join(",")),
            self.mode
                .as_ref()
                .map(|mode| ["mode".to_string(), mode.to_string()].join(",")),
            self.from_volume
                .as_ref()
                .map(|from_volume| ["fromVolume".to_string(), from_volume.to_string()].join(",")),
            self.image
                .as_ref()
                .map(|image| ["image".to_string(), image.to_string()].join(",")),
        ];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a NewVolume value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for NewVolume {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {
            pub name: Vec<String>,
            pub size_mb: Vec<u64>,
            pub mode: Vec<String>,
            pub from_volume: Vec<String>,
            pub image: Vec<String>,
        }

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing NewVolume".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    #[allow(clippy::redundant_clone)]
                    "name" => intermediate_rep.name.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "sizeMB" => intermediate_rep.size_mb.push(
                        <u64 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "mode" => intermediate_rep.mode.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "fromVolume" => intermediate_rep.from_volume.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "image" => intermediate_rep.image.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    _ => {
                        return std::result::Result::Err(
                            "Unexpected key while parsing NewVolume".to_string(),
                        );
                    }
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(NewVolume {
            name: intermediate_rep
                .name
                .into_iter()
                .next()
                .ok_or_else(|| "name missing in NewVolume".to_string())?,
            size_mb: intermediate_rep.size_mb.into_iter().next(),
            mode: intermediate_rep.mode.into_iter().next(),
            from_volume: intermediate_rep.from_volume.into_iter().next(),
            image: intermediate_rep.image.into_iter().next(),
        })
    }
}

// Methods for converting between header::IntoHeaderValue<NewVolume> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<NewVolume>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<NewVolume>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for NewVolume - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<NewVolume> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => {
                match <NewVolume as std::str::FromStr>::from_str(value) {
                    std::result::Result::Ok(value) => {
                        std::result::Result::Ok(header::IntoHeaderValue(value))
                    }
                    std::result::Result::Err(err) => std::result::Result::Err(format!(
                        r#"Unable to convert header value '{value}' into NewVolume - {err}"#
                    )),
                }
            }
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct Node {
    /// Version of the orchestrator
    #[serde(rename = "version")]
    #[validate(custom(function = "check_xss_string"))]
    pub version: String,

    /// Commit of the orchestrator
    #[serde(rename = "commit")]
    #[validate(custom(function = "check_xss_string"))]
    pub commit: String,

    /// Identifier of the node
    #[serde(rename = "id")]
    #[validate(custom(function = "check_xss_string"))]
    pub id: String,

    /// Service instance identifier of the node
    #[serde(rename = "serviceInstanceID")]
    #[validate(custom(function = "check_xss_string"))]
    pub service_instance_id: String,

    /// Identifier of the cluster
    #[serde(rename = "clusterID")]
    #[validate(custom(function = "check_xss_string"))]
    pub cluster_id: String,

    #[serde(rename = "machineInfo")]
    #[validate(nested)]
    pub machine_info: models::MachineInfo,

    #[serde(rename = "p2pEndpoint")]
    #[validate(nested)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub p2p_endpoint: Option<models::P2pEndpoint>,

    #[serde(rename = "status")]
    #[validate(nested)]
    pub status: models::NodeStatus,

    /// Number of sandboxes running on the node
    #[serde(rename = "sandboxCount")]
    pub sandbox_count: u32,

    #[serde(rename = "metrics")]
    #[validate(nested)]
    pub metrics: models::NodeMetrics,

    /// Number of sandbox create successes
    #[serde(rename = "createSuccesses")]
    pub create_successes: u64,

    /// Number of sandbox create fails
    #[serde(rename = "createFails")]
    pub create_fails: u64,

    /// Number of starting Sandboxes
    #[serde(rename = "sandboxStartingCount")]
    pub sandbox_starting_count: u32,

    /// Number of sandboxes currently in the Paused state
    #[serde(rename = "sandboxPausedCount")]
    pub sandbox_paused_count: u32,
}

impl Node {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new(
        version: String,
        commit: String,
        id: String,
        service_instance_id: String,
        cluster_id: String,
        machine_info: models::MachineInfo,
        status: models::NodeStatus,
        sandbox_count: u32,
        metrics: models::NodeMetrics,
        create_successes: u64,
        create_fails: u64,
        sandbox_starting_count: u32,
        sandbox_paused_count: u32,
    ) -> Node {
        Node {
            version,
            commit,
            id,
            service_instance_id,
            cluster_id,
            machine_info,
            p2p_endpoint: None,
            status,
            sandbox_count,
            metrics,
            create_successes,
            create_fails,
            sandbox_starting_count,
            sandbox_paused_count,
        }
    }
}

/// Converts the Node value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for Node {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> = vec![
            Some("version".to_string()),
            Some(self.version.to_string()),
            Some("commit".to_string()),
            Some(self.commit.to_string()),
            Some("id".to_string()),
            Some(self.id.to_string()),
            Some("serviceInstanceID".to_string()),
            Some(self.service_instance_id.to_string()),
            Some("clusterID".to_string()),
            Some(self.cluster_id.to_string()),
            // Skipping machineInfo in query parameter serialization

            // Skipping p2pEndpoint in query parameter serialization

            // Skipping status in query parameter serialization
            Some("sandboxCount".to_string()),
            Some(self.sandbox_count.to_string()),
            // Skipping metrics in query parameter serialization
            Some("createSuccesses".to_string()),
            Some(self.create_successes.to_string()),
            Some("createFails".to_string()),
            Some(self.create_fails.to_string()),
            Some("sandboxStartingCount".to_string()),
            Some(self.sandbox_starting_count.to_string()),
            Some("sandboxPausedCount".to_string()),
            Some(self.sandbox_paused_count.to_string()),
        ];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a Node value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for Node {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {
            pub version: Vec<String>,
            pub commit: Vec<String>,
            pub id: Vec<String>,
            pub service_instance_id: Vec<String>,
            pub cluster_id: Vec<String>,
            pub machine_info: Vec<models::MachineInfo>,
            pub p2p_endpoint: Vec<models::P2pEndpoint>,
            pub status: Vec<models::NodeStatus>,
            pub sandbox_count: Vec<u32>,
            pub metrics: Vec<models::NodeMetrics>,
            pub create_successes: Vec<u64>,
            pub create_fails: Vec<u64>,
            pub sandbox_starting_count: Vec<u32>,
            pub sandbox_paused_count: Vec<u32>,
        }

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing Node".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    #[allow(clippy::redundant_clone)]
                    "version" => intermediate_rep.version.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "commit" => intermediate_rep.commit.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "id" => intermediate_rep.id.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "serviceInstanceID" => intermediate_rep.service_instance_id.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "clusterID" => intermediate_rep.cluster_id.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "machineInfo" => intermediate_rep.machine_info.push(
                        <models::MachineInfo as std::str::FromStr>::from_str(val)
                            .map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "p2pEndpoint" => intermediate_rep.p2p_endpoint.push(
                        <models::P2pEndpoint as std::str::FromStr>::from_str(val)
                            .map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "status" => intermediate_rep.status.push(
                        <models::NodeStatus as std::str::FromStr>::from_str(val)
                            .map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "sandboxCount" => intermediate_rep.sandbox_count.push(
                        <u32 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "metrics" => intermediate_rep.metrics.push(
                        <models::NodeMetrics as std::str::FromStr>::from_str(val)
                            .map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "createSuccesses" => intermediate_rep.create_successes.push(
                        <u64 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "createFails" => intermediate_rep.create_fails.push(
                        <u64 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "sandboxStartingCount" => intermediate_rep.sandbox_starting_count.push(
                        <u32 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "sandboxPausedCount" => intermediate_rep.sandbox_paused_count.push(
                        <u32 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    _ => {
                        return std::result::Result::Err(
                            "Unexpected key while parsing Node".to_string(),
                        );
                    }
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(Node {
            version: intermediate_rep
                .version
                .into_iter()
                .next()
                .ok_or_else(|| "version missing in Node".to_string())?,
            commit: intermediate_rep
                .commit
                .into_iter()
                .next()
                .ok_or_else(|| "commit missing in Node".to_string())?,
            id: intermediate_rep
                .id
                .into_iter()
                .next()
                .ok_or_else(|| "id missing in Node".to_string())?,
            service_instance_id: intermediate_rep
                .service_instance_id
                .into_iter()
                .next()
                .ok_or_else(|| "serviceInstanceID missing in Node".to_string())?,
            cluster_id: intermediate_rep
                .cluster_id
                .into_iter()
                .next()
                .ok_or_else(|| "clusterID missing in Node".to_string())?,
            machine_info: intermediate_rep
                .machine_info
                .into_iter()
                .next()
                .ok_or_else(|| "machineInfo missing in Node".to_string())?,
            p2p_endpoint: intermediate_rep.p2p_endpoint.into_iter().next(),
            status: intermediate_rep
                .status
                .into_iter()
                .next()
                .ok_or_else(|| "status missing in Node".to_string())?,
            sandbox_count: intermediate_rep
                .sandbox_count
                .into_iter()
                .next()
                .ok_or_else(|| "sandboxCount missing in Node".to_string())?,
            metrics: intermediate_rep
                .metrics
                .into_iter()
                .next()
                .ok_or_else(|| "metrics missing in Node".to_string())?,
            create_successes: intermediate_rep
                .create_successes
                .into_iter()
                .next()
                .ok_or_else(|| "createSuccesses missing in Node".to_string())?,
            create_fails: intermediate_rep
                .create_fails
                .into_iter()
                .next()
                .ok_or_else(|| "createFails missing in Node".to_string())?,
            sandbox_starting_count: intermediate_rep
                .sandbox_starting_count
                .into_iter()
                .next()
                .ok_or_else(|| "sandboxStartingCount missing in Node".to_string())?,
            sandbox_paused_count: intermediate_rep
                .sandbox_paused_count
                .into_iter()
                .next()
                .ok_or_else(|| "sandboxPausedCount missing in Node".to_string())?,
        })
    }
}

// Methods for converting between header::IntoHeaderValue<Node> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<Node>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<Node>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for Node - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<Node> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => match <Node as std::str::FromStr>::from_str(value) {
                std::result::Result::Ok(value) => {
                    std::result::Result::Ok(header::IntoHeaderValue(value))
                }
                std::result::Result::Err(err) => std::result::Result::Err(format!(
                    r#"Unable to convert header value '{value}' into Node - {err}"#
                )),
            },
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct NodeDetail {
    /// Identifier of the cluster
    #[serde(rename = "clusterID")]
    #[validate(custom(function = "check_xss_string"))]
    pub cluster_id: String,

    /// Version of the orchestrator
    #[serde(rename = "version")]
    #[validate(custom(function = "check_xss_string"))]
    pub version: String,

    /// Commit of the orchestrator
    #[serde(rename = "commit")]
    #[validate(custom(function = "check_xss_string"))]
    pub commit: String,

    /// Identifier of the node
    #[serde(rename = "id")]
    #[validate(custom(function = "check_xss_string"))]
    pub id: String,

    /// Service instance identifier of the node
    #[serde(rename = "serviceInstanceID")]
    #[validate(custom(function = "check_xss_string"))]
    pub service_instance_id: String,

    #[serde(rename = "machineInfo")]
    #[validate(nested)]
    pub machine_info: models::MachineInfo,

    #[serde(rename = "status")]
    #[validate(nested)]
    pub status: models::NodeStatus,

    /// Number of sandboxes running on the node
    #[serde(rename = "sandboxCount")]
    pub sandbox_count: u32,

    #[serde(rename = "metrics")]
    #[validate(nested)]
    pub metrics: models::NodeMetrics,

    /// Number of sandbox create successes
    #[serde(rename = "createSuccesses")]
    pub create_successes: u64,

    /// Number of sandbox create fails
    #[serde(rename = "createFails")]
    pub create_fails: u64,

    /// Number of sandboxes currently in the Paused state
    #[serde(rename = "sandboxPausedCount")]
    pub sandbox_paused_count: u32,
}

impl NodeDetail {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new(
        cluster_id: String,
        version: String,
        commit: String,
        id: String,
        service_instance_id: String,
        machine_info: models::MachineInfo,
        status: models::NodeStatus,
        sandbox_count: u32,
        metrics: models::NodeMetrics,
        create_successes: u64,
        create_fails: u64,
        sandbox_paused_count: u32,
    ) -> NodeDetail {
        NodeDetail {
            cluster_id,
            version,
            commit,
            id,
            service_instance_id,
            machine_info,
            status,
            sandbox_count,
            metrics,
            create_successes,
            create_fails,
            sandbox_paused_count,
        }
    }
}

/// Converts the NodeDetail value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for NodeDetail {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> = vec![
            Some("clusterID".to_string()),
            Some(self.cluster_id.to_string()),
            Some("version".to_string()),
            Some(self.version.to_string()),
            Some("commit".to_string()),
            Some(self.commit.to_string()),
            Some("id".to_string()),
            Some(self.id.to_string()),
            Some("serviceInstanceID".to_string()),
            Some(self.service_instance_id.to_string()),
            // Skipping machineInfo in query parameter serialization

            // Skipping status in query parameter serialization
            Some("sandboxCount".to_string()),
            Some(self.sandbox_count.to_string()),
            // Skipping metrics in query parameter serialization
            Some("createSuccesses".to_string()),
            Some(self.create_successes.to_string()),
            Some("createFails".to_string()),
            Some(self.create_fails.to_string()),
            Some("sandboxPausedCount".to_string()),
            Some(self.sandbox_paused_count.to_string()),
        ];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a NodeDetail value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for NodeDetail {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {
            pub cluster_id: Vec<String>,
            pub version: Vec<String>,
            pub commit: Vec<String>,
            pub id: Vec<String>,
            pub service_instance_id: Vec<String>,
            pub machine_info: Vec<models::MachineInfo>,
            pub status: Vec<models::NodeStatus>,
            pub sandbox_count: Vec<u32>,
            pub metrics: Vec<models::NodeMetrics>,
            pub create_successes: Vec<u64>,
            pub create_fails: Vec<u64>,
            pub sandbox_paused_count: Vec<u32>,
        }

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing NodeDetail".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    #[allow(clippy::redundant_clone)]
                    "clusterID" => intermediate_rep.cluster_id.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "version" => intermediate_rep.version.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "commit" => intermediate_rep.commit.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "id" => intermediate_rep.id.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "serviceInstanceID" => intermediate_rep.service_instance_id.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "machineInfo" => intermediate_rep.machine_info.push(
                        <models::MachineInfo as std::str::FromStr>::from_str(val)
                            .map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "status" => intermediate_rep.status.push(
                        <models::NodeStatus as std::str::FromStr>::from_str(val)
                            .map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "sandboxCount" => intermediate_rep.sandbox_count.push(
                        <u32 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "metrics" => intermediate_rep.metrics.push(
                        <models::NodeMetrics as std::str::FromStr>::from_str(val)
                            .map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "createSuccesses" => intermediate_rep.create_successes.push(
                        <u64 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "createFails" => intermediate_rep.create_fails.push(
                        <u64 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "sandboxPausedCount" => intermediate_rep.sandbox_paused_count.push(
                        <u32 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    _ => {
                        return std::result::Result::Err(
                            "Unexpected key while parsing NodeDetail".to_string(),
                        );
                    }
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(NodeDetail {
            cluster_id: intermediate_rep
                .cluster_id
                .into_iter()
                .next()
                .ok_or_else(|| "clusterID missing in NodeDetail".to_string())?,
            version: intermediate_rep
                .version
                .into_iter()
                .next()
                .ok_or_else(|| "version missing in NodeDetail".to_string())?,
            commit: intermediate_rep
                .commit
                .into_iter()
                .next()
                .ok_or_else(|| "commit missing in NodeDetail".to_string())?,
            id: intermediate_rep
                .id
                .into_iter()
                .next()
                .ok_or_else(|| "id missing in NodeDetail".to_string())?,
            service_instance_id: intermediate_rep
                .service_instance_id
                .into_iter()
                .next()
                .ok_or_else(|| "serviceInstanceID missing in NodeDetail".to_string())?,
            machine_info: intermediate_rep
                .machine_info
                .into_iter()
                .next()
                .ok_or_else(|| "machineInfo missing in NodeDetail".to_string())?,
            status: intermediate_rep
                .status
                .into_iter()
                .next()
                .ok_or_else(|| "status missing in NodeDetail".to_string())?,
            sandbox_count: intermediate_rep
                .sandbox_count
                .into_iter()
                .next()
                .ok_or_else(|| "sandboxCount missing in NodeDetail".to_string())?,
            metrics: intermediate_rep
                .metrics
                .into_iter()
                .next()
                .ok_or_else(|| "metrics missing in NodeDetail".to_string())?,
            create_successes: intermediate_rep
                .create_successes
                .into_iter()
                .next()
                .ok_or_else(|| "createSuccesses missing in NodeDetail".to_string())?,
            create_fails: intermediate_rep
                .create_fails
                .into_iter()
                .next()
                .ok_or_else(|| "createFails missing in NodeDetail".to_string())?,
            sandbox_paused_count: intermediate_rep
                .sandbox_paused_count
                .into_iter()
                .next()
                .ok_or_else(|| "sandboxPausedCount missing in NodeDetail".to_string())?,
        })
    }
}

// Methods for converting between header::IntoHeaderValue<NodeDetail> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<NodeDetail>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<NodeDetail>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for NodeDetail - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<NodeDetail> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => {
                match <NodeDetail as std::str::FromStr>::from_str(value) {
                    std::result::Result::Ok(value) => {
                        std::result::Result::Ok(header::IntoHeaderValue(value))
                    }
                    std::result::Result::Err(err) => std::result::Result::Err(format!(
                        r#"Unable to convert header value '{value}' into NodeDetail - {err}"#
                    )),
                }
            }
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

/// Node metrics
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct NodeMetrics {
    /// Number of allocated CPU cores for the active running sandboxes (excludes paused)
    #[serde(rename = "allocatedCPU")]
    pub allocated_cpu: u32,

    /// Node CPU usage percentage
    #[serde(rename = "cpuPercent")]
    pub cpu_percent: u32,

    /// Total number of CPU cores on the node
    #[serde(rename = "cpuCount")]
    pub cpu_count: u32,

    /// Amount of allocated memory in bytes for the active running sandboxes (excludes paused)
    #[serde(rename = "allocatedMemoryBytes")]
    pub allocated_memory_bytes: u64,

    /// Node memory used in bytes
    #[serde(rename = "memoryUsedBytes")]
    pub memory_used_bytes: u64,

    /// Total node memory in bytes
    #[serde(rename = "memoryTotalBytes")]
    pub memory_total_bytes: u64,

    /// Detailed metrics for each disk/mount point
    #[serde(rename = "disks")]
    #[validate(nested)]
    pub disks: Vec<models::DiskMetrics>,

    /// Sum of CPU reservations across all sandboxes currently in the Paused state
    #[serde(rename = "pausedAllocatedCPU")]
    pub paused_allocated_cpu: u32,

    /// Sum of memory reservations (bytes) across all sandboxes currently in the Paused state
    #[serde(rename = "pausedAllocatedMemoryBytes")]
    pub paused_allocated_memory_bytes: u64,
}

impl NodeMetrics {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new(
        allocated_cpu: u32,
        cpu_percent: u32,
        cpu_count: u32,
        allocated_memory_bytes: u64,
        memory_used_bytes: u64,
        memory_total_bytes: u64,
        disks: Vec<models::DiskMetrics>,
        paused_allocated_cpu: u32,
        paused_allocated_memory_bytes: u64,
    ) -> NodeMetrics {
        NodeMetrics {
            allocated_cpu,
            cpu_percent,
            cpu_count,
            allocated_memory_bytes,
            memory_used_bytes,
            memory_total_bytes,
            disks,
            paused_allocated_cpu,
            paused_allocated_memory_bytes,
        }
    }
}

/// Converts the NodeMetrics value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for NodeMetrics {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> = vec![
            Some("allocatedCPU".to_string()),
            Some(self.allocated_cpu.to_string()),
            Some("cpuPercent".to_string()),
            Some(self.cpu_percent.to_string()),
            Some("cpuCount".to_string()),
            Some(self.cpu_count.to_string()),
            Some("allocatedMemoryBytes".to_string()),
            Some(self.allocated_memory_bytes.to_string()),
            Some("memoryUsedBytes".to_string()),
            Some(self.memory_used_bytes.to_string()),
            Some("memoryTotalBytes".to_string()),
            Some(self.memory_total_bytes.to_string()),
            // Skipping disks in query parameter serialization
            Some("pausedAllocatedCPU".to_string()),
            Some(self.paused_allocated_cpu.to_string()),
            Some("pausedAllocatedMemoryBytes".to_string()),
            Some(self.paused_allocated_memory_bytes.to_string()),
        ];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a NodeMetrics value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for NodeMetrics {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {
            pub allocated_cpu: Vec<u32>,
            pub cpu_percent: Vec<u32>,
            pub cpu_count: Vec<u32>,
            pub allocated_memory_bytes: Vec<u64>,
            pub memory_used_bytes: Vec<u64>,
            pub memory_total_bytes: Vec<u64>,
            pub disks: Vec<Vec<models::DiskMetrics>>,
            pub paused_allocated_cpu: Vec<u32>,
            pub paused_allocated_memory_bytes: Vec<u64>,
        }

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing NodeMetrics".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    #[allow(clippy::redundant_clone)]
                    "allocatedCPU" => intermediate_rep.allocated_cpu.push(
                        <u32 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "cpuPercent" => intermediate_rep.cpu_percent.push(
                        <u32 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "cpuCount" => intermediate_rep.cpu_count.push(
                        <u32 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "allocatedMemoryBytes" => intermediate_rep.allocated_memory_bytes.push(
                        <u64 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "memoryUsedBytes" => intermediate_rep.memory_used_bytes.push(
                        <u64 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "memoryTotalBytes" => intermediate_rep.memory_total_bytes.push(
                        <u64 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    "disks" => {
                        return std::result::Result::Err(
                            "Parsing a container in this style is not supported in NodeMetrics"
                                .to_string(),
                        );
                    }
                    #[allow(clippy::redundant_clone)]
                    "pausedAllocatedCPU" => intermediate_rep.paused_allocated_cpu.push(
                        <u32 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "pausedAllocatedMemoryBytes" => {
                        intermediate_rep.paused_allocated_memory_bytes.push(
                            <u64 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                        )
                    }
                    _ => {
                        return std::result::Result::Err(
                            "Unexpected key while parsing NodeMetrics".to_string(),
                        );
                    }
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(NodeMetrics {
            allocated_cpu: intermediate_rep
                .allocated_cpu
                .into_iter()
                .next()
                .ok_or_else(|| "allocatedCPU missing in NodeMetrics".to_string())?,
            cpu_percent: intermediate_rep
                .cpu_percent
                .into_iter()
                .next()
                .ok_or_else(|| "cpuPercent missing in NodeMetrics".to_string())?,
            cpu_count: intermediate_rep
                .cpu_count
                .into_iter()
                .next()
                .ok_or_else(|| "cpuCount missing in NodeMetrics".to_string())?,
            allocated_memory_bytes: intermediate_rep
                .allocated_memory_bytes
                .into_iter()
                .next()
                .ok_or_else(|| "allocatedMemoryBytes missing in NodeMetrics".to_string())?,
            memory_used_bytes: intermediate_rep
                .memory_used_bytes
                .into_iter()
                .next()
                .ok_or_else(|| "memoryUsedBytes missing in NodeMetrics".to_string())?,
            memory_total_bytes: intermediate_rep
                .memory_total_bytes
                .into_iter()
                .next()
                .ok_or_else(|| "memoryTotalBytes missing in NodeMetrics".to_string())?,
            disks: intermediate_rep
                .disks
                .into_iter()
                .next()
                .ok_or_else(|| "disks missing in NodeMetrics".to_string())?,
            paused_allocated_cpu: intermediate_rep
                .paused_allocated_cpu
                .into_iter()
                .next()
                .ok_or_else(|| "pausedAllocatedCPU missing in NodeMetrics".to_string())?,
            paused_allocated_memory_bytes: intermediate_rep
                .paused_allocated_memory_bytes
                .into_iter()
                .next()
                .ok_or_else(|| "pausedAllocatedMemoryBytes missing in NodeMetrics".to_string())?,
        })
    }
}

// Methods for converting between header::IntoHeaderValue<NodeMetrics> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<NodeMetrics>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<NodeMetrics>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for NodeMetrics - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<NodeMetrics> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => {
                match <NodeMetrics as std::str::FromStr>::from_str(value) {
                    std::result::Result::Ok(value) => {
                        std::result::Result::Ok(header::IntoHeaderValue(value))
                    }
                    std::result::Result::Err(err) => std::result::Result::Err(format!(
                        r#"Unable to convert header value '{value}' into NodeMetrics - {err}"#
                    )),
                }
            }
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

/// Status of the node. - draining: the node is bound to be shut down. It will not accept new sandboxes and will stop once all existing sandboxes are done.
/// Enumeration of values.
/// Since this enum's variants do not hold data, we can easily define them as `#[repr(C)]`
/// which helps with FFI.
#[allow(non_camel_case_types, clippy::large_enum_variant)]
#[repr(C)]
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, serde::Serialize, serde::Deserialize,
)]
#[cfg_attr(feature = "conversion", derive(frunk_enum_derive::LabelledGenericEnum))]
pub enum NodeStatus {
    #[serde(rename = "ready")]
    NodeStatusReady,
    #[serde(rename = "draining")]
    NodeStatusDraining,
    #[serde(rename = "connecting")]
    NodeStatusConnecting,
    #[serde(rename = "unhealthy")]
    NodeStatusUnhealthy,
}

impl validator::Validate for NodeStatus {
    fn validate(&self) -> std::result::Result<(), validator::ValidationErrors> {
        std::result::Result::Ok(())
    }
}

impl std::fmt::Display for NodeStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match *self {
            NodeStatus::NodeStatusReady => write!(f, "ready"),
            NodeStatus::NodeStatusDraining => write!(f, "draining"),
            NodeStatus::NodeStatusConnecting => write!(f, "connecting"),
            NodeStatus::NodeStatusUnhealthy => write!(f, "unhealthy"),
        }
    }
}

impl std::str::FromStr for NodeStatus {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        match s {
            "ready" => std::result::Result::Ok(NodeStatus::NodeStatusReady),
            "draining" => std::result::Result::Ok(NodeStatus::NodeStatusDraining),
            "connecting" => std::result::Result::Ok(NodeStatus::NodeStatusConnecting),
            "unhealthy" => std::result::Result::Ok(NodeStatus::NodeStatusUnhealthy),
            _ => std::result::Result::Err(format!(r#"Value not valid: {s}"#)),
        }
    }
}

/// Sort direction
/// Enumeration of values.
/// Since this enum's variants do not hold data, we can easily define them as `#[repr(C)]`
/// which helps with FFI.
#[allow(non_camel_case_types, clippy::large_enum_variant)]
#[repr(C)]
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, serde::Serialize, serde::Deserialize,
)]
#[cfg_attr(feature = "conversion", derive(frunk_enum_derive::LabelledGenericEnum))]
pub enum OrderDirection {
    #[serde(rename = "asc")]
    Asc,
    #[serde(rename = "desc")]
    Desc,
}

impl validator::Validate for OrderDirection {
    fn validate(&self) -> std::result::Result<(), validator::ValidationErrors> {
        std::result::Result::Ok(())
    }
}

impl std::fmt::Display for OrderDirection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match *self {
            OrderDirection::Asc => write!(f, "asc"),
            OrderDirection::Desc => write!(f, "desc"),
        }
    }
}

impl std::str::FromStr for OrderDirection {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        match s {
            "asc" => std::result::Result::Ok(OrderDirection::Asc),
            "desc" => std::result::Result::Ok(OrderDirection::Desc),
            _ => std::result::Result::Err(format!(r#"Value not valid: {s}"#)),
        }
    }
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct P2pEndpoint {
    /// Transport backend that understands the address (e.g. iroh)
    #[serde(rename = "backend")]
    #[validate(custom(function = "check_xss_string"))]
    pub backend: String,

    /// Backend-specific serialized endpoint address
    #[serde(rename = "address")]
    #[validate(custom(function = "check_xss_string"))]
    pub address: String,
}

impl P2pEndpoint {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new(backend: String, address: String) -> P2pEndpoint {
        P2pEndpoint { backend, address }
    }
}

/// Converts the P2pEndpoint value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for P2pEndpoint {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> = vec![
            Some("backend".to_string()),
            Some(self.backend.to_string()),
            Some("address".to_string()),
            Some(self.address.to_string()),
        ];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a P2pEndpoint value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for P2pEndpoint {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {
            pub backend: Vec<String>,
            pub address: Vec<String>,
        }

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing P2pEndpoint".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    #[allow(clippy::redundant_clone)]
                    "backend" => intermediate_rep.backend.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "address" => intermediate_rep.address.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    _ => {
                        return std::result::Result::Err(
                            "Unexpected key while parsing P2pEndpoint".to_string(),
                        );
                    }
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(P2pEndpoint {
            backend: intermediate_rep
                .backend
                .into_iter()
                .next()
                .ok_or_else(|| "backend missing in P2pEndpoint".to_string())?,
            address: intermediate_rep
                .address
                .into_iter()
                .next()
                .ok_or_else(|| "address missing in P2pEndpoint".to_string())?,
        })
    }
}

// Methods for converting between header::IntoHeaderValue<P2pEndpoint> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<P2pEndpoint>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<P2pEndpoint>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for P2pEndpoint - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<P2pEndpoint> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => {
                match <P2pEndpoint as std::str::FromStr>::from_str(value) {
                    std::result::Result::Ok(value) => {
                        std::result::Result::Ok(header::IntoHeaderValue(value))
                    }
                    std::result::Result::Err(err) => std::result::Result::Err(format!(
                        r#"Unable to convert header value '{value}' into P2pEndpoint - {err}"#
                    )),
                }
            }
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

/// AgentENV extension. A pulled image published to the shared repository.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct PulledImage {
    /// Reference to the published copy, usable as a sandbox image reference, such as `aenv/docker.io/library/python:3.12`.
    #[serde(rename = "image")]
    #[validate(custom(function = "check_xss_string"))]
    pub image: String,

    /// Digest of the published image.
    #[serde(rename = "imageDigest")]
    #[validate(custom(function = "check_xss_string"))]
    pub image_digest: String,
}

impl PulledImage {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new(image: String, image_digest: String) -> PulledImage {
        PulledImage {
            image,
            image_digest,
        }
    }
}

/// Converts the PulledImage value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for PulledImage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> = vec![
            Some("image".to_string()),
            Some(self.image.to_string()),
            Some("imageDigest".to_string()),
            Some(self.image_digest.to_string()),
        ];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a PulledImage value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for PulledImage {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {
            pub image: Vec<String>,
            pub image_digest: Vec<String>,
        }

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing PulledImage".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    #[allow(clippy::redundant_clone)]
                    "image" => intermediate_rep.image.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "imageDigest" => intermediate_rep.image_digest.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    _ => {
                        return std::result::Result::Err(
                            "Unexpected key while parsing PulledImage".to_string(),
                        );
                    }
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(PulledImage {
            image: intermediate_rep
                .image
                .into_iter()
                .next()
                .ok_or_else(|| "image missing in PulledImage".to_string())?,
            image_digest: intermediate_rep
                .image_digest
                .into_iter()
                .next()
                .ok_or_else(|| "imageDigest missing in PulledImage".to_string())?,
        })
    }
}

// Methods for converting between header::IntoHeaderValue<PulledImage> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<PulledImage>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<PulledImage>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for PulledImage - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<PulledImage> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => {
                match <PulledImage as std::str::FromStr>::from_str(value) {
                    std::result::Result::Ok(value) => {
                        std::result::Result::Ok(header::IntoHeaderValue(value))
                    }
                    std::result::Result::Err(err) => std::result::Result::Err(format!(
                        r#"Unable to convert header value '{value}' into PulledImage - {err}"#
                    )),
                }
            }
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct ResumedSandbox {
    /// Time to live for the sandbox in seconds.
    #[serde(rename = "timeout")]
    #[validate(range(min = 0u32))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timeout: Option<u32>,
}

impl ResumedSandbox {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new() -> ResumedSandbox {
        ResumedSandbox { timeout: Some(15) }
    }
}

/// Converts the ResumedSandbox value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for ResumedSandbox {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> = vec![
            self.timeout
                .as_ref()
                .map(|timeout| ["timeout".to_string(), timeout.to_string()].join(",")),
        ];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a ResumedSandbox value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for ResumedSandbox {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {
            pub timeout: Vec<u32>,
        }

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing ResumedSandbox".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    #[allow(clippy::redundant_clone)]
                    "timeout" => intermediate_rep.timeout.push(
                        <u32 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    _ => {
                        return std::result::Result::Err(
                            "Unexpected key while parsing ResumedSandbox".to_string(),
                        );
                    }
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(ResumedSandbox {
            timeout: intermediate_rep.timeout.into_iter().next(),
        })
    }
}

// Methods for converting between header::IntoHeaderValue<ResumedSandbox> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<ResumedSandbox>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<ResumedSandbox>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for ResumedSandbox - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<ResumedSandbox> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => {
                match <ResumedSandbox as std::str::FromStr>::from_str(value) {
                    std::result::Result::Ok(value) => {
                        std::result::Result::Ok(header::IntoHeaderValue(value))
                    }
                    std::result::Result::Err(err) => std::result::Result::Err(format!(
                        r#"Unable to convert header value '{value}' into ResumedSandbox - {err}"#
                    )),
                }
            }
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct Sandbox {
    /// Identifier of the template from which is the sandbox created
    #[serde(rename = "templateID")]
    #[validate(custom(function = "check_xss_string"))]
    pub template_id: String,

    /// Identifier of the sandbox
    #[serde(rename = "sandboxID")]
    #[validate(custom(function = "check_xss_string"))]
    pub sandbox_id: String,

    /// Alias of the template
    #[serde(rename = "alias")]
    #[validate(custom(function = "check_xss_string"))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub alias: Option<String>,

    /// Identifier of the client
    #[serde(rename = "clientID")]
    #[validate(custom(function = "check_xss_string"))]
    pub client_id: String,

    /// Version of the envd running in the sandbox
    #[serde(rename = "envdVersion")]
    #[validate(custom(function = "check_xss_string"))]
    pub envd_version: String,

    /// Access token used for envd communication
    #[serde(rename = "envdAccessToken")]
    #[validate(custom(function = "check_xss_string"))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub envd_access_token: Option<String>,

    /// Token required for accessing sandbox via proxy.
    #[serde(rename = "trafficAccessToken")]
    #[serde(deserialize_with = "deserialize_optional_nullable")]
    #[serde(default = "default_optional_nullable")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub traffic_access_token: Option<Nullable<String>>,

    /// Base domain where the sandbox traffic is accessible
    #[serde(rename = "domain")]
    #[serde(deserialize_with = "deserialize_optional_nullable")]
    #[serde(default = "default_optional_nullable")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub domain: Option<Nullable<String>>,
}

impl Sandbox {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new(
        template_id: String,
        sandbox_id: String,
        client_id: String,
        envd_version: String,
    ) -> Sandbox {
        Sandbox {
            template_id,
            sandbox_id,
            alias: None,
            client_id,
            envd_version,
            envd_access_token: None,
            traffic_access_token: None,
            domain: None,
        }
    }
}

/// Converts the Sandbox value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for Sandbox {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> = vec![
            Some("templateID".to_string()),
            Some(self.template_id.to_string()),
            Some("sandboxID".to_string()),
            Some(self.sandbox_id.to_string()),
            self.alias
                .as_ref()
                .map(|alias| ["alias".to_string(), alias.to_string()].join(",")),
            Some("clientID".to_string()),
            Some(self.client_id.to_string()),
            Some("envdVersion".to_string()),
            Some(self.envd_version.to_string()),
            self.envd_access_token.as_ref().map(|envd_access_token| {
                ["envdAccessToken".to_string(), envd_access_token.to_string()].join(",")
            }),
            self.traffic_access_token
                .as_ref()
                .map(|traffic_access_token| {
                    [
                        "trafficAccessToken".to_string(),
                        traffic_access_token
                            .as_ref()
                            .map_or("null".to_string(), |x| x.to_string()),
                    ]
                    .join(",")
                }),
            self.domain.as_ref().map(|domain| {
                [
                    "domain".to_string(),
                    domain
                        .as_ref()
                        .map_or("null".to_string(), |x| x.to_string()),
                ]
                .join(",")
            }),
        ];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a Sandbox value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for Sandbox {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {
            pub template_id: Vec<String>,
            pub sandbox_id: Vec<String>,
            pub alias: Vec<String>,
            pub client_id: Vec<String>,
            pub envd_version: Vec<String>,
            pub envd_access_token: Vec<String>,
            pub traffic_access_token: Vec<String>,
            pub domain: Vec<String>,
        }

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing Sandbox".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    #[allow(clippy::redundant_clone)]
                    "templateID" => intermediate_rep.template_id.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "sandboxID" => intermediate_rep.sandbox_id.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "alias" => intermediate_rep.alias.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "clientID" => intermediate_rep.client_id.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "envdVersion" => intermediate_rep.envd_version.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "envdAccessToken" => intermediate_rep.envd_access_token.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    "trafficAccessToken" => {
                        return std::result::Result::Err(
                            "Parsing a nullable type in this style is not supported in Sandbox"
                                .to_string(),
                        );
                    }
                    "domain" => {
                        return std::result::Result::Err(
                            "Parsing a nullable type in this style is not supported in Sandbox"
                                .to_string(),
                        );
                    }
                    _ => {
                        return std::result::Result::Err(
                            "Unexpected key while parsing Sandbox".to_string(),
                        );
                    }
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(Sandbox {
            template_id: intermediate_rep
                .template_id
                .into_iter()
                .next()
                .ok_or_else(|| "templateID missing in Sandbox".to_string())?,
            sandbox_id: intermediate_rep
                .sandbox_id
                .into_iter()
                .next()
                .ok_or_else(|| "sandboxID missing in Sandbox".to_string())?,
            alias: intermediate_rep.alias.into_iter().next(),
            client_id: intermediate_rep
                .client_id
                .into_iter()
                .next()
                .ok_or_else(|| "clientID missing in Sandbox".to_string())?,
            envd_version: intermediate_rep
                .envd_version
                .into_iter()
                .next()
                .ok_or_else(|| "envdVersion missing in Sandbox".to_string())?,
            envd_access_token: intermediate_rep.envd_access_token.into_iter().next(),
            traffic_access_token: std::result::Result::Err(
                "Nullable types not supported in Sandbox".to_string(),
            )?,
            domain: std::result::Result::Err(
                "Nullable types not supported in Sandbox".to_string(),
            )?,
        })
    }
}

// Methods for converting between header::IntoHeaderValue<Sandbox> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<Sandbox>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<Sandbox>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for Sandbox - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<Sandbox> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => {
                match <Sandbox as std::str::FromStr>::from_str(value) {
                    std::result::Result::Ok(value) => {
                        std::result::Result::Ok(header::IntoHeaderValue(value))
                    }
                    std::result::Result::Err(err) => std::result::Result::Err(format!(
                        r#"Unable to convert header value '{value}' into Sandbox - {err}"#
                    )),
                }
            }
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

/// Auto-resume configuration for paused sandboxes.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct SandboxAutoResumeConfig {
    /// Auto-resume enabled flag for paused sandboxes. Default false.
    #[serde(rename = "enabled")]
    pub enabled: bool,
}

impl SandboxAutoResumeConfig {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new() -> SandboxAutoResumeConfig {
        SandboxAutoResumeConfig { enabled: false }
    }
}

/// Converts the SandboxAutoResumeConfig value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for SandboxAutoResumeConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> =
            vec![Some("enabled".to_string()), Some(self.enabled.to_string())];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a SandboxAutoResumeConfig value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for SandboxAutoResumeConfig {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {
            pub enabled: Vec<bool>,
        }

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing SandboxAutoResumeConfig".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    #[allow(clippy::redundant_clone)]
                    "enabled" => intermediate_rep.enabled.push(
                        <bool as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    _ => {
                        return std::result::Result::Err(
                            "Unexpected key while parsing SandboxAutoResumeConfig".to_string(),
                        );
                    }
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(SandboxAutoResumeConfig {
            enabled: intermediate_rep
                .enabled
                .into_iter()
                .next()
                .ok_or_else(|| "enabled missing in SandboxAutoResumeConfig".to_string())?,
        })
    }
}

// Methods for converting between header::IntoHeaderValue<SandboxAutoResumeConfig> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<SandboxAutoResumeConfig>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<SandboxAutoResumeConfig>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for SandboxAutoResumeConfig - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<SandboxAutoResumeConfig> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => {
                match <SandboxAutoResumeConfig as std::str::FromStr>::from_str(value) {
                    std::result::Result::Ok(value) => {
                        std::result::Result::Ok(header::IntoHeaderValue(value))
                    }
                    std::result::Result::Err(err) => std::result::Result::Err(format!(
                        r#"Unable to convert header value '{value}' into SandboxAutoResumeConfig - {err}"#
                    )),
                }
            }
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

/// Auto-resume enabled flag for paused sandboxes. Default false.
#[derive(Debug, Clone, PartialEq, PartialOrd, serde::Serialize, serde::Deserialize)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct SandboxAutoResumeEnabled(pub bool);

impl validator::Validate for SandboxAutoResumeEnabled {
    fn validate(&self) -> std::result::Result<(), validator::ValidationErrors> {
        std::result::Result::Ok(())
    }
}

impl std::convert::From<bool> for SandboxAutoResumeEnabled {
    fn from(x: bool) -> Self {
        SandboxAutoResumeEnabled(x)
    }
}

impl std::convert::From<SandboxAutoResumeEnabled> for bool {
    fn from(x: SandboxAutoResumeEnabled) -> Self {
        x.0
    }
}

impl std::ops::Deref for SandboxAutoResumeEnabled {
    type Target = bool;
    fn deref(&self) -> &bool {
        &self.0
    }
}

impl std::ops::DerefMut for SandboxAutoResumeEnabled {
    fn deref_mut(&mut self) -> &mut bool {
        &mut self.0
    }
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct SandboxDetail {
    /// Identifier of the template from which is the sandbox created
    #[serde(rename = "templateID")]
    #[validate(custom(function = "check_xss_string"))]
    pub template_id: String,

    /// Alias of the template
    #[serde(rename = "alias")]
    #[validate(custom(function = "check_xss_string"))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub alias: Option<String>,

    /// Identifier of the sandbox
    #[serde(rename = "sandboxID")]
    #[validate(custom(function = "check_xss_string"))]
    pub sandbox_id: String,

    /// Identifier of the client
    #[serde(rename = "clientID")]
    #[validate(custom(function = "check_xss_string"))]
    pub client_id: String,

    /// Time when the sandbox was started
    #[serde(rename = "startedAt")]
    pub started_at: chrono::DateTime<chrono::Utc>,

    /// Time when the sandbox will expire
    #[serde(rename = "endAt")]
    pub end_at: chrono::DateTime<chrono::Utc>,

    /// Version of the envd running in the sandbox
    #[serde(rename = "envdVersion")]
    #[validate(custom(function = "check_xss_string"))]
    pub envd_version: String,

    /// Access token used for envd communication
    #[serde(rename = "envdAccessToken")]
    #[validate(custom(function = "check_xss_string"))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub envd_access_token: Option<String>,

    /// Whether internet access was explicitly enabled or disabled for the sandbox. Null means it was not explicitly set.
    #[serde(rename = "allowInternetAccess")]
    #[serde(deserialize_with = "deserialize_optional_nullable")]
    #[serde(default = "default_optional_nullable")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub allow_internet_access: Option<Nullable<bool>>,

    /// Base domain where the sandbox traffic is accessible
    #[serde(rename = "domain")]
    #[serde(deserialize_with = "deserialize_optional_nullable")]
    #[serde(default = "default_optional_nullable")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub domain: Option<Nullable<String>>,

    /// CPU cores for the sandbox
    #[serde(rename = "cpuCount")]
    #[validate(range(min = 1u32))]
    pub cpu_count: u32,

    /// Memory for the sandbox in MiB
    #[serde(rename = "memoryMB")]
    #[validate(range(min = 128u32))]
    pub memory_mb: u32,

    /// Disk size for the sandbox in MiB
    #[serde(rename = "diskSizeMB")]
    #[validate(range(min = 0u32))]
    pub disk_size_mb: u32,

    #[serde(rename = "metadata")]
    #[validate(custom(function = "check_xss_map_string"))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub metadata: Option<std::collections::HashMap<String, String>>,

    #[serde(rename = "state")]
    #[validate(nested)]
    pub state: models::SandboxState,

    #[serde(rename = "network")]
    #[validate(nested)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub network: Option<models::SandboxNetworkConfig>,

    #[serde(rename = "lifecycle")]
    #[validate(nested)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lifecycle: Option<models::SandboxLifecycle>,

    /// Seconds the sandbox may stay paused and unused before it is deleted. Null when no retention is set.
    #[serde(rename = "pausedRetentionSeconds")]
    pub paused_retention_seconds: Nullable<i64>,

    /// When the paused sandbox will be deleted. Null while the sandbox is not paused. For a paused sandbox it is the earlier of the paused retention deadline and, when the timeout action is kill (autoPause false), the timeout deadline (endAt); null when neither applies.
    #[serde(rename = "expiresAt")]
    pub expires_at: Nullable<chrono::DateTime<chrono::Utc>>,

    #[serde(rename = "volumeMounts")]
    #[validate(nested)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub volume_mounts: Option<Vec<models::SandboxVolumeMount>>,
}

impl SandboxDetail {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new(
        template_id: String,
        sandbox_id: String,
        client_id: String,
        started_at: chrono::DateTime<chrono::Utc>,
        end_at: chrono::DateTime<chrono::Utc>,
        envd_version: String,
        cpu_count: u32,
        memory_mb: u32,
        disk_size_mb: u32,
        state: models::SandboxState,
        paused_retention_seconds: Nullable<i64>,
        expires_at: Nullable<chrono::DateTime<chrono::Utc>>,
    ) -> SandboxDetail {
        SandboxDetail {
            template_id,
            alias: None,
            sandbox_id,
            client_id,
            started_at,
            end_at,
            envd_version,
            envd_access_token: None,
            allow_internet_access: None,
            domain: None,
            cpu_count,
            memory_mb,
            disk_size_mb,
            metadata: None,
            state,
            network: None,
            lifecycle: None,
            paused_retention_seconds,
            expires_at,
            volume_mounts: None,
        }
    }
}

/// Converts the SandboxDetail value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for SandboxDetail {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> = vec![
            Some("templateID".to_string()),
            Some(self.template_id.to_string()),
            self.alias
                .as_ref()
                .map(|alias| ["alias".to_string(), alias.to_string()].join(",")),
            Some("sandboxID".to_string()),
            Some(self.sandbox_id.to_string()),
            Some("clientID".to_string()),
            Some(self.client_id.to_string()),
            // Skipping startedAt in query parameter serialization

            // Skipping endAt in query parameter serialization
            Some("envdVersion".to_string()),
            Some(self.envd_version.to_string()),
            self.envd_access_token.as_ref().map(|envd_access_token| {
                ["envdAccessToken".to_string(), envd_access_token.to_string()].join(",")
            }),
            self.allow_internet_access
                .as_ref()
                .map(|allow_internet_access| {
                    [
                        "allowInternetAccess".to_string(),
                        allow_internet_access
                            .as_ref()
                            .map_or("null".to_string(), |x| x.to_string()),
                    ]
                    .join(",")
                }),
            self.domain.as_ref().map(|domain| {
                [
                    "domain".to_string(),
                    domain
                        .as_ref()
                        .map_or("null".to_string(), |x| x.to_string()),
                ]
                .join(",")
            }),
            Some("cpuCount".to_string()),
            Some(self.cpu_count.to_string()),
            Some("memoryMB".to_string()),
            Some(self.memory_mb.to_string()),
            Some("diskSizeMB".to_string()),
            Some(self.disk_size_mb.to_string()),
            // Skipping metadata in query parameter serialization

            // Skipping state in query parameter serialization

            // Skipping network in query parameter serialization

            // Skipping lifecycle in query parameter serialization
            Some("pausedRetentionSeconds".to_string()),
            Some(
                self.paused_retention_seconds
                    .as_ref()
                    .map_or("null".to_string(), |x| x.to_string()),
            ),
            // Skipping expiresAt in query parameter serialization

            // Skipping volumeMounts in query parameter serialization
        ];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a SandboxDetail value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for SandboxDetail {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {
            pub template_id: Vec<String>,
            pub alias: Vec<String>,
            pub sandbox_id: Vec<String>,
            pub client_id: Vec<String>,
            pub started_at: Vec<chrono::DateTime<chrono::Utc>>,
            pub end_at: Vec<chrono::DateTime<chrono::Utc>>,
            pub envd_version: Vec<String>,
            pub envd_access_token: Vec<String>,
            pub allow_internet_access: Vec<bool>,
            pub domain: Vec<String>,
            pub cpu_count: Vec<u32>,
            pub memory_mb: Vec<u32>,
            pub disk_size_mb: Vec<u32>,
            pub metadata: Vec<std::collections::HashMap<String, String>>,
            pub state: Vec<models::SandboxState>,
            pub network: Vec<models::SandboxNetworkConfig>,
            pub lifecycle: Vec<models::SandboxLifecycle>,
            pub paused_retention_seconds: Vec<i64>,
            pub expires_at: Vec<chrono::DateTime<chrono::Utc>>,
            pub volume_mounts: Vec<Vec<models::SandboxVolumeMount>>,
        }

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing SandboxDetail".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    #[allow(clippy::redundant_clone)]
                    "templateID" => intermediate_rep.template_id.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "alias" => intermediate_rep.alias.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "sandboxID" => intermediate_rep.sandbox_id.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "clientID" => intermediate_rep.client_id.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "startedAt" => intermediate_rep.started_at.push(
                        <chrono::DateTime<chrono::Utc> as std::str::FromStr>::from_str(val)
                            .map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "endAt" => intermediate_rep.end_at.push(
                        <chrono::DateTime<chrono::Utc> as std::str::FromStr>::from_str(val)
                            .map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "envdVersion" => intermediate_rep.envd_version.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "envdAccessToken" => intermediate_rep.envd_access_token.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    "allowInternetAccess" => return std::result::Result::Err(
                        "Parsing a nullable type in this style is not supported in SandboxDetail"
                            .to_string(),
                    ),
                    "domain" => return std::result::Result::Err(
                        "Parsing a nullable type in this style is not supported in SandboxDetail"
                            .to_string(),
                    ),
                    #[allow(clippy::redundant_clone)]
                    "cpuCount" => intermediate_rep.cpu_count.push(
                        <u32 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "memoryMB" => intermediate_rep.memory_mb.push(
                        <u32 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "diskSizeMB" => intermediate_rep.disk_size_mb.push(
                        <u32 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    "metadata" => {
                        return std::result::Result::Err(
                            "Parsing a container in this style is not supported in SandboxDetail"
                                .to_string(),
                        );
                    }
                    #[allow(clippy::redundant_clone)]
                    "state" => intermediate_rep.state.push(
                        <models::SandboxState as std::str::FromStr>::from_str(val)
                            .map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "network" => intermediate_rep.network.push(
                        <models::SandboxNetworkConfig as std::str::FromStr>::from_str(val)
                            .map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "lifecycle" => intermediate_rep.lifecycle.push(
                        <models::SandboxLifecycle as std::str::FromStr>::from_str(val)
                            .map_err(|x| x.to_string())?,
                    ),
                    "pausedRetentionSeconds" => return std::result::Result::Err(
                        "Parsing a nullable type in this style is not supported in SandboxDetail"
                            .to_string(),
                    ),
                    "expiresAt" => return std::result::Result::Err(
                        "Parsing a nullable type in this style is not supported in SandboxDetail"
                            .to_string(),
                    ),
                    "volumeMounts" => {
                        return std::result::Result::Err(
                            "Parsing a container in this style is not supported in SandboxDetail"
                                .to_string(),
                        );
                    }
                    _ => {
                        return std::result::Result::Err(
                            "Unexpected key while parsing SandboxDetail".to_string(),
                        );
                    }
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(SandboxDetail {
            template_id: intermediate_rep
                .template_id
                .into_iter()
                .next()
                .ok_or_else(|| "templateID missing in SandboxDetail".to_string())?,
            alias: intermediate_rep.alias.into_iter().next(),
            sandbox_id: intermediate_rep
                .sandbox_id
                .into_iter()
                .next()
                .ok_or_else(|| "sandboxID missing in SandboxDetail".to_string())?,
            client_id: intermediate_rep
                .client_id
                .into_iter()
                .next()
                .ok_or_else(|| "clientID missing in SandboxDetail".to_string())?,
            started_at: intermediate_rep
                .started_at
                .into_iter()
                .next()
                .ok_or_else(|| "startedAt missing in SandboxDetail".to_string())?,
            end_at: intermediate_rep
                .end_at
                .into_iter()
                .next()
                .ok_or_else(|| "endAt missing in SandboxDetail".to_string())?,
            envd_version: intermediate_rep
                .envd_version
                .into_iter()
                .next()
                .ok_or_else(|| "envdVersion missing in SandboxDetail".to_string())?,
            envd_access_token: intermediate_rep.envd_access_token.into_iter().next(),
            allow_internet_access: std::result::Result::Err(
                "Nullable types not supported in SandboxDetail".to_string(),
            )?,
            domain: std::result::Result::Err(
                "Nullable types not supported in SandboxDetail".to_string(),
            )?,
            cpu_count: intermediate_rep
                .cpu_count
                .into_iter()
                .next()
                .ok_or_else(|| "cpuCount missing in SandboxDetail".to_string())?,
            memory_mb: intermediate_rep
                .memory_mb
                .into_iter()
                .next()
                .ok_or_else(|| "memoryMB missing in SandboxDetail".to_string())?,
            disk_size_mb: intermediate_rep
                .disk_size_mb
                .into_iter()
                .next()
                .ok_or_else(|| "diskSizeMB missing in SandboxDetail".to_string())?,
            metadata: intermediate_rep.metadata.into_iter().next(),
            state: intermediate_rep
                .state
                .into_iter()
                .next()
                .ok_or_else(|| "state missing in SandboxDetail".to_string())?,
            network: intermediate_rep.network.into_iter().next(),
            lifecycle: intermediate_rep.lifecycle.into_iter().next(),
            paused_retention_seconds: std::result::Result::Err(
                "Nullable types not supported in SandboxDetail".to_string(),
            )?,
            expires_at: std::result::Result::Err(
                "Nullable types not supported in SandboxDetail".to_string(),
            )?,
            volume_mounts: intermediate_rep.volume_mounts.into_iter().next(),
        })
    }
}

// Methods for converting between header::IntoHeaderValue<SandboxDetail> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<SandboxDetail>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<SandboxDetail>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for SandboxDetail - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<SandboxDetail> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => {
                match <SandboxDetail as std::str::FromStr>::from_str(value) {
                    std::result::Result::Ok(value) => {
                        std::result::Result::Ok(header::IntoHeaderValue(value))
                    }
                    std::result::Result::Err(err) => std::result::Result::Err(format!(
                        r#"Unable to convert header value '{value}' into SandboxDetail - {err}"#
                    )),
                }
            }
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct SandboxForkRequest {
    /// Time to live for the new forked sandboxes in seconds. When omitted, each fork inherits the source sandbox timeout.
    #[serde(rename = "timeout")]
    #[validate(range(min = 0u32))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timeout: Option<u32>,

    /// Number of forked sandboxes to create. All forks boot from the same snapshot, so the snapshot is captured once regardless of count. Each fork succeeds or fails independently; the outcome of each is reported in its entry of the response list.
    #[serde(rename = "count")]
    #[validate(range(min = 1u32, max = 100u32))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub count: Option<u32>,
}

impl SandboxForkRequest {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new() -> SandboxForkRequest {
        SandboxForkRequest {
            timeout: None,
            count: Some(1),
        }
    }
}

/// Converts the SandboxForkRequest value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for SandboxForkRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> = vec![
            self.timeout
                .as_ref()
                .map(|timeout| ["timeout".to_string(), timeout.to_string()].join(",")),
            self.count
                .as_ref()
                .map(|count| ["count".to_string(), count.to_string()].join(",")),
        ];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a SandboxForkRequest value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for SandboxForkRequest {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {
            pub timeout: Vec<u32>,
            pub count: Vec<u32>,
        }

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing SandboxForkRequest".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    #[allow(clippy::redundant_clone)]
                    "timeout" => intermediate_rep.timeout.push(
                        <u32 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "count" => intermediate_rep.count.push(
                        <u32 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    _ => {
                        return std::result::Result::Err(
                            "Unexpected key while parsing SandboxForkRequest".to_string(),
                        );
                    }
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(SandboxForkRequest {
            timeout: intermediate_rep.timeout.into_iter().next(),
            count: intermediate_rep.count.into_iter().next(),
        })
    }
}

// Methods for converting between header::IntoHeaderValue<SandboxForkRequest> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<SandboxForkRequest>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<SandboxForkRequest>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for SandboxForkRequest - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<SandboxForkRequest> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => {
                match <SandboxForkRequest as std::str::FromStr>::from_str(value) {
                    std::result::Result::Ok(value) => {
                        std::result::Result::Ok(header::IntoHeaderValue(value))
                    }
                    std::result::Result::Err(err) => std::result::Result::Err(format!(
                        r#"Unable to convert header value '{value}' into SandboxForkRequest - {err}"#
                    )),
                }
            }
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

/// Result of one requested fork. Exactly one of sandbox or error is set: sandbox when the fork started successfully, error when it failed to start.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct SandboxForkResult {
    #[serde(rename = "sandbox")]
    #[validate(nested)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sandbox: Option<models::Sandbox>,

    #[serde(rename = "error")]
    #[validate(nested)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<models::Error>,
}

impl SandboxForkResult {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new() -> SandboxForkResult {
        SandboxForkResult {
            sandbox: None,
            error: None,
        }
    }
}

/// Converts the SandboxForkResult value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for SandboxForkResult {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> = vec![
            // Skipping sandbox in query parameter serialization

            // Skipping error in query parameter serialization

        ];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a SandboxForkResult value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for SandboxForkResult {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {
            pub sandbox: Vec<models::Sandbox>,
            pub error: Vec<models::Error>,
        }

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing SandboxForkResult".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    #[allow(clippy::redundant_clone)]
                    "sandbox" => intermediate_rep.sandbox.push(
                        <models::Sandbox as std::str::FromStr>::from_str(val)
                            .map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "error" => intermediate_rep.error.push(
                        <models::Error as std::str::FromStr>::from_str(val)
                            .map_err(|x| x.to_string())?,
                    ),
                    _ => {
                        return std::result::Result::Err(
                            "Unexpected key while parsing SandboxForkResult".to_string(),
                        );
                    }
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(SandboxForkResult {
            sandbox: intermediate_rep.sandbox.into_iter().next(),
            error: intermediate_rep.error.into_iter().next(),
        })
    }
}

// Methods for converting between header::IntoHeaderValue<SandboxForkResult> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<SandboxForkResult>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<SandboxForkResult>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for SandboxForkResult - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<SandboxForkResult> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => {
                match <SandboxForkResult as std::str::FromStr>::from_str(value) {
                    std::result::Result::Ok(value) => {
                        std::result::Result::Ok(header::IntoHeaderValue(value))
                    }
                    std::result::Result::Err(err) => std::result::Result::Err(format!(
                        r#"Unable to convert header value '{value}' into SandboxForkResult - {err}"#
                    )),
                }
            }
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

/// Sandbox lifecycle policy returned by sandbox info.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct SandboxLifecycle {
    /// Whether the sandbox can auto-resume.
    #[serde(rename = "autoResume")]
    pub auto_resume: bool,

    #[serde(rename = "onTimeout")]
    #[validate(nested)]
    pub on_timeout: models::SandboxOnTimeout,
}

impl SandboxLifecycle {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new(auto_resume: bool, on_timeout: models::SandboxOnTimeout) -> SandboxLifecycle {
        SandboxLifecycle {
            auto_resume,
            on_timeout,
        }
    }
}

/// Converts the SandboxLifecycle value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for SandboxLifecycle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> = vec![
            Some("autoResume".to_string()),
            Some(self.auto_resume.to_string()),
            // Skipping onTimeout in query parameter serialization
        ];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a SandboxLifecycle value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for SandboxLifecycle {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {
            pub auto_resume: Vec<bool>,
            pub on_timeout: Vec<models::SandboxOnTimeout>,
        }

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing SandboxLifecycle".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    #[allow(clippy::redundant_clone)]
                    "autoResume" => intermediate_rep.auto_resume.push(
                        <bool as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "onTimeout" => intermediate_rep.on_timeout.push(
                        <models::SandboxOnTimeout as std::str::FromStr>::from_str(val)
                            .map_err(|x| x.to_string())?,
                    ),
                    _ => {
                        return std::result::Result::Err(
                            "Unexpected key while parsing SandboxLifecycle".to_string(),
                        );
                    }
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(SandboxLifecycle {
            auto_resume: intermediate_rep
                .auto_resume
                .into_iter()
                .next()
                .ok_or_else(|| "autoResume missing in SandboxLifecycle".to_string())?,
            on_timeout: intermediate_rep
                .on_timeout
                .into_iter()
                .next()
                .ok_or_else(|| "onTimeout missing in SandboxLifecycle".to_string())?,
        })
    }
}

// Methods for converting between header::IntoHeaderValue<SandboxLifecycle> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<SandboxLifecycle>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<SandboxLifecycle>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for SandboxLifecycle - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<SandboxLifecycle> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => {
                match <SandboxLifecycle as std::str::FromStr>::from_str(value) {
                    std::result::Result::Ok(value) => {
                        std::result::Result::Ok(header::IntoHeaderValue(value))
                    }
                    std::result::Result::Err(err) => std::result::Result::Err(format!(
                        r#"Unable to convert header value '{value}' into SandboxLifecycle - {err}"#
                    )),
                }
            }
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct SandboxLogEntry {
    /// Timestamp of the log entry
    #[serde(rename = "timestamp")]
    pub timestamp: chrono::DateTime<chrono::Utc>,

    /// Log message content
    #[serde(rename = "message")]
    #[validate(custom(function = "check_xss_string"))]
    pub message: String,

    #[serde(rename = "level")]
    #[validate(nested)]
    pub level: models::LogLevel,

    #[serde(rename = "fields")]
    #[validate(custom(function = "check_xss_map_string"))]
    pub fields: std::collections::HashMap<String, String>,
}

impl SandboxLogEntry {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new(
        timestamp: chrono::DateTime<chrono::Utc>,
        message: String,
        level: models::LogLevel,
        fields: std::collections::HashMap<String, String>,
    ) -> SandboxLogEntry {
        SandboxLogEntry {
            timestamp,
            message,
            level,
            fields,
        }
    }
}

/// Converts the SandboxLogEntry value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for SandboxLogEntry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> = vec![
            // Skipping timestamp in query parameter serialization
            Some("message".to_string()),
            Some(self.message.to_string()),
            // Skipping level in query parameter serialization

            // Skipping fields in query parameter serialization
        ];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a SandboxLogEntry value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for SandboxLogEntry {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {
            pub timestamp: Vec<chrono::DateTime<chrono::Utc>>,
            pub message: Vec<String>,
            pub level: Vec<models::LogLevel>,
            pub fields: Vec<std::collections::HashMap<String, String>>,
        }

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing SandboxLogEntry".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    #[allow(clippy::redundant_clone)]
                    "timestamp" => intermediate_rep.timestamp.push(
                        <chrono::DateTime<chrono::Utc> as std::str::FromStr>::from_str(val)
                            .map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "message" => intermediate_rep.message.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "level" => intermediate_rep.level.push(
                        <models::LogLevel as std::str::FromStr>::from_str(val)
                            .map_err(|x| x.to_string())?,
                    ),
                    "fields" => {
                        return std::result::Result::Err(
                            "Parsing a container in this style is not supported in SandboxLogEntry"
                                .to_string(),
                        );
                    }
                    _ => {
                        return std::result::Result::Err(
                            "Unexpected key while parsing SandboxLogEntry".to_string(),
                        );
                    }
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(SandboxLogEntry {
            timestamp: intermediate_rep
                .timestamp
                .into_iter()
                .next()
                .ok_or_else(|| "timestamp missing in SandboxLogEntry".to_string())?,
            message: intermediate_rep
                .message
                .into_iter()
                .next()
                .ok_or_else(|| "message missing in SandboxLogEntry".to_string())?,
            level: intermediate_rep
                .level
                .into_iter()
                .next()
                .ok_or_else(|| "level missing in SandboxLogEntry".to_string())?,
            fields: intermediate_rep
                .fields
                .into_iter()
                .next()
                .ok_or_else(|| "fields missing in SandboxLogEntry".to_string())?,
        })
    }
}

// Methods for converting between header::IntoHeaderValue<SandboxLogEntry> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<SandboxLogEntry>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<SandboxLogEntry>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for SandboxLogEntry - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<SandboxLogEntry> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => {
                match <SandboxLogEntry as std::str::FromStr>::from_str(value) {
                    std::result::Result::Ok(value) => {
                        std::result::Result::Ok(header::IntoHeaderValue(value))
                    }
                    std::result::Result::Err(err) => std::result::Result::Err(format!(
                        r#"Unable to convert header value '{value}' into SandboxLogEntry - {err}"#
                    )),
                }
            }
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct SandboxLogsV2Response {
    /// Sandbox logs structured
    #[serde(rename = "logs")]
    #[validate(nested)]
    pub logs: Vec<models::SandboxLogEntry>,
}

impl SandboxLogsV2Response {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new(logs: Vec<models::SandboxLogEntry>) -> SandboxLogsV2Response {
        SandboxLogsV2Response { logs }
    }
}

/// Converts the SandboxLogsV2Response value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for SandboxLogsV2Response {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> = vec![
            // Skipping logs in query parameter serialization

        ];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a SandboxLogsV2Response value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for SandboxLogsV2Response {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {
            pub logs: Vec<Vec<models::SandboxLogEntry>>,
        }

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing SandboxLogsV2Response".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    "logs" => return std::result::Result::Err("Parsing a container in this style is not supported in SandboxLogsV2Response".to_string()),
                    _ => return std::result::Result::Err("Unexpected key while parsing SandboxLogsV2Response".to_string())
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(SandboxLogsV2Response {
            logs: intermediate_rep
                .logs
                .into_iter()
                .next()
                .ok_or_else(|| "logs missing in SandboxLogsV2Response".to_string())?,
        })
    }
}

// Methods for converting between header::IntoHeaderValue<SandboxLogsV2Response> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<SandboxLogsV2Response>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<SandboxLogsV2Response>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for SandboxLogsV2Response - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<SandboxLogsV2Response> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => {
                match <SandboxLogsV2Response as std::str::FromStr>::from_str(value) {
                    std::result::Result::Ok(value) => {
                        std::result::Result::Ok(header::IntoHeaderValue(value))
                    }
                    std::result::Result::Err(err) => std::result::Result::Err(format!(
                        r#"Unable to convert header value '{value}' into SandboxLogsV2Response - {err}"#
                    )),
                }
            }
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

/// Metric entry with timestamp and line
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct SandboxMetric {
    /// Timestamp of the metric entry
    #[serde(rename = "timestamp")]
    pub timestamp: chrono::DateTime<chrono::Utc>,

    /// Timestamp of the metric entry in Unix time (seconds since epoch)
    #[serde(rename = "timestampUnix")]
    pub timestamp_unix: i64,

    /// Number of CPU cores
    #[serde(rename = "cpuCount")]
    pub cpu_count: i32,

    /// CPU usage percentage
    #[serde(rename = "cpuUsedPct")]
    pub cpu_used_pct: f32,

    /// Memory used in bytes
    #[serde(rename = "memUsed")]
    pub mem_used: i64,

    /// Total memory in bytes
    #[serde(rename = "memTotal")]
    pub mem_total: i64,

    /// Cached memory (page cache) in bytes
    #[serde(rename = "memCache")]
    pub mem_cache: i64,

    /// Disk used in bytes
    #[serde(rename = "diskUsed")]
    pub disk_used: i64,

    /// Total disk space in bytes
    #[serde(rename = "diskTotal")]
    pub disk_total: i64,
}

impl SandboxMetric {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new(
        timestamp: chrono::DateTime<chrono::Utc>,
        timestamp_unix: i64,
        cpu_count: i32,
        cpu_used_pct: f32,
        mem_used: i64,
        mem_total: i64,
        mem_cache: i64,
        disk_used: i64,
        disk_total: i64,
    ) -> SandboxMetric {
        SandboxMetric {
            timestamp,
            timestamp_unix,
            cpu_count,
            cpu_used_pct,
            mem_used,
            mem_total,
            mem_cache,
            disk_used,
            disk_total,
        }
    }
}

/// Converts the SandboxMetric value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for SandboxMetric {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> = vec![
            // Skipping timestamp in query parameter serialization
            Some("timestampUnix".to_string()),
            Some(self.timestamp_unix.to_string()),
            Some("cpuCount".to_string()),
            Some(self.cpu_count.to_string()),
            Some("cpuUsedPct".to_string()),
            Some(self.cpu_used_pct.to_string()),
            Some("memUsed".to_string()),
            Some(self.mem_used.to_string()),
            Some("memTotal".to_string()),
            Some(self.mem_total.to_string()),
            Some("memCache".to_string()),
            Some(self.mem_cache.to_string()),
            Some("diskUsed".to_string()),
            Some(self.disk_used.to_string()),
            Some("diskTotal".to_string()),
            Some(self.disk_total.to_string()),
        ];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a SandboxMetric value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for SandboxMetric {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {
            pub timestamp: Vec<chrono::DateTime<chrono::Utc>>,
            pub timestamp_unix: Vec<i64>,
            pub cpu_count: Vec<i32>,
            pub cpu_used_pct: Vec<f32>,
            pub mem_used: Vec<i64>,
            pub mem_total: Vec<i64>,
            pub mem_cache: Vec<i64>,
            pub disk_used: Vec<i64>,
            pub disk_total: Vec<i64>,
        }

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing SandboxMetric".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    #[allow(clippy::redundant_clone)]
                    "timestamp" => intermediate_rep.timestamp.push(
                        <chrono::DateTime<chrono::Utc> as std::str::FromStr>::from_str(val)
                            .map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "timestampUnix" => intermediate_rep.timestamp_unix.push(
                        <i64 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "cpuCount" => intermediate_rep.cpu_count.push(
                        <i32 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "cpuUsedPct" => intermediate_rep.cpu_used_pct.push(
                        <f32 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "memUsed" => intermediate_rep.mem_used.push(
                        <i64 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "memTotal" => intermediate_rep.mem_total.push(
                        <i64 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "memCache" => intermediate_rep.mem_cache.push(
                        <i64 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "diskUsed" => intermediate_rep.disk_used.push(
                        <i64 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "diskTotal" => intermediate_rep.disk_total.push(
                        <i64 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    _ => {
                        return std::result::Result::Err(
                            "Unexpected key while parsing SandboxMetric".to_string(),
                        );
                    }
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(SandboxMetric {
            timestamp: intermediate_rep
                .timestamp
                .into_iter()
                .next()
                .ok_or_else(|| "timestamp missing in SandboxMetric".to_string())?,
            timestamp_unix: intermediate_rep
                .timestamp_unix
                .into_iter()
                .next()
                .ok_or_else(|| "timestampUnix missing in SandboxMetric".to_string())?,
            cpu_count: intermediate_rep
                .cpu_count
                .into_iter()
                .next()
                .ok_or_else(|| "cpuCount missing in SandboxMetric".to_string())?,
            cpu_used_pct: intermediate_rep
                .cpu_used_pct
                .into_iter()
                .next()
                .ok_or_else(|| "cpuUsedPct missing in SandboxMetric".to_string())?,
            mem_used: intermediate_rep
                .mem_used
                .into_iter()
                .next()
                .ok_or_else(|| "memUsed missing in SandboxMetric".to_string())?,
            mem_total: intermediate_rep
                .mem_total
                .into_iter()
                .next()
                .ok_or_else(|| "memTotal missing in SandboxMetric".to_string())?,
            mem_cache: intermediate_rep
                .mem_cache
                .into_iter()
                .next()
                .ok_or_else(|| "memCache missing in SandboxMetric".to_string())?,
            disk_used: intermediate_rep
                .disk_used
                .into_iter()
                .next()
                .ok_or_else(|| "diskUsed missing in SandboxMetric".to_string())?,
            disk_total: intermediate_rep
                .disk_total
                .into_iter()
                .next()
                .ok_or_else(|| "diskTotal missing in SandboxMetric".to_string())?,
        })
    }
}

// Methods for converting between header::IntoHeaderValue<SandboxMetric> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<SandboxMetric>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<SandboxMetric>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for SandboxMetric - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<SandboxMetric> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => {
                match <SandboxMetric as std::str::FromStr>::from_str(value) {
                    std::result::Result::Ok(value) => {
                        std::result::Result::Ok(header::IntoHeaderValue(value))
                    }
                    std::result::Result::Err(err) => std::result::Result::Err(format!(
                        r#"Unable to convert header value '{value}' into SandboxMetric - {err}"#
                    )),
                }
            }
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct SandboxNetworkConfig {
    /// Specify if the sandbox URLs should be accessible only with authentication.
    #[serde(rename = "allowPublicTraffic")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub allow_public_traffic: Option<bool>,

    /// List of allowed destinations for egress traffic. Each entry can be a CIDR block (e.g. \"8.8.8.8/32\"), a bare IP address (e.g. \"8.8.8.8\"), or a domain name (e.g. \"example.com\", \"*.example.com\"). Allowed entries always take precedence over denied entries. When allowOut contains a domain, see dnsServers for additional DNS access.
    #[serde(rename = "allowOut")]
    #[validate(custom(function = "check_xss_vec_string"))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub allow_out: Option<Vec<String>>,

    /// List of denied CIDR blocks or IP addresses for egress traffic. Domain names are not supported for deny rules.
    #[serde(rename = "denyOut")]
    #[validate(custom(function = "check_xss_vec_string"))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub deny_out: Option<Vec<String>>,

    /// Only applies when allowOut contains a domain. Omit to allow UDP/TCP port 53 on the node-selected resolver (fallback 8.8.8.8). An explicit list instead allows all ports on the listed IPv4 addresses, subject to node restrictions. An empty list grants no additional access. This does not change the sandbox's /etc/resolv.conf.
    #[serde(rename = "dnsServers")]
    #[validate(length(max = 10), custom(function = "check_xss_vec_string"))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dns_servers: Option<Vec<String>>,

    /// Specify host mask which will be used for all sandbox requests
    #[serde(rename = "maskRequestHost")]
    #[validate(custom(function = "check_xss_string"))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mask_request_host: Option<String>,
}

impl SandboxNetworkConfig {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new() -> SandboxNetworkConfig {
        SandboxNetworkConfig {
            allow_public_traffic: Some(true),
            allow_out: None,
            deny_out: None,
            dns_servers: None,
            mask_request_host: None,
        }
    }
}

/// Converts the SandboxNetworkConfig value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for SandboxNetworkConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> = vec![
            self.allow_public_traffic
                .as_ref()
                .map(|allow_public_traffic| {
                    [
                        "allowPublicTraffic".to_string(),
                        allow_public_traffic.to_string(),
                    ]
                    .join(",")
                }),
            self.allow_out.as_ref().map(|allow_out| {
                [
                    "allowOut".to_string(),
                    allow_out
                        .iter()
                        .map(|x| x.to_string())
                        .collect::<Vec<_>>()
                        .join(","),
                ]
                .join(",")
            }),
            self.deny_out.as_ref().map(|deny_out| {
                [
                    "denyOut".to_string(),
                    deny_out
                        .iter()
                        .map(|x| x.to_string())
                        .collect::<Vec<_>>()
                        .join(","),
                ]
                .join(",")
            }),
            self.dns_servers.as_ref().map(|dns_servers| {
                [
                    "dnsServers".to_string(),
                    dns_servers
                        .iter()
                        .map(|x| x.to_string())
                        .collect::<Vec<_>>()
                        .join(","),
                ]
                .join(",")
            }),
            self.mask_request_host.as_ref().map(|mask_request_host| {
                ["maskRequestHost".to_string(), mask_request_host.to_string()].join(",")
            }),
        ];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a SandboxNetworkConfig value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for SandboxNetworkConfig {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {
            pub allow_public_traffic: Vec<bool>,
            pub allow_out: Vec<Vec<String>>,
            pub deny_out: Vec<Vec<String>>,
            pub dns_servers: Vec<Vec<String>>,
            pub mask_request_host: Vec<String>,
        }

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing SandboxNetworkConfig".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    #[allow(clippy::redundant_clone)]
                    "allowPublicTraffic" => intermediate_rep.allow_public_traffic.push(<bool as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?),
                    "allowOut" => return std::result::Result::Err("Parsing a container in this style is not supported in SandboxNetworkConfig".to_string()),
                    "denyOut" => return std::result::Result::Err("Parsing a container in this style is not supported in SandboxNetworkConfig".to_string()),
                    "dnsServers" => return std::result::Result::Err("Parsing a container in this style is not supported in SandboxNetworkConfig".to_string()),
                    #[allow(clippy::redundant_clone)]
                    "maskRequestHost" => intermediate_rep.mask_request_host.push(<String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?),
                    _ => return std::result::Result::Err("Unexpected key while parsing SandboxNetworkConfig".to_string())
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(SandboxNetworkConfig {
            allow_public_traffic: intermediate_rep.allow_public_traffic.into_iter().next(),
            allow_out: intermediate_rep.allow_out.into_iter().next(),
            deny_out: intermediate_rep.deny_out.into_iter().next(),
            dns_servers: intermediate_rep.dns_servers.into_iter().next(),
            mask_request_host: intermediate_rep.mask_request_host.into_iter().next(),
        })
    }
}

// Methods for converting between header::IntoHeaderValue<SandboxNetworkConfig> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<SandboxNetworkConfig>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<SandboxNetworkConfig>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for SandboxNetworkConfig - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<SandboxNetworkConfig> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => {
                match <SandboxNetworkConfig as std::str::FromStr>::from_str(value) {
                    std::result::Result::Ok(value) => {
                        std::result::Result::Ok(header::IntoHeaderValue(value))
                    }
                    std::result::Result::Err(err) => std::result::Result::Err(format!(
                        r#"Unable to convert header value '{value}' into SandboxNetworkConfig - {err}"#
                    )),
                }
            }
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

/// Network configuration update for a running sandbox. Replaces the current egress rules with the provided configuration. Omitting a field clears it.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct SandboxNetworkUpdateConfig {
    /// List of allowed destinations for egress traffic. Each entry can be a CIDR block (e.g. \"8.8.8.8/32\"), a bare IP address (e.g. \"8.8.8.8\"), or a domain name (e.g. \"example.com\", \"*.example.com\"). Allowed entries always take precedence over denied entries. When allowOut contains a domain, see dnsServers for additional DNS access.
    #[serde(rename = "allowOut")]
    #[validate(custom(function = "check_xss_vec_string"))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub allow_out: Option<Vec<String>>,

    /// List of denied CIDR blocks or IP addresses for egress traffic. Domain names are not supported for deny rules.
    #[serde(rename = "denyOut")]
    #[validate(custom(function = "check_xss_vec_string"))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub deny_out: Option<Vec<String>>,

    /// Only applies when allowOut contains a domain. Omit to reset to UDP/TCP port 53 on the node-selected resolver (fallback 8.8.8.8). An explicit list instead allows all ports on the listed IPv4 addresses, subject to node restrictions. An empty list grants no additional access. This does not change the sandbox's /etc/resolv.conf.
    #[serde(rename = "dnsServers")]
    #[validate(length(max = 10), custom(function = "check_xss_vec_string"))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dns_servers: Option<Vec<String>>,

    /// Allow sandbox to access the internet. When set to false, it behaves the same as specifying denyOut to 0.0.0.0/0 in the network config.
    #[serde(rename = "allow_internet_access")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub allow_internet_access: Option<bool>,
}

impl SandboxNetworkUpdateConfig {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new() -> SandboxNetworkUpdateConfig {
        SandboxNetworkUpdateConfig {
            allow_out: None,
            deny_out: None,
            dns_servers: None,
            allow_internet_access: None,
        }
    }
}

/// Converts the SandboxNetworkUpdateConfig value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for SandboxNetworkUpdateConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> = vec![
            self.allow_out.as_ref().map(|allow_out| {
                [
                    "allowOut".to_string(),
                    allow_out
                        .iter()
                        .map(|x| x.to_string())
                        .collect::<Vec<_>>()
                        .join(","),
                ]
                .join(",")
            }),
            self.deny_out.as_ref().map(|deny_out| {
                [
                    "denyOut".to_string(),
                    deny_out
                        .iter()
                        .map(|x| x.to_string())
                        .collect::<Vec<_>>()
                        .join(","),
                ]
                .join(",")
            }),
            self.dns_servers.as_ref().map(|dns_servers| {
                [
                    "dnsServers".to_string(),
                    dns_servers
                        .iter()
                        .map(|x| x.to_string())
                        .collect::<Vec<_>>()
                        .join(","),
                ]
                .join(",")
            }),
            self.allow_internet_access
                .as_ref()
                .map(|allow_internet_access| {
                    [
                        "allow_internet_access".to_string(),
                        allow_internet_access.to_string(),
                    ]
                    .join(",")
                }),
        ];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a SandboxNetworkUpdateConfig value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for SandboxNetworkUpdateConfig {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {
            pub allow_out: Vec<Vec<String>>,
            pub deny_out: Vec<Vec<String>>,
            pub dns_servers: Vec<Vec<String>>,
            pub allow_internet_access: Vec<bool>,
        }

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing SandboxNetworkUpdateConfig".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    "allowOut" => return std::result::Result::Err("Parsing a container in this style is not supported in SandboxNetworkUpdateConfig".to_string()),
                    "denyOut" => return std::result::Result::Err("Parsing a container in this style is not supported in SandboxNetworkUpdateConfig".to_string()),
                    "dnsServers" => return std::result::Result::Err("Parsing a container in this style is not supported in SandboxNetworkUpdateConfig".to_string()),
                    #[allow(clippy::redundant_clone)]
                    "allow_internet_access" => intermediate_rep.allow_internet_access.push(<bool as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?),
                    _ => return std::result::Result::Err("Unexpected key while parsing SandboxNetworkUpdateConfig".to_string())
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(SandboxNetworkUpdateConfig {
            allow_out: intermediate_rep.allow_out.into_iter().next(),
            deny_out: intermediate_rep.deny_out.into_iter().next(),
            dns_servers: intermediate_rep.dns_servers.into_iter().next(),
            allow_internet_access: intermediate_rep.allow_internet_access.into_iter().next(),
        })
    }
}

// Methods for converting between header::IntoHeaderValue<SandboxNetworkUpdateConfig> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<SandboxNetworkUpdateConfig>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<SandboxNetworkUpdateConfig>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for SandboxNetworkUpdateConfig - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<SandboxNetworkUpdateConfig> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => {
                match <SandboxNetworkUpdateConfig as std::str::FromStr>::from_str(value) {
                    std::result::Result::Ok(value) => {
                        std::result::Result::Ok(header::IntoHeaderValue(value))
                    }
                    std::result::Result::Err(err) => std::result::Result::Err(format!(
                        r#"Unable to convert header value '{value}' into SandboxNetworkUpdateConfig - {err}"#
                    )),
                }
            }
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

/// Action taken when the sandbox times out.
/// Enumeration of values.
/// Since this enum's variants do not hold data, we can easily define them as `#[repr(C)]`
/// which helps with FFI.
#[allow(non_camel_case_types, clippy::large_enum_variant)]
#[repr(C)]
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, serde::Serialize, serde::Deserialize,
)]
#[cfg_attr(feature = "conversion", derive(frunk_enum_derive::LabelledGenericEnum))]
pub enum SandboxOnTimeout {
    #[serde(rename = "kill")]
    Kill,
    #[serde(rename = "pause")]
    Pause,
}

impl validator::Validate for SandboxOnTimeout {
    fn validate(&self) -> std::result::Result<(), validator::ValidationErrors> {
        std::result::Result::Ok(())
    }
}

impl std::fmt::Display for SandboxOnTimeout {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match *self {
            SandboxOnTimeout::Kill => write!(f, "kill"),
            SandboxOnTimeout::Pause => write!(f, "pause"),
        }
    }
}

impl std::str::FromStr for SandboxOnTimeout {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        match s {
            "kill" => std::result::Result::Ok(SandboxOnTimeout::Kill),
            "pause" => std::result::Result::Ok(SandboxOnTimeout::Pause),
            _ => std::result::Result::Err(format!(r#"Value not valid: {s}"#)),
        }
    }
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct SandboxPausedRetentionRequest {
    /// Seconds a paused sandbox may stay unused before it is deleted, from 1 hour to 100 years. The clock restarts every time the sandbox is paused. Null means the sandbox is never deleted automatically for being paused.
    #[serde(rename = "pausedRetentionSeconds")]
    #[validate(range(min = 3600u64, max = 3153600000u64))]
    pub paused_retention_seconds: Nullable<u64>,
}

impl SandboxPausedRetentionRequest {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new(paused_retention_seconds: Nullable<u64>) -> SandboxPausedRetentionRequest {
        SandboxPausedRetentionRequest {
            paused_retention_seconds,
        }
    }
}

/// Converts the SandboxPausedRetentionRequest value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for SandboxPausedRetentionRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> = vec![
            Some("pausedRetentionSeconds".to_string()),
            Some(
                self.paused_retention_seconds
                    .as_ref()
                    .map_or("null".to_string(), |x| x.to_string()),
            ),
        ];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a SandboxPausedRetentionRequest value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for SandboxPausedRetentionRequest {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {
            pub paused_retention_seconds: Vec<u64>,
        }

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing SandboxPausedRetentionRequest".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    "pausedRetentionSeconds" => return std::result::Result::Err("Parsing a nullable type in this style is not supported in SandboxPausedRetentionRequest".to_string()),
                    _ => return std::result::Result::Err("Unexpected key while parsing SandboxPausedRetentionRequest".to_string())
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(SandboxPausedRetentionRequest {
            paused_retention_seconds: std::result::Result::Err(
                "Nullable types not supported in SandboxPausedRetentionRequest".to_string(),
            )?,
        })
    }
}

// Methods for converting between header::IntoHeaderValue<SandboxPausedRetentionRequest> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<SandboxPausedRetentionRequest>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<SandboxPausedRetentionRequest>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for SandboxPausedRetentionRequest - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<SandboxPausedRetentionRequest> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => {
                match <SandboxPausedRetentionRequest as std::str::FromStr>::from_str(value) {
                    std::result::Result::Ok(value) => {
                        std::result::Result::Ok(header::IntoHeaderValue(value))
                    }
                    std::result::Result::Err(err) => std::result::Result::Err(format!(
                        r#"Unable to convert header value '{value}' into SandboxPausedRetentionRequest - {err}"#
                    )),
                }
            }
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

/// Seconds a paused sandbox may stay unused before it is deleted, from 1 hour to 100 years. The clock restarts every time the sandbox is paused. Null means the sandbox is never deleted automatically for being paused.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct SandboxPausedRetentionSeconds {}

impl SandboxPausedRetentionSeconds {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new() -> SandboxPausedRetentionSeconds {
        SandboxPausedRetentionSeconds {}
    }
}

/// Converts the SandboxPausedRetentionSeconds value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for SandboxPausedRetentionSeconds {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> = vec![];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a SandboxPausedRetentionSeconds value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for SandboxPausedRetentionSeconds {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {}

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing SandboxPausedRetentionSeconds".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    _ => {
                        return std::result::Result::Err(
                            "Unexpected key while parsing SandboxPausedRetentionSeconds"
                                .to_string(),
                        );
                    }
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(SandboxPausedRetentionSeconds {})
    }
}

// Methods for converting between header::IntoHeaderValue<SandboxPausedRetentionSeconds> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<SandboxPausedRetentionSeconds>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<SandboxPausedRetentionSeconds>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for SandboxPausedRetentionSeconds - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<SandboxPausedRetentionSeconds> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => {
                match <SandboxPausedRetentionSeconds as std::str::FromStr>::from_str(value) {
                    std::result::Result::Ok(value) => {
                        std::result::Result::Ok(header::IntoHeaderValue(value))
                    }
                    std::result::Result::Err(err) => std::result::Result::Err(format!(
                        r#"Unable to convert header value '{value}' into SandboxPausedRetentionSeconds - {err}"#
                    )),
                }
            }
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct SandboxRefreshRequest {
    /// Duration for which the sandbox should be kept alive in seconds
    #[serde(rename = "duration")]
    #[validate(range(min = 0u16, max = 3600u16))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub duration: Option<u16>,
}

impl SandboxRefreshRequest {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new() -> SandboxRefreshRequest {
        SandboxRefreshRequest { duration: None }
    }
}

/// Converts the SandboxRefreshRequest value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for SandboxRefreshRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> = vec![
            self.duration
                .as_ref()
                .map(|duration| ["duration".to_string(), duration.to_string()].join(",")),
        ];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a SandboxRefreshRequest value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for SandboxRefreshRequest {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {
            pub duration: Vec<u16>,
        }

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing SandboxRefreshRequest".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    #[allow(clippy::redundant_clone)]
                    "duration" => intermediate_rep.duration.push(
                        <u16 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    _ => {
                        return std::result::Result::Err(
                            "Unexpected key while parsing SandboxRefreshRequest".to_string(),
                        );
                    }
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(SandboxRefreshRequest {
            duration: intermediate_rep.duration.into_iter().next(),
        })
    }
}

// Methods for converting between header::IntoHeaderValue<SandboxRefreshRequest> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<SandboxRefreshRequest>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<SandboxRefreshRequest>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for SandboxRefreshRequest - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<SandboxRefreshRequest> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => {
                match <SandboxRefreshRequest as std::str::FromStr>::from_str(value) {
                    std::result::Result::Ok(value) => {
                        std::result::Result::Ok(header::IntoHeaderValue(value))
                    }
                    std::result::Result::Err(err) => std::result::Result::Err(format!(
                        r#"Unable to convert header value '{value}' into SandboxRefreshRequest - {err}"#
                    )),
                }
            }
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct SandboxSnapshotRequest {
    #[serde(rename = "snapshotType")]
    #[validate(nested)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub snapshot_type: Option<models::SnapshotType>,

    /// Optional name for the snapshot template. If a snapshot template with this name already exists, a new build will be assigned to the existing template instead of creating a new one.
    #[serde(rename = "name")]
    #[validate(custom(function = "check_xss_string"))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
}

impl SandboxSnapshotRequest {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new() -> SandboxSnapshotRequest {
        SandboxSnapshotRequest {
            snapshot_type: None,
            name: None,
        }
    }
}

/// Converts the SandboxSnapshotRequest value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for SandboxSnapshotRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> = vec![
            // Skipping snapshotType in query parameter serialization
            self.name
                .as_ref()
                .map(|name| ["name".to_string(), name.to_string()].join(",")),
        ];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a SandboxSnapshotRequest value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for SandboxSnapshotRequest {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {
            pub snapshot_type: Vec<models::SnapshotType>,
            pub name: Vec<String>,
        }

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing SandboxSnapshotRequest".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    #[allow(clippy::redundant_clone)]
                    "snapshotType" => intermediate_rep.snapshot_type.push(
                        <models::SnapshotType as std::str::FromStr>::from_str(val)
                            .map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "name" => intermediate_rep.name.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    _ => {
                        return std::result::Result::Err(
                            "Unexpected key while parsing SandboxSnapshotRequest".to_string(),
                        );
                    }
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(SandboxSnapshotRequest {
            snapshot_type: intermediate_rep.snapshot_type.into_iter().next(),
            name: intermediate_rep.name.into_iter().next(),
        })
    }
}

// Methods for converting between header::IntoHeaderValue<SandboxSnapshotRequest> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<SandboxSnapshotRequest>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<SandboxSnapshotRequest>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for SandboxSnapshotRequest - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<SandboxSnapshotRequest> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => {
                match <SandboxSnapshotRequest as std::str::FromStr>::from_str(value) {
                    std::result::Result::Ok(value) => {
                        std::result::Result::Ok(header::IntoHeaderValue(value))
                    }
                    std::result::Result::Err(err) => std::result::Result::Err(format!(
                        r#"Unable to convert header value '{value}' into SandboxSnapshotRequest - {err}"#
                    )),
                }
            }
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

/// State of the sandbox
/// Enumeration of values.
/// Since this enum's variants do not hold data, we can easily define them as `#[repr(C)]`
/// which helps with FFI.
#[allow(non_camel_case_types, clippy::large_enum_variant)]
#[repr(C)]
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, serde::Serialize, serde::Deserialize,
)]
#[cfg_attr(feature = "conversion", derive(frunk_enum_derive::LabelledGenericEnum))]
pub enum SandboxState {
    #[serde(rename = "running")]
    Running,
    #[serde(rename = "paused")]
    Paused,
}

impl validator::Validate for SandboxState {
    fn validate(&self) -> std::result::Result<(), validator::ValidationErrors> {
        std::result::Result::Ok(())
    }
}

impl std::fmt::Display for SandboxState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match *self {
            SandboxState::Running => write!(f, "running"),
            SandboxState::Paused => write!(f, "paused"),
        }
    }
}

impl std::str::FromStr for SandboxState {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        match s {
            "running" => std::result::Result::Ok(SandboxState::Running),
            "paused" => std::result::Result::Ok(SandboxState::Paused),
            _ => std::result::Result::Err(format!(r#"Value not valid: {s}"#)),
        }
    }
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct SandboxTimeoutRequest {
    /// Timeout in seconds from the current time after which the sandbox should expire
    #[serde(rename = "timeout")]
    #[validate(range(min = 0u32))]
    pub timeout: u32,
}

impl SandboxTimeoutRequest {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new(timeout: u32) -> SandboxTimeoutRequest {
        SandboxTimeoutRequest { timeout }
    }
}

/// Converts the SandboxTimeoutRequest value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for SandboxTimeoutRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> =
            vec![Some("timeout".to_string()), Some(self.timeout.to_string())];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a SandboxTimeoutRequest value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for SandboxTimeoutRequest {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {
            pub timeout: Vec<u32>,
        }

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing SandboxTimeoutRequest".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    #[allow(clippy::redundant_clone)]
                    "timeout" => intermediate_rep.timeout.push(
                        <u32 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    _ => {
                        return std::result::Result::Err(
                            "Unexpected key while parsing SandboxTimeoutRequest".to_string(),
                        );
                    }
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(SandboxTimeoutRequest {
            timeout: intermediate_rep
                .timeout
                .into_iter()
                .next()
                .ok_or_else(|| "timeout missing in SandboxTimeoutRequest".to_string())?,
        })
    }
}

// Methods for converting between header::IntoHeaderValue<SandboxTimeoutRequest> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<SandboxTimeoutRequest>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<SandboxTimeoutRequest>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for SandboxTimeoutRequest - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<SandboxTimeoutRequest> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => {
                match <SandboxTimeoutRequest as std::str::FromStr>::from_str(value) {
                    std::result::Result::Ok(value) => {
                        std::result::Result::Ok(header::IntoHeaderValue(value))
                    }
                    std::result::Result::Err(err) => std::result::Result::Err(format!(
                        r#"Unable to convert header value '{value}' into SandboxTimeoutRequest - {err}"#
                    )),
                }
            }
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct SandboxVolumeMount {
    /// Name of the volume
    #[serde(rename = "name")]
    #[validate(custom(function = "check_xss_string"))]
    pub name: String,

    /// Path of the volume
    #[serde(rename = "path")]
    #[validate(custom(function = "check_xss_string"))]
    pub path: String,
}

impl SandboxVolumeMount {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new(name: String, path: String) -> SandboxVolumeMount {
        SandboxVolumeMount { name, path }
    }
}

/// Converts the SandboxVolumeMount value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for SandboxVolumeMount {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> = vec![
            Some("name".to_string()),
            Some(self.name.to_string()),
            Some("path".to_string()),
            Some(self.path.to_string()),
        ];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a SandboxVolumeMount value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for SandboxVolumeMount {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {
            pub name: Vec<String>,
            pub path: Vec<String>,
        }

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing SandboxVolumeMount".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    #[allow(clippy::redundant_clone)]
                    "name" => intermediate_rep.name.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "path" => intermediate_rep.path.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    _ => {
                        return std::result::Result::Err(
                            "Unexpected key while parsing SandboxVolumeMount".to_string(),
                        );
                    }
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(SandboxVolumeMount {
            name: intermediate_rep
                .name
                .into_iter()
                .next()
                .ok_or_else(|| "name missing in SandboxVolumeMount".to_string())?,
            path: intermediate_rep
                .path
                .into_iter()
                .next()
                .ok_or_else(|| "path missing in SandboxVolumeMount".to_string())?,
        })
    }
}

// Methods for converting between header::IntoHeaderValue<SandboxVolumeMount> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<SandboxVolumeMount>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<SandboxVolumeMount>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for SandboxVolumeMount - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<SandboxVolumeMount> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => {
                match <SandboxVolumeMount as std::str::FromStr>::from_str(value) {
                    std::result::Result::Ok(value) => {
                        std::result::Result::Ok(header::IntoHeaderValue(value))
                    }
                    std::result::Result::Err(err) => std::result::Result::Err(format!(
                        r#"Unable to convert header value '{value}' into SandboxVolumeMount - {err}"#
                    )),
                }
            }
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct SandboxesWithMetrics {
    #[serde(rename = "sandboxes")]
    #[validate(custom(function = "check_xss_map_nested"))]
    pub sandboxes: std::collections::HashMap<String, models::SandboxMetric>,
}

impl SandboxesWithMetrics {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new(
        sandboxes: std::collections::HashMap<String, models::SandboxMetric>,
    ) -> SandboxesWithMetrics {
        SandboxesWithMetrics { sandboxes }
    }
}

/// Converts the SandboxesWithMetrics value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for SandboxesWithMetrics {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> = vec![
            // Skipping sandboxes in query parameter serialization
            // Skipping sandboxes in query parameter serialization

        ];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a SandboxesWithMetrics value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for SandboxesWithMetrics {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {
            pub sandboxes: Vec<std::collections::HashMap<String, models::SandboxMetric>>,
        }

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing SandboxesWithMetrics".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    "sandboxes" => return std::result::Result::Err("Parsing a container in this style is not supported in SandboxesWithMetrics".to_string()),
                    _ => return std::result::Result::Err("Unexpected key while parsing SandboxesWithMetrics".to_string())
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(SandboxesWithMetrics {
            sandboxes: intermediate_rep
                .sandboxes
                .into_iter()
                .next()
                .ok_or_else(|| "sandboxes missing in SandboxesWithMetrics".to_string())?,
        })
    }
}

// Methods for converting between header::IntoHeaderValue<SandboxesWithMetrics> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<SandboxesWithMetrics>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<SandboxesWithMetrics>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for SandboxesWithMetrics - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<SandboxesWithMetrics> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => {
                match <SandboxesWithMetrics as std::str::FromStr>::from_str(value) {
                    std::result::Result::Ok(value) => {
                        std::result::Result::Ok(header::IntoHeaderValue(value))
                    }
                    std::result::Result::Err(err) => std::result::Result::Err(format!(
                        r#"Unable to convert header value '{value}' into SandboxesWithMetrics - {err}"#
                    )),
                }
            }
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct SnapshotInfo {
    /// The actual snapshot ID (stable identifier). Always contains the raw snapshot UUID, never an alias.
    #[serde(rename = "snapshotID")]
    #[validate(custom(function = "check_xss_string"))]
    pub snapshot_id: String,

    /// User-provided aliases for the snapshot. Empty if no alias was assigned during snapshot creation.
    #[serde(rename = "names")]
    #[validate(custom(function = "check_xss_vec_string"))]
    pub names: Vec<String>,

    /// Time when the snapshot was created
    #[serde(rename = "createdAt")]
    pub created_at: chrono::DateTime<chrono::Utc>,

    /// Time when the snapshot was last updated
    #[serde(rename = "updatedAt")]
    pub updated_at: chrono::DateTime<chrono::Utc>,

    #[serde(rename = "snapshotType")]
    #[validate(nested)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub snapshot_type: Option<models::SnapshotType>,
}

impl SnapshotInfo {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new(
        snapshot_id: String,
        names: Vec<String>,
        created_at: chrono::DateTime<chrono::Utc>,
        updated_at: chrono::DateTime<chrono::Utc>,
    ) -> SnapshotInfo {
        SnapshotInfo {
            snapshot_id,
            names,
            created_at,
            updated_at,
            snapshot_type: None,
        }
    }
}

/// Converts the SnapshotInfo value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for SnapshotInfo {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> = vec![
            Some("snapshotID".to_string()),
            Some(self.snapshot_id.to_string()),
            Some("names".to_string()),
            Some(
                self.names
                    .iter()
                    .map(|x| x.to_string())
                    .collect::<Vec<_>>()
                    .join(","),
            ),
            // Skipping createdAt in query parameter serialization

            // Skipping updatedAt in query parameter serialization

            // Skipping snapshotType in query parameter serialization
        ];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a SnapshotInfo value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for SnapshotInfo {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {
            pub snapshot_id: Vec<String>,
            pub names: Vec<Vec<String>>,
            pub created_at: Vec<chrono::DateTime<chrono::Utc>>,
            pub updated_at: Vec<chrono::DateTime<chrono::Utc>>,
            pub snapshot_type: Vec<models::SnapshotType>,
        }

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing SnapshotInfo".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    #[allow(clippy::redundant_clone)]
                    "snapshotID" => intermediate_rep.snapshot_id.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    "names" => {
                        return std::result::Result::Err(
                            "Parsing a container in this style is not supported in SnapshotInfo"
                                .to_string(),
                        );
                    }
                    #[allow(clippy::redundant_clone)]
                    "createdAt" => intermediate_rep.created_at.push(
                        <chrono::DateTime<chrono::Utc> as std::str::FromStr>::from_str(val)
                            .map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "updatedAt" => intermediate_rep.updated_at.push(
                        <chrono::DateTime<chrono::Utc> as std::str::FromStr>::from_str(val)
                            .map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "snapshotType" => intermediate_rep.snapshot_type.push(
                        <models::SnapshotType as std::str::FromStr>::from_str(val)
                            .map_err(|x| x.to_string())?,
                    ),
                    _ => {
                        return std::result::Result::Err(
                            "Unexpected key while parsing SnapshotInfo".to_string(),
                        );
                    }
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(SnapshotInfo {
            snapshot_id: intermediate_rep
                .snapshot_id
                .into_iter()
                .next()
                .ok_or_else(|| "snapshotID missing in SnapshotInfo".to_string())?,
            names: intermediate_rep
                .names
                .into_iter()
                .next()
                .ok_or_else(|| "names missing in SnapshotInfo".to_string())?,
            created_at: intermediate_rep
                .created_at
                .into_iter()
                .next()
                .ok_or_else(|| "createdAt missing in SnapshotInfo".to_string())?,
            updated_at: intermediate_rep
                .updated_at
                .into_iter()
                .next()
                .ok_or_else(|| "updatedAt missing in SnapshotInfo".to_string())?,
            snapshot_type: intermediate_rep.snapshot_type.into_iter().next(),
        })
    }
}

// Methods for converting between header::IntoHeaderValue<SnapshotInfo> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<SnapshotInfo>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<SnapshotInfo>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for SnapshotInfo - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<SnapshotInfo> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => {
                match <SnapshotInfo as std::str::FromStr>::from_str(value) {
                    std::result::Result::Ok(value) => {
                        std::result::Result::Ok(header::IntoHeaderValue(value))
                    }
                    std::result::Result::Err(err) => std::result::Result::Err(format!(
                        r#"Unable to convert header value '{value}' into SnapshotInfo - {err}"#
                    )),
                }
            }
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

/// Storage availability of a reusable snapshot. Local snapshots are retained only by the publishing owner process and must be promoted before starting a sandbox; distributed snapshots are published to the primary repository.
/// Enumeration of values.
/// Since this enum's variants do not hold data, we can easily define them as `#[repr(C)]`
/// which helps with FFI.
#[allow(non_camel_case_types, clippy::large_enum_variant)]
#[repr(C)]
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, serde::Serialize, serde::Deserialize,
)]
#[cfg_attr(feature = "conversion", derive(frunk_enum_derive::LabelledGenericEnum))]
pub enum SnapshotType {
    #[serde(rename = "local")]
    Local,
    #[serde(rename = "distributed")]
    Distributed,
}

impl validator::Validate for SnapshotType {
    fn validate(&self) -> std::result::Result<(), validator::ValidationErrors> {
        std::result::Result::Ok(())
    }
}

impl std::fmt::Display for SnapshotType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match *self {
            SnapshotType::Local => write!(f, "local"),
            SnapshotType::Distributed => write!(f, "distributed"),
        }
    }
}

impl std::str::FromStr for SnapshotType {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        match s {
            "local" => std::result::Result::Ok(SnapshotType::Local),
            "distributed" => std::result::Result::Ok(SnapshotType::Distributed),
            _ => std::result::Result::Err(format!(r#"Value not valid: {s}"#)),
        }
    }
}

/// AgentENV extension. A team that owns sandboxes and catalog resources.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct Team {
    /// ID of the team
    #[serde(rename = "teamID")]
    #[validate(custom(function = "check_xss_string"))]
    pub team_id: String,

    /// Immutable namespace of the team's template names (`slug/alias`)
    #[serde(rename = "slug")]
    #[validate(custom(function = "check_xss_string"))]
    pub slug: String,

    /// Display name of the team
    #[serde(rename = "name")]
    #[validate(custom(function = "check_xss_string"))]
    pub name: String,

    /// Whether the team's API keys have the admin key's rights
    #[serde(rename = "isAdmin")]
    pub is_admin: bool,

    /// Whether requests with the team's API keys are rejected
    #[serde(rename = "isBanned")]
    pub is_banned: bool,

    /// Reason recorded when the team was banned
    #[serde(rename = "blockedReason")]
    #[validate(custom(function = "check_xss_string"))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub blocked_reason: Option<String>,

    /// Time when the team was created
    #[serde(rename = "createdAt")]
    pub created_at: chrono::DateTime<chrono::Utc>,
}

impl Team {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new(
        team_id: String,
        slug: String,
        name: String,
        is_admin: bool,
        is_banned: bool,
        created_at: chrono::DateTime<chrono::Utc>,
    ) -> Team {
        Team {
            team_id,
            slug,
            name,
            is_admin,
            is_banned,
            blocked_reason: None,
            created_at,
        }
    }
}

/// Converts the Team value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for Team {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> = vec![
            Some("teamID".to_string()),
            Some(self.team_id.to_string()),
            Some("slug".to_string()),
            Some(self.slug.to_string()),
            Some("name".to_string()),
            Some(self.name.to_string()),
            Some("isAdmin".to_string()),
            Some(self.is_admin.to_string()),
            Some("isBanned".to_string()),
            Some(self.is_banned.to_string()),
            self.blocked_reason.as_ref().map(|blocked_reason| {
                ["blockedReason".to_string(), blocked_reason.to_string()].join(",")
            }),
            // Skipping createdAt in query parameter serialization
        ];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a Team value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for Team {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {
            pub team_id: Vec<String>,
            pub slug: Vec<String>,
            pub name: Vec<String>,
            pub is_admin: Vec<bool>,
            pub is_banned: Vec<bool>,
            pub blocked_reason: Vec<String>,
            pub created_at: Vec<chrono::DateTime<chrono::Utc>>,
        }

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing Team".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    #[allow(clippy::redundant_clone)]
                    "teamID" => intermediate_rep.team_id.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "slug" => intermediate_rep.slug.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "name" => intermediate_rep.name.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "isAdmin" => intermediate_rep.is_admin.push(
                        <bool as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "isBanned" => intermediate_rep.is_banned.push(
                        <bool as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "blockedReason" => intermediate_rep.blocked_reason.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "createdAt" => intermediate_rep.created_at.push(
                        <chrono::DateTime<chrono::Utc> as std::str::FromStr>::from_str(val)
                            .map_err(|x| x.to_string())?,
                    ),
                    _ => {
                        return std::result::Result::Err(
                            "Unexpected key while parsing Team".to_string(),
                        );
                    }
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(Team {
            team_id: intermediate_rep
                .team_id
                .into_iter()
                .next()
                .ok_or_else(|| "teamID missing in Team".to_string())?,
            slug: intermediate_rep
                .slug
                .into_iter()
                .next()
                .ok_or_else(|| "slug missing in Team".to_string())?,
            name: intermediate_rep
                .name
                .into_iter()
                .next()
                .ok_or_else(|| "name missing in Team".to_string())?,
            is_admin: intermediate_rep
                .is_admin
                .into_iter()
                .next()
                .ok_or_else(|| "isAdmin missing in Team".to_string())?,
            is_banned: intermediate_rep
                .is_banned
                .into_iter()
                .next()
                .ok_or_else(|| "isBanned missing in Team".to_string())?,
            blocked_reason: intermediate_rep.blocked_reason.into_iter().next(),
            created_at: intermediate_rep
                .created_at
                .into_iter()
                .next()
                .ok_or_else(|| "createdAt missing in Team".to_string())?,
        })
    }
}

// Methods for converting between header::IntoHeaderValue<Team> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<Team>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<Team>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for Team - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<Team> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => match <Team as std::str::FromStr>::from_str(value) {
                std::result::Result::Ok(value) => {
                    std::result::Result::Ok(header::IntoHeaderValue(value))
                }
                std::result::Result::Err(err) => std::result::Result::Err(format!(
                    r#"Unable to convert header value '{value}' into Team - {err}"#
                )),
            },
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct TeamApiKey {
    /// Identifier of the API key
    #[serde(rename = "id")]
    pub id: uuid::Uuid,

    /// Name of the API key
    #[serde(rename = "name")]
    #[validate(custom(function = "check_xss_string"))]
    pub name: String,

    #[serde(rename = "mask")]
    #[validate(nested)]
    pub mask: models::IdentifierMaskingDetails,

    /// Timestamp of API key creation
    #[serde(rename = "createdAt")]
    pub created_at: chrono::DateTime<chrono::Utc>,

    #[serde(rename = "createdBy")]
    #[validate(nested)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub created_by: Option<models::TeamUser>,

    /// Last time this API key was used
    #[serde(rename = "lastUsed")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_used: Option<chrono::DateTime<chrono::Utc>>,
}

impl TeamApiKey {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new(
        id: uuid::Uuid,
        name: String,
        mask: models::IdentifierMaskingDetails,
        created_at: chrono::DateTime<chrono::Utc>,
    ) -> TeamApiKey {
        TeamApiKey {
            id,
            name,
            mask,
            created_at,
            created_by: None,
            last_used: None,
        }
    }
}

/// Converts the TeamApiKey value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for TeamApiKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> = vec![
            // Skipping id in query parameter serialization
            Some("name".to_string()),
            Some(self.name.to_string()),
            // Skipping mask in query parameter serialization

            // Skipping createdAt in query parameter serialization

            // Skipping createdBy in query parameter serialization

            // Skipping lastUsed in query parameter serialization
        ];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a TeamApiKey value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for TeamApiKey {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {
            pub id: Vec<uuid::Uuid>,
            pub name: Vec<String>,
            pub mask: Vec<models::IdentifierMaskingDetails>,
            pub created_at: Vec<chrono::DateTime<chrono::Utc>>,
            pub created_by: Vec<models::TeamUser>,
            pub last_used: Vec<chrono::DateTime<chrono::Utc>>,
        }

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing TeamApiKey".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    #[allow(clippy::redundant_clone)]
                    "id" => intermediate_rep.id.push(
                        <uuid::Uuid as std::str::FromStr>::from_str(val)
                            .map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "name" => intermediate_rep.name.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "mask" => intermediate_rep.mask.push(
                        <models::IdentifierMaskingDetails as std::str::FromStr>::from_str(val)
                            .map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "createdAt" => intermediate_rep.created_at.push(
                        <chrono::DateTime<chrono::Utc> as std::str::FromStr>::from_str(val)
                            .map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "createdBy" => intermediate_rep.created_by.push(
                        <models::TeamUser as std::str::FromStr>::from_str(val)
                            .map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "lastUsed" => intermediate_rep.last_used.push(
                        <chrono::DateTime<chrono::Utc> as std::str::FromStr>::from_str(val)
                            .map_err(|x| x.to_string())?,
                    ),
                    _ => {
                        return std::result::Result::Err(
                            "Unexpected key while parsing TeamApiKey".to_string(),
                        );
                    }
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(TeamApiKey {
            id: intermediate_rep
                .id
                .into_iter()
                .next()
                .ok_or_else(|| "id missing in TeamApiKey".to_string())?,
            name: intermediate_rep
                .name
                .into_iter()
                .next()
                .ok_or_else(|| "name missing in TeamApiKey".to_string())?,
            mask: intermediate_rep
                .mask
                .into_iter()
                .next()
                .ok_or_else(|| "mask missing in TeamApiKey".to_string())?,
            created_at: intermediate_rep
                .created_at
                .into_iter()
                .next()
                .ok_or_else(|| "createdAt missing in TeamApiKey".to_string())?,
            created_by: intermediate_rep.created_by.into_iter().next(),
            last_used: intermediate_rep.last_used.into_iter().next(),
        })
    }
}

// Methods for converting between header::IntoHeaderValue<TeamApiKey> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<TeamApiKey>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<TeamApiKey>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for TeamApiKey - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<TeamApiKey> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => {
                match <TeamApiKey as std::str::FromStr>::from_str(value) {
                    std::result::Result::Ok(value) => {
                        std::result::Result::Ok(header::IntoHeaderValue(value))
                    }
                    std::result::Result::Err(err) => std::result::Result::Err(format!(
                        r#"Unable to convert header value '{value}' into TeamApiKey - {err}"#
                    )),
                }
            }
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

/// The team's effective resource limits
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct TeamLimits {
    /// Maximum sandbox lifetime, in hours
    #[serde(rename = "maxLengthHours")]
    pub max_length_hours: i64,

    /// Maximum number of sandboxes running at once
    #[serde(rename = "concurrentSandboxes")]
    pub concurrent_sandboxes: i64,

    /// Maximum number of template builds running at once
    #[serde(rename = "concurrentTemplateBuilds")]
    pub concurrent_template_builds: i64,

    /// Maximum vCPUs per sandbox
    #[serde(rename = "maxVcpu")]
    pub max_vcpu: i64,

    /// Maximum memory per sandbox, in MiB
    #[serde(rename = "maxRamMb")]
    pub max_ram_mb: i64,

    /// Disk size per sandbox, in MiB
    #[serde(rename = "diskMb")]
    pub disk_mb: i64,

    /// Number of days sandbox events are kept
    #[serde(rename = "eventsTtlDays")]
    pub events_ttl_days: i64,

    /// Free disk space a template build gets when it requests none, in MiB
    #[serde(rename = "defaultFreeDiskSizeMb")]
    pub default_free_disk_size_mb: i64,

    /// Maximum free disk space a template build may request, in MiB
    #[serde(rename = "maxFreeDiskSizeMb")]
    pub max_free_disk_size_mb: i64,

    /// Requests per second the team may make to list endpoints
    #[serde(rename = "apiTeamRpsList")]
    pub api_team_rps_list: i64,

    /// Requests per second the team may make to delete endpoints
    #[serde(rename = "apiTeamRpsDelete")]
    pub api_team_rps_delete: i64,

    /// Maximum number of secrets the team may store
    #[serde(rename = "maxSecrets")]
    pub max_secrets: i64,
}

impl TeamLimits {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new(
        max_length_hours: i64,
        concurrent_sandboxes: i64,
        concurrent_template_builds: i64,
        max_vcpu: i64,
        max_ram_mb: i64,
        disk_mb: i64,
        events_ttl_days: i64,
        default_free_disk_size_mb: i64,
        max_free_disk_size_mb: i64,
        api_team_rps_list: i64,
        api_team_rps_delete: i64,
        max_secrets: i64,
    ) -> TeamLimits {
        TeamLimits {
            max_length_hours,
            concurrent_sandboxes,
            concurrent_template_builds,
            max_vcpu,
            max_ram_mb,
            disk_mb,
            events_ttl_days,
            default_free_disk_size_mb,
            max_free_disk_size_mb,
            api_team_rps_list,
            api_team_rps_delete,
            max_secrets,
        }
    }
}

/// Converts the TeamLimits value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for TeamLimits {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> = vec![
            Some("maxLengthHours".to_string()),
            Some(self.max_length_hours.to_string()),
            Some("concurrentSandboxes".to_string()),
            Some(self.concurrent_sandboxes.to_string()),
            Some("concurrentTemplateBuilds".to_string()),
            Some(self.concurrent_template_builds.to_string()),
            Some("maxVcpu".to_string()),
            Some(self.max_vcpu.to_string()),
            Some("maxRamMb".to_string()),
            Some(self.max_ram_mb.to_string()),
            Some("diskMb".to_string()),
            Some(self.disk_mb.to_string()),
            Some("eventsTtlDays".to_string()),
            Some(self.events_ttl_days.to_string()),
            Some("defaultFreeDiskSizeMb".to_string()),
            Some(self.default_free_disk_size_mb.to_string()),
            Some("maxFreeDiskSizeMb".to_string()),
            Some(self.max_free_disk_size_mb.to_string()),
            Some("apiTeamRpsList".to_string()),
            Some(self.api_team_rps_list.to_string()),
            Some("apiTeamRpsDelete".to_string()),
            Some(self.api_team_rps_delete.to_string()),
            Some("maxSecrets".to_string()),
            Some(self.max_secrets.to_string()),
        ];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a TeamLimits value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for TeamLimits {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {
            pub max_length_hours: Vec<i64>,
            pub concurrent_sandboxes: Vec<i64>,
            pub concurrent_template_builds: Vec<i64>,
            pub max_vcpu: Vec<i64>,
            pub max_ram_mb: Vec<i64>,
            pub disk_mb: Vec<i64>,
            pub events_ttl_days: Vec<i64>,
            pub default_free_disk_size_mb: Vec<i64>,
            pub max_free_disk_size_mb: Vec<i64>,
            pub api_team_rps_list: Vec<i64>,
            pub api_team_rps_delete: Vec<i64>,
            pub max_secrets: Vec<i64>,
        }

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing TeamLimits".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    #[allow(clippy::redundant_clone)]
                    "maxLengthHours" => intermediate_rep.max_length_hours.push(
                        <i64 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "concurrentSandboxes" => intermediate_rep.concurrent_sandboxes.push(
                        <i64 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "concurrentTemplateBuilds" => intermediate_rep.concurrent_template_builds.push(
                        <i64 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "maxVcpu" => intermediate_rep.max_vcpu.push(
                        <i64 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "maxRamMb" => intermediate_rep.max_ram_mb.push(
                        <i64 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "diskMb" => intermediate_rep.disk_mb.push(
                        <i64 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "eventsTtlDays" => intermediate_rep.events_ttl_days.push(
                        <i64 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "defaultFreeDiskSizeMb" => intermediate_rep.default_free_disk_size_mb.push(
                        <i64 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "maxFreeDiskSizeMb" => intermediate_rep.max_free_disk_size_mb.push(
                        <i64 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "apiTeamRpsList" => intermediate_rep.api_team_rps_list.push(
                        <i64 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "apiTeamRpsDelete" => intermediate_rep.api_team_rps_delete.push(
                        <i64 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "maxSecrets" => intermediate_rep.max_secrets.push(
                        <i64 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    _ => {
                        return std::result::Result::Err(
                            "Unexpected key while parsing TeamLimits".to_string(),
                        );
                    }
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(TeamLimits {
            max_length_hours: intermediate_rep
                .max_length_hours
                .into_iter()
                .next()
                .ok_or_else(|| "maxLengthHours missing in TeamLimits".to_string())?,
            concurrent_sandboxes: intermediate_rep
                .concurrent_sandboxes
                .into_iter()
                .next()
                .ok_or_else(|| "concurrentSandboxes missing in TeamLimits".to_string())?,
            concurrent_template_builds: intermediate_rep
                .concurrent_template_builds
                .into_iter()
                .next()
                .ok_or_else(|| "concurrentTemplateBuilds missing in TeamLimits".to_string())?,
            max_vcpu: intermediate_rep
                .max_vcpu
                .into_iter()
                .next()
                .ok_or_else(|| "maxVcpu missing in TeamLimits".to_string())?,
            max_ram_mb: intermediate_rep
                .max_ram_mb
                .into_iter()
                .next()
                .ok_or_else(|| "maxRamMb missing in TeamLimits".to_string())?,
            disk_mb: intermediate_rep
                .disk_mb
                .into_iter()
                .next()
                .ok_or_else(|| "diskMb missing in TeamLimits".to_string())?,
            events_ttl_days: intermediate_rep
                .events_ttl_days
                .into_iter()
                .next()
                .ok_or_else(|| "eventsTtlDays missing in TeamLimits".to_string())?,
            default_free_disk_size_mb: intermediate_rep
                .default_free_disk_size_mb
                .into_iter()
                .next()
                .ok_or_else(|| "defaultFreeDiskSizeMb missing in TeamLimits".to_string())?,
            max_free_disk_size_mb: intermediate_rep
                .max_free_disk_size_mb
                .into_iter()
                .next()
                .ok_or_else(|| "maxFreeDiskSizeMb missing in TeamLimits".to_string())?,
            api_team_rps_list: intermediate_rep
                .api_team_rps_list
                .into_iter()
                .next()
                .ok_or_else(|| "apiTeamRpsList missing in TeamLimits".to_string())?,
            api_team_rps_delete: intermediate_rep
                .api_team_rps_delete
                .into_iter()
                .next()
                .ok_or_else(|| "apiTeamRpsDelete missing in TeamLimits".to_string())?,
            max_secrets: intermediate_rep
                .max_secrets
                .into_iter()
                .next()
                .ok_or_else(|| "maxSecrets missing in TeamLimits".to_string())?,
        })
    }
}

// Methods for converting between header::IntoHeaderValue<TeamLimits> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<TeamLimits>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<TeamLimits>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for TeamLimits - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<TeamLimits> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => {
                match <TeamLimits as std::str::FromStr>::from_str(value) {
                    std::result::Result::Ok(value) => {
                        std::result::Result::Ok(header::IntoHeaderValue(value))
                    }
                    std::result::Result::Err(err) => std::result::Result::Err(format!(
                        r#"Unable to convert header value '{value}' into TeamLimits - {err}"#
                    )),
                }
            }
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct TeamLimitsResponse {
    #[serde(rename = "limits")]
    #[validate(nested)]
    pub limits: models::TeamLimits,
}

impl TeamLimitsResponse {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new(limits: models::TeamLimits) -> TeamLimitsResponse {
        TeamLimitsResponse { limits }
    }
}

/// Converts the TeamLimitsResponse value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for TeamLimitsResponse {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> = vec![
            // Skipping limits in query parameter serialization

        ];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a TeamLimitsResponse value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for TeamLimitsResponse {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {
            pub limits: Vec<models::TeamLimits>,
        }

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing TeamLimitsResponse".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    #[allow(clippy::redundant_clone)]
                    "limits" => intermediate_rep.limits.push(
                        <models::TeamLimits as std::str::FromStr>::from_str(val)
                            .map_err(|x| x.to_string())?,
                    ),
                    _ => {
                        return std::result::Result::Err(
                            "Unexpected key while parsing TeamLimitsResponse".to_string(),
                        );
                    }
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(TeamLimitsResponse {
            limits: intermediate_rep
                .limits
                .into_iter()
                .next()
                .ok_or_else(|| "limits missing in TeamLimitsResponse".to_string())?,
        })
    }
}

// Methods for converting between header::IntoHeaderValue<TeamLimitsResponse> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<TeamLimitsResponse>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<TeamLimitsResponse>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for TeamLimitsResponse - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<TeamLimitsResponse> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => {
                match <TeamLimitsResponse as std::str::FromStr>::from_str(value) {
                    std::result::Result::Ok(value) => {
                        std::result::Result::Ok(header::IntoHeaderValue(value))
                    }
                    std::result::Result::Err(err) => std::result::Result::Err(format!(
                        r#"Unable to convert header value '{value}' into TeamLimitsResponse - {err}"#
                    )),
                }
            }
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct TeamUser {
    /// Identifier of the user
    #[serde(rename = "id")]
    pub id: uuid::Uuid,

    /// Email of the user
    #[serde(rename = "email")]
    #[validate(custom(function = "check_xss_string"))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub email: Option<String>,
}

impl TeamUser {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new(id: uuid::Uuid) -> TeamUser {
        TeamUser { id, email: None }
    }
}

/// Converts the TeamUser value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for TeamUser {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> = vec![
            // Skipping id in query parameter serialization
            self.email
                .as_ref()
                .map(|email| ["email".to_string(), email.to_string()].join(",")),
        ];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a TeamUser value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for TeamUser {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {
            pub id: Vec<uuid::Uuid>,
            pub email: Vec<String>,
        }

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing TeamUser".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    #[allow(clippy::redundant_clone)]
                    "id" => intermediate_rep.id.push(
                        <uuid::Uuid as std::str::FromStr>::from_str(val)
                            .map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "email" => intermediate_rep.email.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    _ => {
                        return std::result::Result::Err(
                            "Unexpected key while parsing TeamUser".to_string(),
                        );
                    }
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(TeamUser {
            id: intermediate_rep
                .id
                .into_iter()
                .next()
                .ok_or_else(|| "id missing in TeamUser".to_string())?,
            email: intermediate_rep.email.into_iter().next(),
        })
    }
}

// Methods for converting between header::IntoHeaderValue<TeamUser> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<TeamUser>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<TeamUser>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for TeamUser - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<TeamUser> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => {
                match <TeamUser as std::str::FromStr>::from_str(value) {
                    std::result::Result::Ok(value) => {
                        std::result::Result::Ok(header::IntoHeaderValue(value))
                    }
                    std::result::Result::Err(err) => std::result::Result::Err(format!(
                        r#"Unable to convert header value '{value}' into TeamUser - {err}"#
                    )),
                }
            }
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct Template {
    /// Identifier of the template
    #[serde(rename = "templateID")]
    #[validate(custom(function = "check_xss_string"))]
    pub template_id: String,

    /// Identifier of the last successful build for given template
    #[serde(rename = "buildID")]
    #[validate(custom(function = "check_xss_string"))]
    pub build_id: String,

    /// CPU cores for the sandbox
    #[serde(rename = "cpuCount")]
    #[validate(range(min = 1u32))]
    pub cpu_count: u32,

    /// Memory for the sandbox in MiB
    #[serde(rename = "memoryMB")]
    #[validate(range(min = 128u32))]
    pub memory_mb: u32,

    /// Disk size for the sandbox in MiB
    #[serde(rename = "diskSizeMB")]
    #[validate(range(min = 0u32))]
    pub disk_size_mb: u32,

    /// Whether the template is public or only accessible by the team
    #[serde(rename = "public")]
    pub public: bool,

    /// Names of the template (namespace/alias format when namespaced)
    #[serde(rename = "names")]
    #[validate(custom(function = "check_xss_vec_string"))]
    pub names: Vec<String>,

    /// Time when the template was created
    #[serde(rename = "createdAt")]
    pub created_at: chrono::DateTime<chrono::Utc>,

    /// Time when the template was last updated
    #[serde(rename = "updatedAt")]
    pub updated_at: chrono::DateTime<chrono::Utc>,

    /// Time when the template was last used
    #[serde(rename = "lastSpawnedAt")]
    pub last_spawned_at: Nullable<chrono::DateTime<chrono::Utc>>,

    /// Number of times the template was used
    #[serde(rename = "spawnCount")]
    pub spawn_count: i64,

    /// Number of times the template was built
    #[serde(rename = "buildCount")]
    pub build_count: i32,

    /// Version of the envd running in the sandbox
    #[serde(rename = "envdVersion")]
    #[validate(custom(function = "check_xss_string"))]
    pub envd_version: String,

    #[serde(rename = "buildStatus")]
    #[validate(nested)]
    pub build_status: models::TemplateBuildStatus,
}

impl Template {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new(
        template_id: String,
        build_id: String,
        cpu_count: u32,
        memory_mb: u32,
        disk_size_mb: u32,
        public: bool,
        names: Vec<String>,
        created_at: chrono::DateTime<chrono::Utc>,
        updated_at: chrono::DateTime<chrono::Utc>,
        last_spawned_at: Nullable<chrono::DateTime<chrono::Utc>>,
        spawn_count: i64,
        build_count: i32,
        envd_version: String,
        build_status: models::TemplateBuildStatus,
    ) -> Template {
        Template {
            template_id,
            build_id,
            cpu_count,
            memory_mb,
            disk_size_mb,
            public,
            names,
            created_at,
            updated_at,
            last_spawned_at,
            spawn_count,
            build_count,
            envd_version,
            build_status,
        }
    }
}

/// Converts the Template value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for Template {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> = vec![
            Some("templateID".to_string()),
            Some(self.template_id.to_string()),
            Some("buildID".to_string()),
            Some(self.build_id.to_string()),
            Some("cpuCount".to_string()),
            Some(self.cpu_count.to_string()),
            Some("memoryMB".to_string()),
            Some(self.memory_mb.to_string()),
            Some("diskSizeMB".to_string()),
            Some(self.disk_size_mb.to_string()),
            Some("public".to_string()),
            Some(self.public.to_string()),
            Some("names".to_string()),
            Some(
                self.names
                    .iter()
                    .map(|x| x.to_string())
                    .collect::<Vec<_>>()
                    .join(","),
            ),
            // Skipping createdAt in query parameter serialization

            // Skipping updatedAt in query parameter serialization

            // Skipping lastSpawnedAt in query parameter serialization
            Some("spawnCount".to_string()),
            Some(self.spawn_count.to_string()),
            Some("buildCount".to_string()),
            Some(self.build_count.to_string()),
            Some("envdVersion".to_string()),
            Some(self.envd_version.to_string()),
            // Skipping buildStatus in query parameter serialization
        ];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a Template value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for Template {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {
            pub template_id: Vec<String>,
            pub build_id: Vec<String>,
            pub cpu_count: Vec<u32>,
            pub memory_mb: Vec<u32>,
            pub disk_size_mb: Vec<u32>,
            pub public: Vec<bool>,
            pub names: Vec<Vec<String>>,
            pub created_at: Vec<chrono::DateTime<chrono::Utc>>,
            pub updated_at: Vec<chrono::DateTime<chrono::Utc>>,
            pub last_spawned_at: Vec<chrono::DateTime<chrono::Utc>>,
            pub spawn_count: Vec<i64>,
            pub build_count: Vec<i32>,
            pub envd_version: Vec<String>,
            pub build_status: Vec<models::TemplateBuildStatus>,
        }

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing Template".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    #[allow(clippy::redundant_clone)]
                    "templateID" => intermediate_rep.template_id.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "buildID" => intermediate_rep.build_id.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "cpuCount" => intermediate_rep.cpu_count.push(
                        <u32 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "memoryMB" => intermediate_rep.memory_mb.push(
                        <u32 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "diskSizeMB" => intermediate_rep.disk_size_mb.push(
                        <u32 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "public" => intermediate_rep.public.push(
                        <bool as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    "names" => {
                        return std::result::Result::Err(
                            "Parsing a container in this style is not supported in Template"
                                .to_string(),
                        );
                    }
                    #[allow(clippy::redundant_clone)]
                    "createdAt" => intermediate_rep.created_at.push(
                        <chrono::DateTime<chrono::Utc> as std::str::FromStr>::from_str(val)
                            .map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "updatedAt" => intermediate_rep.updated_at.push(
                        <chrono::DateTime<chrono::Utc> as std::str::FromStr>::from_str(val)
                            .map_err(|x| x.to_string())?,
                    ),
                    "lastSpawnedAt" => {
                        return std::result::Result::Err(
                            "Parsing a nullable type in this style is not supported in Template"
                                .to_string(),
                        );
                    }
                    #[allow(clippy::redundant_clone)]
                    "spawnCount" => intermediate_rep.spawn_count.push(
                        <i64 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "buildCount" => intermediate_rep.build_count.push(
                        <i32 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "envdVersion" => intermediate_rep.envd_version.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "buildStatus" => intermediate_rep.build_status.push(
                        <models::TemplateBuildStatus as std::str::FromStr>::from_str(val)
                            .map_err(|x| x.to_string())?,
                    ),
                    _ => {
                        return std::result::Result::Err(
                            "Unexpected key while parsing Template".to_string(),
                        );
                    }
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(Template {
            template_id: intermediate_rep
                .template_id
                .into_iter()
                .next()
                .ok_or_else(|| "templateID missing in Template".to_string())?,
            build_id: intermediate_rep
                .build_id
                .into_iter()
                .next()
                .ok_or_else(|| "buildID missing in Template".to_string())?,
            cpu_count: intermediate_rep
                .cpu_count
                .into_iter()
                .next()
                .ok_or_else(|| "cpuCount missing in Template".to_string())?,
            memory_mb: intermediate_rep
                .memory_mb
                .into_iter()
                .next()
                .ok_or_else(|| "memoryMB missing in Template".to_string())?,
            disk_size_mb: intermediate_rep
                .disk_size_mb
                .into_iter()
                .next()
                .ok_or_else(|| "diskSizeMB missing in Template".to_string())?,
            public: intermediate_rep
                .public
                .into_iter()
                .next()
                .ok_or_else(|| "public missing in Template".to_string())?,
            names: intermediate_rep
                .names
                .into_iter()
                .next()
                .ok_or_else(|| "names missing in Template".to_string())?,
            created_at: intermediate_rep
                .created_at
                .into_iter()
                .next()
                .ok_or_else(|| "createdAt missing in Template".to_string())?,
            updated_at: intermediate_rep
                .updated_at
                .into_iter()
                .next()
                .ok_or_else(|| "updatedAt missing in Template".to_string())?,
            last_spawned_at: std::result::Result::Err(
                "Nullable types not supported in Template".to_string(),
            )?,
            spawn_count: intermediate_rep
                .spawn_count
                .into_iter()
                .next()
                .ok_or_else(|| "spawnCount missing in Template".to_string())?,
            build_count: intermediate_rep
                .build_count
                .into_iter()
                .next()
                .ok_or_else(|| "buildCount missing in Template".to_string())?,
            envd_version: intermediate_rep
                .envd_version
                .into_iter()
                .next()
                .ok_or_else(|| "envdVersion missing in Template".to_string())?,
            build_status: intermediate_rep
                .build_status
                .into_iter()
                .next()
                .ok_or_else(|| "buildStatus missing in Template".to_string())?,
        })
    }
}

// Methods for converting between header::IntoHeaderValue<Template> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<Template>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<Template>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for Template - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<Template> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => {
                match <Template as std::str::FromStr>::from_str(value) {
                    std::result::Result::Ok(value) => {
                        std::result::Result::Ok(header::IntoHeaderValue(value))
                    }
                    std::result::Result::Err(err) => std::result::Result::Err(format!(
                        r#"Unable to convert header value '{value}' into Template - {err}"#
                    )),
                }
            }
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct TemplateAliasResponse {
    /// Identifier of the template
    #[serde(rename = "templateID")]
    #[validate(custom(function = "check_xss_string"))]
    pub template_id: String,

    /// Whether the template is public or only accessible by the team
    #[serde(rename = "public")]
    pub public: bool,
}

impl TemplateAliasResponse {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new(template_id: String, public: bool) -> TemplateAliasResponse {
        TemplateAliasResponse {
            template_id,
            public,
        }
    }
}

/// Converts the TemplateAliasResponse value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for TemplateAliasResponse {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> = vec![
            Some("templateID".to_string()),
            Some(self.template_id.to_string()),
            Some("public".to_string()),
            Some(self.public.to_string()),
        ];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a TemplateAliasResponse value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for TemplateAliasResponse {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {
            pub template_id: Vec<String>,
            pub public: Vec<bool>,
        }

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing TemplateAliasResponse".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    #[allow(clippy::redundant_clone)]
                    "templateID" => intermediate_rep.template_id.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "public" => intermediate_rep.public.push(
                        <bool as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    _ => {
                        return std::result::Result::Err(
                            "Unexpected key while parsing TemplateAliasResponse".to_string(),
                        );
                    }
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(TemplateAliasResponse {
            template_id: intermediate_rep
                .template_id
                .into_iter()
                .next()
                .ok_or_else(|| "templateID missing in TemplateAliasResponse".to_string())?,
            public: intermediate_rep
                .public
                .into_iter()
                .next()
                .ok_or_else(|| "public missing in TemplateAliasResponse".to_string())?,
        })
    }
}

// Methods for converting between header::IntoHeaderValue<TemplateAliasResponse> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<TemplateAliasResponse>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<TemplateAliasResponse>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for TemplateAliasResponse - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<TemplateAliasResponse> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => {
                match <TemplateAliasResponse as std::str::FromStr>::from_str(value) {
                    std::result::Result::Ok(value) => {
                        std::result::Result::Ok(header::IntoHeaderValue(value))
                    }
                    std::result::Result::Err(err) => std::result::Result::Err(format!(
                        r#"Unable to convert header value '{value}' into TemplateAliasResponse - {err}"#
                    )),
                }
            }
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct TemplateBuild {
    /// Identifier of the build
    #[serde(rename = "buildID")]
    pub build_id: uuid::Uuid,

    #[serde(rename = "status")]
    #[validate(nested)]
    pub status: models::TemplateBuildStatus,

    /// Time when the build was created
    #[serde(rename = "createdAt")]
    pub created_at: chrono::DateTime<chrono::Utc>,

    /// Time when the build was last updated
    #[serde(rename = "updatedAt")]
    pub updated_at: chrono::DateTime<chrono::Utc>,

    /// Time when the build was finished
    #[serde(rename = "finishedAt")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub finished_at: Option<chrono::DateTime<chrono::Utc>>,

    /// CPU cores for the sandbox
    #[serde(rename = "cpuCount")]
    #[validate(range(min = 1u32))]
    pub cpu_count: u32,

    /// Memory for the sandbox in MiB
    #[serde(rename = "memoryMB")]
    #[validate(range(min = 128u32))]
    pub memory_mb: u32,

    /// Disk size for the sandbox in MiB
    #[serde(rename = "diskSizeMB")]
    #[validate(range(min = 0u32))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub disk_size_mb: Option<u32>,

    /// Version of the envd running in the sandbox
    #[serde(rename = "envdVersion")]
    #[validate(custom(function = "check_xss_string"))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub envd_version: Option<String>,
}

impl TemplateBuild {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new(
        build_id: uuid::Uuid,
        status: models::TemplateBuildStatus,
        created_at: chrono::DateTime<chrono::Utc>,
        updated_at: chrono::DateTime<chrono::Utc>,
        cpu_count: u32,
        memory_mb: u32,
    ) -> TemplateBuild {
        TemplateBuild {
            build_id,
            status,
            created_at,
            updated_at,
            finished_at: None,
            cpu_count,
            memory_mb,
            disk_size_mb: None,
            envd_version: None,
        }
    }
}

/// Converts the TemplateBuild value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for TemplateBuild {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> = vec![
            // Skipping buildID in query parameter serialization

            // Skipping status in query parameter serialization

            // Skipping createdAt in query parameter serialization

            // Skipping updatedAt in query parameter serialization

            // Skipping finishedAt in query parameter serialization
            Some("cpuCount".to_string()),
            Some(self.cpu_count.to_string()),
            Some("memoryMB".to_string()),
            Some(self.memory_mb.to_string()),
            self.disk_size_mb
                .as_ref()
                .map(|disk_size_mb| ["diskSizeMB".to_string(), disk_size_mb.to_string()].join(",")),
            self.envd_version.as_ref().map(|envd_version| {
                ["envdVersion".to_string(), envd_version.to_string()].join(",")
            }),
        ];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a TemplateBuild value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for TemplateBuild {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {
            pub build_id: Vec<uuid::Uuid>,
            pub status: Vec<models::TemplateBuildStatus>,
            pub created_at: Vec<chrono::DateTime<chrono::Utc>>,
            pub updated_at: Vec<chrono::DateTime<chrono::Utc>>,
            pub finished_at: Vec<chrono::DateTime<chrono::Utc>>,
            pub cpu_count: Vec<u32>,
            pub memory_mb: Vec<u32>,
            pub disk_size_mb: Vec<u32>,
            pub envd_version: Vec<String>,
        }

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing TemplateBuild".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    #[allow(clippy::redundant_clone)]
                    "buildID" => intermediate_rep.build_id.push(
                        <uuid::Uuid as std::str::FromStr>::from_str(val)
                            .map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "status" => intermediate_rep.status.push(
                        <models::TemplateBuildStatus as std::str::FromStr>::from_str(val)
                            .map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "createdAt" => intermediate_rep.created_at.push(
                        <chrono::DateTime<chrono::Utc> as std::str::FromStr>::from_str(val)
                            .map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "updatedAt" => intermediate_rep.updated_at.push(
                        <chrono::DateTime<chrono::Utc> as std::str::FromStr>::from_str(val)
                            .map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "finishedAt" => intermediate_rep.finished_at.push(
                        <chrono::DateTime<chrono::Utc> as std::str::FromStr>::from_str(val)
                            .map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "cpuCount" => intermediate_rep.cpu_count.push(
                        <u32 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "memoryMB" => intermediate_rep.memory_mb.push(
                        <u32 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "diskSizeMB" => intermediate_rep.disk_size_mb.push(
                        <u32 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "envdVersion" => intermediate_rep.envd_version.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    _ => {
                        return std::result::Result::Err(
                            "Unexpected key while parsing TemplateBuild".to_string(),
                        );
                    }
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(TemplateBuild {
            build_id: intermediate_rep
                .build_id
                .into_iter()
                .next()
                .ok_or_else(|| "buildID missing in TemplateBuild".to_string())?,
            status: intermediate_rep
                .status
                .into_iter()
                .next()
                .ok_or_else(|| "status missing in TemplateBuild".to_string())?,
            created_at: intermediate_rep
                .created_at
                .into_iter()
                .next()
                .ok_or_else(|| "createdAt missing in TemplateBuild".to_string())?,
            updated_at: intermediate_rep
                .updated_at
                .into_iter()
                .next()
                .ok_or_else(|| "updatedAt missing in TemplateBuild".to_string())?,
            finished_at: intermediate_rep.finished_at.into_iter().next(),
            cpu_count: intermediate_rep
                .cpu_count
                .into_iter()
                .next()
                .ok_or_else(|| "cpuCount missing in TemplateBuild".to_string())?,
            memory_mb: intermediate_rep
                .memory_mb
                .into_iter()
                .next()
                .ok_or_else(|| "memoryMB missing in TemplateBuild".to_string())?,
            disk_size_mb: intermediate_rep.disk_size_mb.into_iter().next(),
            envd_version: intermediate_rep.envd_version.into_iter().next(),
        })
    }
}

// Methods for converting between header::IntoHeaderValue<TemplateBuild> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<TemplateBuild>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<TemplateBuild>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for TemplateBuild - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<TemplateBuild> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => {
                match <TemplateBuild as std::str::FromStr>::from_str(value) {
                    std::result::Result::Ok(value) => {
                        std::result::Result::Ok(header::IntoHeaderValue(value))
                    }
                    std::result::Result::Err(err) => std::result::Result::Err(format!(
                        r#"Unable to convert header value '{value}' into TemplateBuild - {err}"#
                    )),
                }
            }
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct TemplateBuildInfo {
    /// Deprecated; always empty, use logEntries
    #[serde(rename = "logs")]
    #[validate(custom(function = "check_xss_vec_string"))]
    pub logs: Vec<String>,

    /// Build logs structured
    #[serde(rename = "logEntries")]
    #[validate(nested)]
    pub log_entries: Vec<models::BuildLogEntry>,

    /// Identifier of the template
    #[serde(rename = "templateID")]
    #[validate(custom(function = "check_xss_string"))]
    pub template_id: String,

    /// Identifier of the build
    #[serde(rename = "buildID")]
    #[validate(custom(function = "check_xss_string"))]
    pub build_id: String,

    #[serde(rename = "status")]
    #[validate(nested)]
    pub status: models::TemplateBuildStatus,

    #[serde(rename = "reason")]
    #[validate(nested)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<models::BuildStatusReason>,

    /// AgentENV extension. Published image of a ready imageOnly build, usable as a sandbox image reference.
    #[serde(rename = "imageDigest")]
    #[validate(
            regex(path = *RE_TEMPLATEBUILDINFO_IMAGE_DIGEST),
          custom(function = "check_xss_string"),
    )]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub image_digest: Option<String>,
}

lazy_static::lazy_static! {
    static ref RE_TEMPLATEBUILDINFO_IMAGE_DIGEST: regex::Regex = regex::Regex::new("^sha256:[0-9a-f]{64}$").unwrap();
}

impl TemplateBuildInfo {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new(
        logs: Vec<String>,
        log_entries: Vec<models::BuildLogEntry>,
        template_id: String,
        build_id: String,
        status: models::TemplateBuildStatus,
    ) -> TemplateBuildInfo {
        TemplateBuildInfo {
            logs,
            log_entries,
            template_id,
            build_id,
            status,
            reason: None,
            image_digest: None,
        }
    }
}

/// Converts the TemplateBuildInfo value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for TemplateBuildInfo {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> = vec![
            Some("logs".to_string()),
            Some(
                self.logs
                    .iter()
                    .map(|x| x.to_string())
                    .collect::<Vec<_>>()
                    .join(","),
            ),
            // Skipping logEntries in query parameter serialization
            Some("templateID".to_string()),
            Some(self.template_id.to_string()),
            Some("buildID".to_string()),
            Some(self.build_id.to_string()),
            // Skipping status in query parameter serialization

            // Skipping reason in query parameter serialization
            self.image_digest.as_ref().map(|image_digest| {
                ["imageDigest".to_string(), image_digest.to_string()].join(",")
            }),
        ];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a TemplateBuildInfo value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for TemplateBuildInfo {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {
            pub logs: Vec<Vec<String>>,
            pub log_entries: Vec<Vec<models::BuildLogEntry>>,
            pub template_id: Vec<String>,
            pub build_id: Vec<String>,
            pub status: Vec<models::TemplateBuildStatus>,
            pub reason: Vec<models::BuildStatusReason>,
            pub image_digest: Vec<String>,
        }

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing TemplateBuildInfo".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    "logs" => return std::result::Result::Err(
                        "Parsing a container in this style is not supported in TemplateBuildInfo"
                            .to_string(),
                    ),
                    "logEntries" => return std::result::Result::Err(
                        "Parsing a container in this style is not supported in TemplateBuildInfo"
                            .to_string(),
                    ),
                    #[allow(clippy::redundant_clone)]
                    "templateID" => intermediate_rep.template_id.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "buildID" => intermediate_rep.build_id.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "status" => intermediate_rep.status.push(
                        <models::TemplateBuildStatus as std::str::FromStr>::from_str(val)
                            .map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "reason" => intermediate_rep.reason.push(
                        <models::BuildStatusReason as std::str::FromStr>::from_str(val)
                            .map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "imageDigest" => intermediate_rep.image_digest.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    _ => {
                        return std::result::Result::Err(
                            "Unexpected key while parsing TemplateBuildInfo".to_string(),
                        );
                    }
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(TemplateBuildInfo {
            logs: intermediate_rep
                .logs
                .into_iter()
                .next()
                .ok_or_else(|| "logs missing in TemplateBuildInfo".to_string())?,
            log_entries: intermediate_rep
                .log_entries
                .into_iter()
                .next()
                .ok_or_else(|| "logEntries missing in TemplateBuildInfo".to_string())?,
            template_id: intermediate_rep
                .template_id
                .into_iter()
                .next()
                .ok_or_else(|| "templateID missing in TemplateBuildInfo".to_string())?,
            build_id: intermediate_rep
                .build_id
                .into_iter()
                .next()
                .ok_or_else(|| "buildID missing in TemplateBuildInfo".to_string())?,
            status: intermediate_rep
                .status
                .into_iter()
                .next()
                .ok_or_else(|| "status missing in TemplateBuildInfo".to_string())?,
            reason: intermediate_rep.reason.into_iter().next(),
            image_digest: intermediate_rep.image_digest.into_iter().next(),
        })
    }
}

// Methods for converting between header::IntoHeaderValue<TemplateBuildInfo> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<TemplateBuildInfo>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<TemplateBuildInfo>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for TemplateBuildInfo - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<TemplateBuildInfo> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => {
                match <TemplateBuildInfo as std::str::FromStr>::from_str(value) {
                    std::result::Result::Ok(value) => {
                        std::result::Result::Ok(header::IntoHeaderValue(value))
                    }
                    std::result::Result::Err(err) => std::result::Result::Err(format!(
                        r#"Unable to convert header value '{value}' into TemplateBuildInfo - {err}"#
                    )),
                }
            }
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct TemplateBuildLogsResponse {
    /// Build logs structured
    #[serde(rename = "logs")]
    #[validate(nested)]
    pub logs: Vec<models::BuildLogEntry>,
}

impl TemplateBuildLogsResponse {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new(logs: Vec<models::BuildLogEntry>) -> TemplateBuildLogsResponse {
        TemplateBuildLogsResponse { logs }
    }
}

/// Converts the TemplateBuildLogsResponse value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for TemplateBuildLogsResponse {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> = vec![
            // Skipping logs in query parameter serialization

        ];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a TemplateBuildLogsResponse value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for TemplateBuildLogsResponse {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {
            pub logs: Vec<Vec<models::BuildLogEntry>>,
        }

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing TemplateBuildLogsResponse".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    "logs" => return std::result::Result::Err("Parsing a container in this style is not supported in TemplateBuildLogsResponse".to_string()),
                    _ => return std::result::Result::Err("Unexpected key while parsing TemplateBuildLogsResponse".to_string())
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(TemplateBuildLogsResponse {
            logs: intermediate_rep
                .logs
                .into_iter()
                .next()
                .ok_or_else(|| "logs missing in TemplateBuildLogsResponse".to_string())?,
        })
    }
}

// Methods for converting between header::IntoHeaderValue<TemplateBuildLogsResponse> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<TemplateBuildLogsResponse>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<TemplateBuildLogsResponse>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for TemplateBuildLogsResponse - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<TemplateBuildLogsResponse> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => {
                match <TemplateBuildLogsResponse as std::str::FromStr>::from_str(value) {
                    std::result::Result::Ok(value) => {
                        std::result::Result::Ok(header::IntoHeaderValue(value))
                    }
                    std::result::Result::Err(err) => std::result::Result::Err(format!(
                        r#"Unable to convert header value '{value}' into TemplateBuildLogsResponse - {err}"#
                    )),
                }
            }
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct TemplateBuildRequestV3 {
    /// Name of the template. Can include a tag with colon separator (e.g. \"my-template\" or \"my-template:v1\"). If tag is included, it will be treated as if the tag was provided in the tags array.
    #[serde(rename = "name")]
    #[validate(length(max = 128), custom(function = "check_xss_string"))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,

    /// Tags to assign to the template build
    #[serde(rename = "tags")]
    #[validate(custom(function = "check_xss_vec_string"))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tags: Option<Vec<String>>,

    /// CPU cores for the sandbox
    #[serde(rename = "cpuCount")]
    #[validate(range(min = 1u32))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cpu_count: Option<u32>,

    /// Memory for the sandbox in MiB
    #[serde(rename = "memoryMB")]
    #[validate(range(min = 128u32))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub memory_mb: Option<u32>,

    /// AgentENV extension. Build a reusable image instead of a template. The required name and the tags name the image, referenced as aenv/name:tag; an omitted tag means latest. cpuCount and memoryMB do not apply. Start the build with the Dockerfile builder; completion publishes the image and points its tags at it, and no template is created.
    #[serde(rename = "imageOnly")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub image_only: Option<bool>,
}

impl TemplateBuildRequestV3 {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new() -> TemplateBuildRequestV3 {
        TemplateBuildRequestV3 {
            name: None,
            tags: None,
            cpu_count: None,
            memory_mb: None,
            image_only: Some(false),
        }
    }
}

/// Converts the TemplateBuildRequestV3 value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for TemplateBuildRequestV3 {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> = vec![
            self.name
                .as_ref()
                .map(|name| ["name".to_string(), name.to_string()].join(",")),
            self.tags.as_ref().map(|tags| {
                [
                    "tags".to_string(),
                    tags.iter()
                        .map(|x| x.to_string())
                        .collect::<Vec<_>>()
                        .join(","),
                ]
                .join(",")
            }),
            self.cpu_count
                .as_ref()
                .map(|cpu_count| ["cpuCount".to_string(), cpu_count.to_string()].join(",")),
            self.memory_mb
                .as_ref()
                .map(|memory_mb| ["memoryMB".to_string(), memory_mb.to_string()].join(",")),
            self.image_only
                .as_ref()
                .map(|image_only| ["imageOnly".to_string(), image_only.to_string()].join(",")),
        ];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a TemplateBuildRequestV3 value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for TemplateBuildRequestV3 {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {
            pub name: Vec<String>,
            pub tags: Vec<Vec<String>>,
            pub cpu_count: Vec<u32>,
            pub memory_mb: Vec<u32>,
            pub image_only: Vec<bool>,
        }

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing TemplateBuildRequestV3".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    #[allow(clippy::redundant_clone)]
                    "name" => intermediate_rep.name.push(<String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?),
                    "tags" => return std::result::Result::Err("Parsing a container in this style is not supported in TemplateBuildRequestV3".to_string()),
                    #[allow(clippy::redundant_clone)]
                    "cpuCount" => intermediate_rep.cpu_count.push(<u32 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?),
                    #[allow(clippy::redundant_clone)]
                    "memoryMB" => intermediate_rep.memory_mb.push(<u32 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?),
                    #[allow(clippy::redundant_clone)]
                    "imageOnly" => intermediate_rep.image_only.push(<bool as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?),
                    _ => return std::result::Result::Err("Unexpected key while parsing TemplateBuildRequestV3".to_string())
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(TemplateBuildRequestV3 {
            name: intermediate_rep.name.into_iter().next(),
            tags: intermediate_rep.tags.into_iter().next(),
            cpu_count: intermediate_rep.cpu_count.into_iter().next(),
            memory_mb: intermediate_rep.memory_mb.into_iter().next(),
            image_only: intermediate_rep.image_only.into_iter().next(),
        })
    }
}

// Methods for converting between header::IntoHeaderValue<TemplateBuildRequestV3> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<TemplateBuildRequestV3>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<TemplateBuildRequestV3>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for TemplateBuildRequestV3 - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<TemplateBuildRequestV3> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => {
                match <TemplateBuildRequestV3 as std::str::FromStr>::from_str(value) {
                    std::result::Result::Ok(value) => {
                        std::result::Result::Ok(header::IntoHeaderValue(value))
                    }
                    std::result::Result::Err(err) => std::result::Result::Err(format!(
                        r#"Unable to convert header value '{value}' into TemplateBuildRequestV3 - {err}"#
                    )),
                }
            }
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct TemplateBuildStartV2 {
    /// Image to use as a base for the template build
    #[serde(rename = "fromImage")]
    #[validate(custom(function = "check_xss_string"))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub from_image: Option<String>,

    /// Template to use as a base for the template build
    #[serde(rename = "fromTemplate")]
    #[validate(custom(function = "check_xss_string"))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub from_template: Option<String>,

    #[serde(rename = "fromImageRegistry")]
    #[validate(nested)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub from_image_registry: Option<models::FromImageRegistry>,

    /// Whether the whole build should be forced to run regardless of the cache
    #[serde(rename = "force")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub force: Option<bool>,

    /// List of steps to execute in the template build
    #[serde(rename = "steps")]
    #[validate(nested)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub steps: Option<Vec<models::TemplateStep>>,

    /// Start command to execute in the template after the build
    #[serde(rename = "startCmd")]
    #[validate(custom(function = "check_xss_string"))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub start_cmd: Option<String>,

    /// Ready check command to execute in the template after the build
    #[serde(rename = "readyCmd")]
    #[validate(custom(function = "check_xss_string"))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ready_cmd: Option<String>,
}

impl TemplateBuildStartV2 {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new() -> TemplateBuildStartV2 {
        TemplateBuildStartV2 {
            from_image: None,
            from_template: None,
            from_image_registry: None,
            force: Some(false),
            steps: None,
            start_cmd: None,
            ready_cmd: None,
        }
    }
}

/// Converts the TemplateBuildStartV2 value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for TemplateBuildStartV2 {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> = vec![
            self.from_image
                .as_ref()
                .map(|from_image| ["fromImage".to_string(), from_image.to_string()].join(",")),
            self.from_template.as_ref().map(|from_template| {
                ["fromTemplate".to_string(), from_template.to_string()].join(",")
            }),
            // Skipping fromImageRegistry in query parameter serialization
            self.force
                .as_ref()
                .map(|force| ["force".to_string(), force.to_string()].join(",")),
            // Skipping steps in query parameter serialization
            self.start_cmd
                .as_ref()
                .map(|start_cmd| ["startCmd".to_string(), start_cmd.to_string()].join(",")),
            self.ready_cmd
                .as_ref()
                .map(|ready_cmd| ["readyCmd".to_string(), ready_cmd.to_string()].join(",")),
        ];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a TemplateBuildStartV2 value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for TemplateBuildStartV2 {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {
            pub from_image: Vec<String>,
            pub from_template: Vec<String>,
            pub from_image_registry: Vec<models::FromImageRegistry>,
            pub force: Vec<bool>,
            pub steps: Vec<Vec<models::TemplateStep>>,
            pub start_cmd: Vec<String>,
            pub ready_cmd: Vec<String>,
        }

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing TemplateBuildStartV2".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    #[allow(clippy::redundant_clone)]
                    "fromImage" => intermediate_rep.from_image.push(<String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?),
                    #[allow(clippy::redundant_clone)]
                    "fromTemplate" => intermediate_rep.from_template.push(<String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?),
                    #[allow(clippy::redundant_clone)]
                    "fromImageRegistry" => intermediate_rep.from_image_registry.push(<models::FromImageRegistry as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?),
                    #[allow(clippy::redundant_clone)]
                    "force" => intermediate_rep.force.push(<bool as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?),
                    "steps" => return std::result::Result::Err("Parsing a container in this style is not supported in TemplateBuildStartV2".to_string()),
                    #[allow(clippy::redundant_clone)]
                    "startCmd" => intermediate_rep.start_cmd.push(<String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?),
                    #[allow(clippy::redundant_clone)]
                    "readyCmd" => intermediate_rep.ready_cmd.push(<String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?),
                    _ => return std::result::Result::Err("Unexpected key while parsing TemplateBuildStartV2".to_string())
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(TemplateBuildStartV2 {
            from_image: intermediate_rep.from_image.into_iter().next(),
            from_template: intermediate_rep.from_template.into_iter().next(),
            from_image_registry: intermediate_rep.from_image_registry.into_iter().next(),
            force: intermediate_rep.force.into_iter().next(),
            steps: intermediate_rep.steps.into_iter().next(),
            start_cmd: intermediate_rep.start_cmd.into_iter().next(),
            ready_cmd: intermediate_rep.ready_cmd.into_iter().next(),
        })
    }
}

// Methods for converting between header::IntoHeaderValue<TemplateBuildStartV2> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<TemplateBuildStartV2>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<TemplateBuildStartV2>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for TemplateBuildStartV2 - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<TemplateBuildStartV2> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => {
                match <TemplateBuildStartV2 as std::str::FromStr>::from_str(value) {
                    std::result::Result::Ok(value) => {
                        std::result::Result::Ok(header::IntoHeaderValue(value))
                    }
                    std::result::Result::Err(err) => std::result::Result::Err(format!(
                        r#"Unable to convert header value '{value}' into TemplateBuildStartV2 - {err}"#
                    )),
                }
            }
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

/// Status of the template build
/// Enumeration of values.
/// Since this enum's variants do not hold data, we can easily define them as `#[repr(C)]`
/// which helps with FFI.
#[allow(non_camel_case_types, clippy::large_enum_variant)]
#[repr(C)]
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, serde::Serialize, serde::Deserialize,
)]
#[cfg_attr(feature = "conversion", derive(frunk_enum_derive::LabelledGenericEnum))]
pub enum TemplateBuildStatus {
    #[serde(rename = "building")]
    Building,
    #[serde(rename = "waiting")]
    Waiting,
    #[serde(rename = "ready")]
    Ready,
    #[serde(rename = "error")]
    Error,
}

impl validator::Validate for TemplateBuildStatus {
    fn validate(&self) -> std::result::Result<(), validator::ValidationErrors> {
        std::result::Result::Ok(())
    }
}

impl std::fmt::Display for TemplateBuildStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match *self {
            TemplateBuildStatus::Building => write!(f, "building"),
            TemplateBuildStatus::Waiting => write!(f, "waiting"),
            TemplateBuildStatus::Ready => write!(f, "ready"),
            TemplateBuildStatus::Error => write!(f, "error"),
        }
    }
}

impl std::str::FromStr for TemplateBuildStatus {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        match s {
            "building" => std::result::Result::Ok(TemplateBuildStatus::Building),
            "waiting" => std::result::Result::Ok(TemplateBuildStatus::Waiting),
            "ready" => std::result::Result::Ok(TemplateBuildStatus::Ready),
            "error" => std::result::Result::Ok(TemplateBuildStatus::Error),
            _ => std::result::Result::Err(format!(r#"Value not valid: {s}"#)),
        }
    }
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct TemplateBuilder {
    /// Required BuildKit image exporter name for this build. The server observes its successful completion and automatically imports and publishes the template.
    #[serde(rename = "imageName")]
    #[validate(custom(function = "check_xss_string"))]
    pub image_name: String,
}

impl TemplateBuilder {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new(image_name: String) -> TemplateBuilder {
        TemplateBuilder { image_name }
    }
}

/// Converts the TemplateBuilder value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for TemplateBuilder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> = vec![
            Some("imageName".to_string()),
            Some(self.image_name.to_string()),
        ];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a TemplateBuilder value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for TemplateBuilder {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {
            pub image_name: Vec<String>,
        }

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing TemplateBuilder".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    #[allow(clippy::redundant_clone)]
                    "imageName" => intermediate_rep.image_name.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    _ => {
                        return std::result::Result::Err(
                            "Unexpected key while parsing TemplateBuilder".to_string(),
                        );
                    }
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(TemplateBuilder {
            image_name: intermediate_rep
                .image_name
                .into_iter()
                .next()
                .ok_or_else(|| "imageName missing in TemplateBuilder".to_string())?,
        })
    }
}

// Methods for converting between header::IntoHeaderValue<TemplateBuilder> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<TemplateBuilder>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<TemplateBuilder>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for TemplateBuilder - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<TemplateBuilder> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => {
                match <TemplateBuilder as std::str::FromStr>::from_str(value) {
                    std::result::Result::Ok(value) => {
                        std::result::Result::Ok(header::IntoHeaderValue(value))
                    }
                    std::result::Result::Err(err) => std::result::Result::Err(format!(
                        r#"Unable to convert header value '{value}' into TemplateBuilder - {err}"#
                    )),
                }
            }
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct TemplateBuilderRequest {
    /// Override the final image ENTRYPOINT/CMD for template startup. Omit to use the image command; an empty string disables startup.
    #[serde(rename = "startCmd")]
    #[validate(custom(function = "check_xss_string"))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub start_cmd: Option<String>,

    /// Override the final image HEALTHCHECK before snapshot capture.
    #[serde(rename = "readyCmd")]
    #[validate(custom(function = "check_xss_string"))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ready_cmd: Option<String>,

    /// Builder preparation and Dockerfile build deadline in seconds; defaults to 3600.
    #[serde(rename = "timeout")]
    #[validate(range(min = 1u32, max = 86400u32))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timeout: Option<u32>,
}

impl TemplateBuilderRequest {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new() -> TemplateBuilderRequest {
        TemplateBuilderRequest {
            start_cmd: None,
            ready_cmd: None,
            timeout: None,
        }
    }
}

/// Converts the TemplateBuilderRequest value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for TemplateBuilderRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> = vec![
            self.start_cmd
                .as_ref()
                .map(|start_cmd| ["startCmd".to_string(), start_cmd.to_string()].join(",")),
            self.ready_cmd
                .as_ref()
                .map(|ready_cmd| ["readyCmd".to_string(), ready_cmd.to_string()].join(",")),
            self.timeout
                .as_ref()
                .map(|timeout| ["timeout".to_string(), timeout.to_string()].join(",")),
        ];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a TemplateBuilderRequest value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for TemplateBuilderRequest {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {
            pub start_cmd: Vec<String>,
            pub ready_cmd: Vec<String>,
            pub timeout: Vec<u32>,
        }

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing TemplateBuilderRequest".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    #[allow(clippy::redundant_clone)]
                    "startCmd" => intermediate_rep.start_cmd.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "readyCmd" => intermediate_rep.ready_cmd.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "timeout" => intermediate_rep.timeout.push(
                        <u32 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    _ => {
                        return std::result::Result::Err(
                            "Unexpected key while parsing TemplateBuilderRequest".to_string(),
                        );
                    }
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(TemplateBuilderRequest {
            start_cmd: intermediate_rep.start_cmd.into_iter().next(),
            ready_cmd: intermediate_rep.ready_cmd.into_iter().next(),
            timeout: intermediate_rep.timeout.into_iter().next(),
        })
    }
}

// Methods for converting between header::IntoHeaderValue<TemplateBuilderRequest> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<TemplateBuilderRequest>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<TemplateBuilderRequest>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for TemplateBuilderRequest - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<TemplateBuilderRequest> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => {
                match <TemplateBuilderRequest as std::str::FromStr>::from_str(value) {
                    std::result::Result::Ok(value) => {
                        std::result::Result::Ok(header::IntoHeaderValue(value))
                    }
                    std::result::Result::Err(err) => std::result::Result::Err(format!(
                        r#"Unable to convert header value '{value}' into TemplateBuilderRequest - {err}"#
                    )),
                }
            }
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct TemplateRequestResponseV3 {
    /// Identifier of the template
    #[serde(rename = "templateID")]
    #[validate(custom(function = "check_xss_string"))]
    pub template_id: String,

    /// Identifier of the last successful build for given template
    #[serde(rename = "buildID")]
    #[validate(custom(function = "check_xss_string"))]
    pub build_id: String,

    /// Whether the template is public or only accessible by the team
    #[serde(rename = "public")]
    pub public: bool,

    /// Names of the template
    #[serde(rename = "names")]
    #[validate(custom(function = "check_xss_vec_string"))]
    pub names: Vec<String>,

    /// Tags assigned to the template build
    #[serde(rename = "tags")]
    #[validate(custom(function = "check_xss_vec_string"))]
    pub tags: Vec<String>,

    /// Aliases of the template
    #[serde(rename = "aliases")]
    #[validate(custom(function = "check_xss_vec_string"))]
    pub aliases: Vec<String>,
}

impl TemplateRequestResponseV3 {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new(
        template_id: String,
        build_id: String,
        public: bool,
        names: Vec<String>,
        tags: Vec<String>,
        aliases: Vec<String>,
    ) -> TemplateRequestResponseV3 {
        TemplateRequestResponseV3 {
            template_id,
            build_id,
            public,
            names,
            tags,
            aliases,
        }
    }
}

/// Converts the TemplateRequestResponseV3 value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for TemplateRequestResponseV3 {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> = vec![
            Some("templateID".to_string()),
            Some(self.template_id.to_string()),
            Some("buildID".to_string()),
            Some(self.build_id.to_string()),
            Some("public".to_string()),
            Some(self.public.to_string()),
            Some("names".to_string()),
            Some(
                self.names
                    .iter()
                    .map(|x| x.to_string())
                    .collect::<Vec<_>>()
                    .join(","),
            ),
            Some("tags".to_string()),
            Some(
                self.tags
                    .iter()
                    .map(|x| x.to_string())
                    .collect::<Vec<_>>()
                    .join(","),
            ),
            Some("aliases".to_string()),
            Some(
                self.aliases
                    .iter()
                    .map(|x| x.to_string())
                    .collect::<Vec<_>>()
                    .join(","),
            ),
        ];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a TemplateRequestResponseV3 value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for TemplateRequestResponseV3 {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {
            pub template_id: Vec<String>,
            pub build_id: Vec<String>,
            pub public: Vec<bool>,
            pub names: Vec<Vec<String>>,
            pub tags: Vec<Vec<String>>,
            pub aliases: Vec<Vec<String>>,
        }

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing TemplateRequestResponseV3".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    #[allow(clippy::redundant_clone)]
                    "templateID" => intermediate_rep.template_id.push(<String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?),
                    #[allow(clippy::redundant_clone)]
                    "buildID" => intermediate_rep.build_id.push(<String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?),
                    #[allow(clippy::redundant_clone)]
                    "public" => intermediate_rep.public.push(<bool as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?),
                    "names" => return std::result::Result::Err("Parsing a container in this style is not supported in TemplateRequestResponseV3".to_string()),
                    "tags" => return std::result::Result::Err("Parsing a container in this style is not supported in TemplateRequestResponseV3".to_string()),
                    "aliases" => return std::result::Result::Err("Parsing a container in this style is not supported in TemplateRequestResponseV3".to_string()),
                    _ => return std::result::Result::Err("Unexpected key while parsing TemplateRequestResponseV3".to_string())
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(TemplateRequestResponseV3 {
            template_id: intermediate_rep
                .template_id
                .into_iter()
                .next()
                .ok_or_else(|| "templateID missing in TemplateRequestResponseV3".to_string())?,
            build_id: intermediate_rep
                .build_id
                .into_iter()
                .next()
                .ok_or_else(|| "buildID missing in TemplateRequestResponseV3".to_string())?,
            public: intermediate_rep
                .public
                .into_iter()
                .next()
                .ok_or_else(|| "public missing in TemplateRequestResponseV3".to_string())?,
            names: intermediate_rep
                .names
                .into_iter()
                .next()
                .ok_or_else(|| "names missing in TemplateRequestResponseV3".to_string())?,
            tags: intermediate_rep
                .tags
                .into_iter()
                .next()
                .ok_or_else(|| "tags missing in TemplateRequestResponseV3".to_string())?,
            aliases: intermediate_rep
                .aliases
                .into_iter()
                .next()
                .ok_or_else(|| "aliases missing in TemplateRequestResponseV3".to_string())?,
        })
    }
}

// Methods for converting between header::IntoHeaderValue<TemplateRequestResponseV3> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<TemplateRequestResponseV3>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<TemplateRequestResponseV3>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for TemplateRequestResponseV3 - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<TemplateRequestResponseV3> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => {
                match <TemplateRequestResponseV3 as std::str::FromStr>::from_str(value) {
                    std::result::Result::Ok(value) => {
                        std::result::Result::Ok(header::IntoHeaderValue(value))
                    }
                    std::result::Result::Err(err) => std::result::Result::Err(format!(
                        r#"Unable to convert header value '{value}' into TemplateRequestResponseV3 - {err}"#
                    )),
                }
            }
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

/// Step in the template build process
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct TemplateStep {
    /// Type of the step
    #[serde(rename = "type")]
    #[validate(custom(function = "check_xss_string"))]
    pub r_type: String,

    /// Arguments for the step
    #[serde(rename = "args")]
    #[validate(custom(function = "check_xss_vec_string"))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub args: Option<Vec<String>>,

    /// Hash of the files used in the step
    #[serde(rename = "filesHash")]
    #[validate(custom(function = "check_xss_string"))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub files_hash: Option<String>,

    /// Whether the step should be forced to run regardless of the cache
    #[serde(rename = "force")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub force: Option<bool>,
}

impl TemplateStep {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new(r_type: String) -> TemplateStep {
        TemplateStep {
            r_type,
            args: None,
            files_hash: None,
            force: Some(false),
        }
    }
}

/// Converts the TemplateStep value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for TemplateStep {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> = vec![
            Some("type".to_string()),
            Some(self.r_type.to_string()),
            self.args.as_ref().map(|args| {
                [
                    "args".to_string(),
                    args.iter()
                        .map(|x| x.to_string())
                        .collect::<Vec<_>>()
                        .join(","),
                ]
                .join(",")
            }),
            self.files_hash
                .as_ref()
                .map(|files_hash| ["filesHash".to_string(), files_hash.to_string()].join(",")),
            self.force
                .as_ref()
                .map(|force| ["force".to_string(), force.to_string()].join(",")),
        ];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a TemplateStep value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for TemplateStep {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {
            pub r_type: Vec<String>,
            pub args: Vec<Vec<String>>,
            pub files_hash: Vec<String>,
            pub force: Vec<bool>,
        }

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing TemplateStep".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    #[allow(clippy::redundant_clone)]
                    "type" => intermediate_rep.r_type.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    "args" => {
                        return std::result::Result::Err(
                            "Parsing a container in this style is not supported in TemplateStep"
                                .to_string(),
                        );
                    }
                    #[allow(clippy::redundant_clone)]
                    "filesHash" => intermediate_rep.files_hash.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "force" => intermediate_rep.force.push(
                        <bool as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    _ => {
                        return std::result::Result::Err(
                            "Unexpected key while parsing TemplateStep".to_string(),
                        );
                    }
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(TemplateStep {
            r_type: intermediate_rep
                .r_type
                .into_iter()
                .next()
                .ok_or_else(|| "type missing in TemplateStep".to_string())?,
            args: intermediate_rep.args.into_iter().next(),
            files_hash: intermediate_rep.files_hash.into_iter().next(),
            force: intermediate_rep.force.into_iter().next(),
        })
    }
}

// Methods for converting between header::IntoHeaderValue<TemplateStep> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<TemplateStep>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<TemplateStep>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for TemplateStep - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<TemplateStep> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => {
                match <TemplateStep as std::str::FromStr>::from_str(value) {
                    std::result::Result::Ok(value) => {
                        std::result::Result::Ok(header::IntoHeaderValue(value))
                    }
                    std::result::Result::Err(err) => std::result::Result::Err(format!(
                        r#"Unable to convert header value '{value}' into TemplateStep - {err}"#
                    )),
                }
            }
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct TemplateUpdateRequest {
    /// Whether the template is public or only accessible by the team
    #[serde(rename = "public")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub public: Option<bool>,
}

impl TemplateUpdateRequest {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new() -> TemplateUpdateRequest {
        TemplateUpdateRequest { public: None }
    }
}

/// Converts the TemplateUpdateRequest value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for TemplateUpdateRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> = vec![
            self.public
                .as_ref()
                .map(|public| ["public".to_string(), public.to_string()].join(",")),
        ];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a TemplateUpdateRequest value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for TemplateUpdateRequest {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {
            pub public: Vec<bool>,
        }

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing TemplateUpdateRequest".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    #[allow(clippy::redundant_clone)]
                    "public" => intermediate_rep.public.push(
                        <bool as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    _ => {
                        return std::result::Result::Err(
                            "Unexpected key while parsing TemplateUpdateRequest".to_string(),
                        );
                    }
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(TemplateUpdateRequest {
            public: intermediate_rep.public.into_iter().next(),
        })
    }
}

// Methods for converting between header::IntoHeaderValue<TemplateUpdateRequest> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<TemplateUpdateRequest>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<TemplateUpdateRequest>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for TemplateUpdateRequest - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<TemplateUpdateRequest> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => {
                match <TemplateUpdateRequest as std::str::FromStr>::from_str(value) {
                    std::result::Result::Ok(value) => {
                        std::result::Result::Ok(header::IntoHeaderValue(value))
                    }
                    std::result::Result::Err(err) => std::result::Result::Err(format!(
                        r#"Unable to convert header value '{value}' into TemplateUpdateRequest - {err}"#
                    )),
                }
            }
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct TemplateUpdateResponse {
    /// Names of the template (namespace/alias format when namespaced)
    #[serde(rename = "names")]
    #[validate(custom(function = "check_xss_vec_string"))]
    pub names: Vec<String>,
}

impl TemplateUpdateResponse {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new(names: Vec<String>) -> TemplateUpdateResponse {
        TemplateUpdateResponse { names }
    }
}

/// Converts the TemplateUpdateResponse value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for TemplateUpdateResponse {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> = vec![
            Some("names".to_string()),
            Some(
                self.names
                    .iter()
                    .map(|x| x.to_string())
                    .collect::<Vec<_>>()
                    .join(","),
            ),
        ];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a TemplateUpdateResponse value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for TemplateUpdateResponse {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {
            pub names: Vec<Vec<String>>,
        }

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing TemplateUpdateResponse".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    "names" => return std::result::Result::Err("Parsing a container in this style is not supported in TemplateUpdateResponse".to_string()),
                    _ => return std::result::Result::Err("Unexpected key while parsing TemplateUpdateResponse".to_string())
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(TemplateUpdateResponse {
            names: intermediate_rep
                .names
                .into_iter()
                .next()
                .ok_or_else(|| "names missing in TemplateUpdateResponse".to_string())?,
        })
    }
}

// Methods for converting between header::IntoHeaderValue<TemplateUpdateResponse> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<TemplateUpdateResponse>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<TemplateUpdateResponse>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for TemplateUpdateResponse - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<TemplateUpdateResponse> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => {
                match <TemplateUpdateResponse as std::str::FromStr>::from_str(value) {
                    std::result::Result::Ok(value) => {
                        std::result::Result::Ok(header::IntoHeaderValue(value))
                    }
                    std::result::Result::Err(err) => std::result::Result::Err(format!(
                        r#"Unable to convert header value '{value}' into TemplateUpdateResponse - {err}"#
                    )),
                }
            }
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct TemplateWithBuilds {
    /// Identifier of the template
    #[serde(rename = "templateID")]
    #[validate(custom(function = "check_xss_string"))]
    pub template_id: String,

    /// Whether the template is public or only accessible by the team
    #[serde(rename = "public")]
    pub public: bool,

    /// Names of the template (namespace/alias format when namespaced)
    #[serde(rename = "names")]
    #[validate(custom(function = "check_xss_vec_string"))]
    pub names: Vec<String>,

    /// Time when the template was created
    #[serde(rename = "createdAt")]
    pub created_at: chrono::DateTime<chrono::Utc>,

    /// Time when the template was last updated
    #[serde(rename = "updatedAt")]
    pub updated_at: chrono::DateTime<chrono::Utc>,

    /// Time when the template was last used
    #[serde(rename = "lastSpawnedAt")]
    pub last_spawned_at: Nullable<chrono::DateTime<chrono::Utc>>,

    /// Number of times the template was used
    #[serde(rename = "spawnCount")]
    pub spawn_count: i64,

    /// List of builds for the template
    #[serde(rename = "builds")]
    #[validate(nested)]
    pub builds: Vec<models::TemplateBuild>,
}

impl TemplateWithBuilds {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new(
        template_id: String,
        public: bool,
        names: Vec<String>,
        created_at: chrono::DateTime<chrono::Utc>,
        updated_at: chrono::DateTime<chrono::Utc>,
        last_spawned_at: Nullable<chrono::DateTime<chrono::Utc>>,
        spawn_count: i64,
        builds: Vec<models::TemplateBuild>,
    ) -> TemplateWithBuilds {
        TemplateWithBuilds {
            template_id,
            public,
            names,
            created_at,
            updated_at,
            last_spawned_at,
            spawn_count,
            builds,
        }
    }
}

/// Converts the TemplateWithBuilds value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for TemplateWithBuilds {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> = vec![
            Some("templateID".to_string()),
            Some(self.template_id.to_string()),
            Some("public".to_string()),
            Some(self.public.to_string()),
            Some("names".to_string()),
            Some(
                self.names
                    .iter()
                    .map(|x| x.to_string())
                    .collect::<Vec<_>>()
                    .join(","),
            ),
            // Skipping createdAt in query parameter serialization

            // Skipping updatedAt in query parameter serialization

            // Skipping lastSpawnedAt in query parameter serialization
            Some("spawnCount".to_string()),
            Some(self.spawn_count.to_string()),
            // Skipping builds in query parameter serialization
        ];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a TemplateWithBuilds value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for TemplateWithBuilds {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {
            pub template_id: Vec<String>,
            pub public: Vec<bool>,
            pub names: Vec<Vec<String>>,
            pub created_at: Vec<chrono::DateTime<chrono::Utc>>,
            pub updated_at: Vec<chrono::DateTime<chrono::Utc>>,
            pub last_spawned_at: Vec<chrono::DateTime<chrono::Utc>>,
            pub spawn_count: Vec<i64>,
            pub builds: Vec<Vec<models::TemplateBuild>>,
        }

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing TemplateWithBuilds".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    #[allow(clippy::redundant_clone)]
                    "templateID" => intermediate_rep.template_id.push(<String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?),
                    #[allow(clippy::redundant_clone)]
                    "public" => intermediate_rep.public.push(<bool as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?),
                    "names" => return std::result::Result::Err("Parsing a container in this style is not supported in TemplateWithBuilds".to_string()),
                    #[allow(clippy::redundant_clone)]
                    "createdAt" => intermediate_rep.created_at.push(<chrono::DateTime::<chrono::Utc> as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?),
                    #[allow(clippy::redundant_clone)]
                    "updatedAt" => intermediate_rep.updated_at.push(<chrono::DateTime::<chrono::Utc> as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?),
                    "lastSpawnedAt" => return std::result::Result::Err("Parsing a nullable type in this style is not supported in TemplateWithBuilds".to_string()),
                    #[allow(clippy::redundant_clone)]
                    "spawnCount" => intermediate_rep.spawn_count.push(<i64 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?),
                    "builds" => return std::result::Result::Err("Parsing a container in this style is not supported in TemplateWithBuilds".to_string()),
                    _ => return std::result::Result::Err("Unexpected key while parsing TemplateWithBuilds".to_string())
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(TemplateWithBuilds {
            template_id: intermediate_rep
                .template_id
                .into_iter()
                .next()
                .ok_or_else(|| "templateID missing in TemplateWithBuilds".to_string())?,
            public: intermediate_rep
                .public
                .into_iter()
                .next()
                .ok_or_else(|| "public missing in TemplateWithBuilds".to_string())?,
            names: intermediate_rep
                .names
                .into_iter()
                .next()
                .ok_or_else(|| "names missing in TemplateWithBuilds".to_string())?,
            created_at: intermediate_rep
                .created_at
                .into_iter()
                .next()
                .ok_or_else(|| "createdAt missing in TemplateWithBuilds".to_string())?,
            updated_at: intermediate_rep
                .updated_at
                .into_iter()
                .next()
                .ok_or_else(|| "updatedAt missing in TemplateWithBuilds".to_string())?,
            last_spawned_at: std::result::Result::Err(
                "Nullable types not supported in TemplateWithBuilds".to_string(),
            )?,
            spawn_count: intermediate_rep
                .spawn_count
                .into_iter()
                .next()
                .ok_or_else(|| "spawnCount missing in TemplateWithBuilds".to_string())?,
            builds: intermediate_rep
                .builds
                .into_iter()
                .next()
                .ok_or_else(|| "builds missing in TemplateWithBuilds".to_string())?,
        })
    }
}

// Methods for converting between header::IntoHeaderValue<TemplateWithBuilds> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<TemplateWithBuilds>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<TemplateWithBuilds>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for TemplateWithBuilds - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<TemplateWithBuilds> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => {
                match <TemplateWithBuilds as std::str::FromStr>::from_str(value) {
                    std::result::Result::Ok(value) => {
                        std::result::Result::Ok(header::IntoHeaderValue(value))
                    }
                    std::result::Result::Err(err) => std::result::Result::Err(format!(
                        r#"Unable to convert header value '{value}' into TemplateWithBuilds - {err}"#
                    )),
                }
            }
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, validator::Validate)]
#[cfg_attr(feature = "conversion", derive(frunk::LabelledGeneric))]
pub struct Volume {
    /// ID of the volume
    #[serde(rename = "volumeID")]
    #[validate(custom(function = "check_xss_string"))]
    pub volume_id: String,

    /// Name of the volume
    #[serde(rename = "name")]
    #[validate(custom(function = "check_xss_string"))]
    pub name: String,

    /// Access mode (`ro` or `exclusive`).
    #[serde(rename = "mode")]
    #[validate(custom(function = "check_xss_string"))]
    pub mode: String,

    /// Effective volume size in MiB.
    #[serde(rename = "sizeMB")]
    #[validate(range(min = 1u64))]
    pub size_mb: u64,

    /// Availability state (`ready`, `uploading`, or `failed`).
    #[serde(rename = "status")]
    #[validate(custom(function = "check_xss_string"))]
    pub status: String,
}

impl Volume {
    #[allow(clippy::new_without_default, clippy::too_many_arguments)]
    pub fn new(
        volume_id: String,
        name: String,
        mode: String,
        size_mb: u64,
        status: String,
    ) -> Volume {
        Volume {
            volume_id,
            name,
            mode,
            size_mb,
            status,
        }
    }
}

/// Converts the Volume value to the Query Parameters representation (style=form, explode=false)
/// specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde serializer
impl std::fmt::Display for Volume {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params: Vec<Option<String>> = vec![
            Some("volumeID".to_string()),
            Some(self.volume_id.to_string()),
            Some("name".to_string()),
            Some(self.name.to_string()),
            Some("mode".to_string()),
            Some(self.mode.to_string()),
            Some("sizeMB".to_string()),
            Some(self.size_mb.to_string()),
            Some("status".to_string()),
            Some(self.status.to_string()),
        ];

        write!(
            f,
            "{}",
            params.into_iter().flatten().collect::<Vec<_>>().join(",")
        )
    }
}

/// Converts Query Parameters representation (style=form, explode=false) to a Volume value
/// as specified in https://swagger.io/docs/specification/serialization/
/// Should be implemented in a serde deserializer
impl std::str::FromStr for Volume {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        /// An intermediate representation of the struct to use for parsing.
        #[derive(Default)]
        #[allow(dead_code)]
        struct IntermediateRep {
            pub volume_id: Vec<String>,
            pub name: Vec<String>,
            pub mode: Vec<String>,
            pub size_mb: Vec<u64>,
            pub status: Vec<String>,
        }

        let mut intermediate_rep = IntermediateRep::default();

        // Parse into intermediate representation
        let mut string_iter = s.split(',');
        let mut key_result = string_iter.next();

        while key_result.is_some() {
            let val = match string_iter.next() {
                Some(x) => x,
                None => {
                    return std::result::Result::Err(
                        "Missing value while parsing Volume".to_string(),
                    );
                }
            };

            if let Some(key) = key_result {
                #[allow(clippy::match_single_binding)]
                match key {
                    #[allow(clippy::redundant_clone)]
                    "volumeID" => intermediate_rep.volume_id.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "name" => intermediate_rep.name.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "mode" => intermediate_rep.mode.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "sizeMB" => intermediate_rep.size_mb.push(
                        <u64 as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    #[allow(clippy::redundant_clone)]
                    "status" => intermediate_rep.status.push(
                        <String as std::str::FromStr>::from_str(val).map_err(|x| x.to_string())?,
                    ),
                    _ => {
                        return std::result::Result::Err(
                            "Unexpected key while parsing Volume".to_string(),
                        );
                    }
                }
            }

            // Get the next key
            key_result = string_iter.next();
        }

        // Use the intermediate representation to return the struct
        std::result::Result::Ok(Volume {
            volume_id: intermediate_rep
                .volume_id
                .into_iter()
                .next()
                .ok_or_else(|| "volumeID missing in Volume".to_string())?,
            name: intermediate_rep
                .name
                .into_iter()
                .next()
                .ok_or_else(|| "name missing in Volume".to_string())?,
            mode: intermediate_rep
                .mode
                .into_iter()
                .next()
                .ok_or_else(|| "mode missing in Volume".to_string())?,
            size_mb: intermediate_rep
                .size_mb
                .into_iter()
                .next()
                .ok_or_else(|| "sizeMB missing in Volume".to_string())?,
            status: intermediate_rep
                .status
                .into_iter()
                .next()
                .ok_or_else(|| "status missing in Volume".to_string())?,
        })
    }
}

// Methods for converting between header::IntoHeaderValue<Volume> and HeaderValue

#[cfg(feature = "server")]
impl std::convert::TryFrom<header::IntoHeaderValue<Volume>> for HeaderValue {
    type Error = String;

    fn try_from(
        hdr_value: header::IntoHeaderValue<Volume>,
    ) -> std::result::Result<Self, Self::Error> {
        let hdr_value = hdr_value.to_string();
        match HeaderValue::from_str(&hdr_value) {
            std::result::Result::Ok(value) => std::result::Result::Ok(value),
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Invalid header value for Volume - value: {hdr_value} is invalid {e}"#
            )),
        }
    }
}

#[cfg(feature = "server")]
impl std::convert::TryFrom<HeaderValue> for header::IntoHeaderValue<Volume> {
    type Error = String;

    fn try_from(hdr_value: HeaderValue) -> std::result::Result<Self, Self::Error> {
        match hdr_value.to_str() {
            std::result::Result::Ok(value) => {
                match <Volume as std::str::FromStr>::from_str(value) {
                    std::result::Result::Ok(value) => {
                        std::result::Result::Ok(header::IntoHeaderValue(value))
                    }
                    std::result::Result::Err(err) => std::result::Result::Err(format!(
                        r#"Unable to convert header value '{value}' into Volume - {err}"#
                    )),
                }
            }
            std::result::Result::Err(e) => std::result::Result::Err(format!(
                r#"Unable to convert header: {hdr_value:?} to string: {e}"#
            )),
        }
    }
}
