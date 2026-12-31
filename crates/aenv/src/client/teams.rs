//! Operator API for teams, limits, and team API keys.

use super::{handle_status, Client};
use anyhow::Result;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AdminTeam {
    pub id: String,
    pub email: String,
    pub name: String,
    pub slug: String,
    pub created_at: String,
    pub is_blocked: bool,
    pub is_banned: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blocked_reason: Option<String>,
    pub sandbox_scheduling_labels: Vec<String>,
    #[serde(default)]
    pub is_admin: bool,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AdminTeamListItem {
    pub id: String,
    pub email: String,
    pub name: String,
    pub is_banned: bool,
    pub is_blocked: bool,
    pub created_at: String,
    pub member_count: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub running_sandbox_count: Option<i64>,
    #[serde(default)]
    pub is_admin: bool,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AdminTeamList {
    pub items: Vec<AdminTeamListItem>,
    pub total: i64,
}

#[derive(Debug, Deserialize)]
pub struct CreatedTeam {
    #[serde(rename = "teamID")]
    pub team_id: String,
    pub slug: String,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ApiKeyMask {
    pub prefix: String,
    #[serde(default)]
    pub value_length: i32,
    pub masked_value_prefix: String,
    pub masked_value_suffix: String,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ApiKey {
    pub id: String,
    pub name: String,
    pub mask: ApiKeyMask,
    #[serde(default)]
    pub last_used: Option<String>,
    /// Present only in the response that creates the key.
    #[serde(default)]
    pub key: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TeamLimits {
    pub max_length_hours: Option<i64>,
    pub concurrent_sandboxes: Option<i64>,
    pub concurrent_template_builds: Option<i64>,
    pub max_vcpu: Option<i64>,
    pub max_ram_mb: Option<i64>,
    pub disk_mb: Option<i64>,
    pub events_ttl_days: Option<i64>,
    pub default_free_disk_size_mb: i64,
    pub max_free_disk_size_mb: Option<i64>,
    pub api_team_rps_list: Option<i64>,
    pub api_team_rps_delete: Option<i64>,
    pub max_secrets: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct TeamLimitsResponse {
    pub limits: TeamLimits,
}

/// Tri-state field for partial JSON limit updates (`omitted`, `null`, or `value`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum PatchLimit {
    #[default]
    Unchanged,
    Clear,
    Set(u64),
}

impl PatchLimit {
    pub const fn is_unchanged(&self) -> bool {
        matches!(self, Self::Unchanged)
    }
}

impl Serialize for PatchLimit {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        match self {
            Self::Unchanged | Self::Clear => serializer.serialize_none(),
            Self::Set(value) => serializer.serialize_some(value),
        }
    }
}

#[derive(Debug, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TeamLimitsPatch {
    #[serde(skip_serializing_if = "PatchLimit::is_unchanged")]
    pub max_vcpu: PatchLimit,
    #[serde(skip_serializing_if = "PatchLimit::is_unchanged")]
    pub max_ram_mb: PatchLimit,
    #[serde(skip_serializing_if = "PatchLimit::is_unchanged")]
    pub max_length_hours: PatchLimit,
    #[serde(skip_serializing_if = "PatchLimit::is_unchanged")]
    pub concurrent_sandboxes: PatchLimit,
    #[serde(skip_serializing_if = "PatchLimit::is_unchanged")]
    pub concurrent_template_builds: PatchLimit,
    #[serde(skip_serializing_if = "PatchLimit::is_unchanged")]
    pub disk_mb: PatchLimit,
    #[serde(skip_serializing_if = "PatchLimit::is_unchanged")]
    pub api_team_rps_list: PatchLimit,
    #[serde(skip_serializing_if = "PatchLimit::is_unchanged")]
    pub api_team_rps_delete: PatchLimit,
}

impl TeamLimitsPatch {
    pub const fn clear_all() -> Self {
        Self {
            max_vcpu: PatchLimit::Clear,
            max_ram_mb: PatchLimit::Clear,
            max_length_hours: PatchLimit::Clear,
            concurrent_sandboxes: PatchLimit::Clear,
            concurrent_template_builds: PatchLimit::Clear,
            disk_mb: PatchLimit::Clear,
            api_team_rps_list: PatchLimit::Clear,
            api_team_rps_delete: PatchLimit::Clear,
        }
    }
}

impl Client {
    pub fn list_teams(&self) -> Result<Vec<AdminTeamListItem>> {
        const PAGE_SIZE: i32 = 100;
        let mut items = Vec::new();
        let mut offset: i32 = 0;
        loop {
            let page: AdminTeamList = handle_status(
                self.get("/unstable/admin/teams")
                    .query("limit", &PAGE_SIZE.to_string())
                    .query("offset", &offset.to_string())
                    .query("sortBy", "createdAt")
                    .query("sortOrder", "asc")
                    .call(),
            )?
            .into_json()?;
            let fetched = page.items.len();
            items.extend(page.items);
            if fetched == 0 || (items.len() as i64) >= page.total {
                break;
            }
            offset = offset.saturating_add(i32::try_from(fetched).unwrap_or(PAGE_SIZE));
        }
        Ok(items)
    }

    pub fn create_team(&self, slug: &str, name: &str, email: Option<&str>) -> Result<CreatedTeam> {
        let mut payload = serde_json::json!({
            "slug": slug,
            "name": name,
        });
        if let Some(email) = email.filter(|s| !s.is_empty()) {
            payload["email"] = serde_json::Value::String(email.to_owned());
        }
        Ok(handle_status(self.post("/unstable/admin/teams").send_json(payload))?.into_json()?)
    }

    pub fn get_team(&self, team: &str) -> Result<AdminTeam> {
        Ok(
            handle_status(self.get(&format!("/unstable/admin/teams/{team}")).call())?
                .into_json()?,
        )
    }

    pub fn update_team(
        &self,
        team: &str,
        name: Option<&str>,
        email: Option<&str>,
    ) -> Result<AdminTeam> {
        let mut patch = serde_json::json!({});
        if let Some(name) = name {
            patch["name"] = name.into();
        }
        if let Some(email) = email {
            patch["email"] = email.into();
        }
        Ok(handle_status(
            self.patch(&format!("/unstable/admin/teams/{team}"))
                .send_json(patch),
        )?
        .into_json()?)
    }

    /// Makes `team` an admin team, whose keys have the admin key's rights.
    pub fn promote_team(&self, team: &str) -> Result<AdminTeam> {
        Ok(handle_status(
            self.put(&format!("/unstable/admin/teams/{team}/admin"))
                .call(),
        )?
        .into_json()?)
    }

    /// Removes admin rights from `team`.
    pub fn demote_team(&self, team: &str) -> Result<()> {
        handle_status(
            self.delete(&format!("/unstable/admin/teams/{team}/admin"))
                .call(),
        )?;
        Ok(())
    }

    pub fn get_team_limits(&self, team: &str) -> Result<TeamLimitsResponse> {
        Ok(handle_status(
            self.get(&format!("/unstable/admin/teams/{team}/limits"))
                .call(),
        )?
        .into_json()?)
    }

    pub fn update_team_limits(
        &self,
        team: &str,
        patch: &TeamLimitsPatch,
    ) -> Result<TeamLimitsResponse> {
        Ok(handle_status(
            self.patch(&format!("/unstable/admin/teams/{team}/limits"))
                .send_json(patch),
        )?
        .into_json()?)
    }

    pub fn list_api_keys(&self, team: &str) -> Result<Vec<ApiKey>> {
        Ok(
            handle_status(self.get(&format!("/admin/teams/{team}/api-keys")).call())?
                .into_json()?,
        )
    }

    pub fn create_api_key(&self, team: &str, name: &str) -> Result<ApiKey> {
        Ok(handle_status(
            self.post(&format!("/admin/teams/{team}/api-keys"))
                .send_json(serde_json::json!({ "name": name })),
        )?
        .into_json()?)
    }

    pub fn delete_api_key(&self, team: &str, key_id: &str) -> Result<()> {
        handle_status(
            self.delete(&format!("/admin/teams/{team}/api-keys/{key_id}"))
                .call(),
        )?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{json, Value};
    use std::io::{BufRead, BufReader, Read, Write};

    struct Recorded {
        request_line: String,
        api_key: Option<String>,
        body: Value,
    }

    /// Answers one request with `status` and `body`, and returns what it received.
    fn serve_once(
        status: &'static str,
        body: &'static str,
    ) -> (Client, std::thread::JoinHandle<Recorded>) {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let client = Client::new(&format!("http://{address}"), "admin-key").unwrap();
        let server = std::thread::spawn(move || {
            let (stream, _) = listener.accept().unwrap();
            let mut reader = BufReader::new(stream);
            let mut request_line = String::new();
            reader.read_line(&mut request_line).unwrap();
            let (mut api_key, mut length) = (None, 0);
            loop {
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                let line = line.trim_end();
                if line.is_empty() {
                    break;
                }
                if let Some((name, value)) = line.split_once(':') {
                    match name.to_ascii_lowercase().as_str() {
                        "x-api-key" => api_key = Some(value.trim().to_owned()),
                        "content-length" => length = value.trim().parse().unwrap(),
                        _ => {}
                    }
                }
            }
            let mut received = vec![0; length];
            reader.read_exact(&mut received).unwrap();
            let mut stream = reader.into_inner();
            write!(
                stream,
                "HTTP/1.1 {status}\r\ncontent-type: application/json\r\nconnection: close\r\ncontent-length: {}\r\n\r\n{body}",
                body.len()
            )
            .unwrap();
            Recorded {
                request_line: request_line.trim_end().to_owned(),
                api_key,
                body: serde_json::from_slice(&received).unwrap_or(Value::Null),
            }
        });
        (client, server)
    }

    const ADMIN_TEAM: &str = r#"{"id":"2","email":"alpha@example.com","name":"Alpha","slug":"alpha","createdAt":"2026-12-25T00:00:00Z","isBlocked":false,"isBanned":false,"sandboxSchedulingLabels":[],"isAdmin":true}"#;

    #[test]
    fn create_team_posts_the_slug_and_name_in_a_single_request() {
        let (client, server) = serve_once(
            "201 Created",
            r#"{"teamID":"2","slug":"alpha","name":"Alpha","createdAt":"2026-12-25T00:00:00Z","isBanned":false,"isAdmin":false}"#,
        );
        let team = client
            .create_team("alpha", "Alpha", Some("alpha@example.com"))
            .unwrap();
        let request = server.join().unwrap();
        assert_eq!(request.request_line, "POST /unstable/admin/teams HTTP/1.1");
        assert_eq!(request.api_key.as_deref(), Some("admin-key"));
        assert_eq!(
            request.body,
            json!({ "slug": "alpha", "name": "Alpha", "email": "alpha@example.com" })
        );
        assert_eq!((team.team_id.as_str(), team.slug.as_str()), ("2", "alpha"));
    }

    #[test]
    fn list_teams_uses_get_with_pagination() {
        let (client, server) = serve_once(
            "200 OK",
            r#"{"items":[{"id":"1","email":"","name":"admin","isBanned":false,"isBlocked":false,"createdAt":"2026-12-25T00:00:00Z","memberCount":0,"isAdmin":true}],"total":1}"#,
        );
        let teams = client.list_teams().unwrap();
        let request = server.join().unwrap();
        assert_eq!(
            request.request_line,
            "GET /unstable/admin/teams?limit=100&offset=0&sortBy=createdAt&sortOrder=asc HTTP/1.1"
        );
        assert_eq!(request.body, Value::Null);
        assert_eq!(teams.len(), 1);
        assert_eq!((teams[0].id.as_str(), teams[0].member_count), ("1", 0));
    }

    #[test]
    fn promote_and_demote_use_admin_extension_route() {
        let (client, server) = serve_once("200 OK", ADMIN_TEAM);
        let team = client.promote_team("2").unwrap();
        assert_eq!(
            server.join().unwrap().request_line,
            "PUT /unstable/admin/teams/2/admin HTTP/1.1"
        );
        assert!(team.is_admin);

        let (client, server) = serve_once("204 No Content", "");
        client.demote_team("2").unwrap();
        assert_eq!(
            server.join().unwrap().request_line,
            "DELETE /unstable/admin/teams/2/admin HTTP/1.1"
        );
    }

    #[test]
    fn update_team_sends_only_supplied_fields_including_empty_email() {
        let (client, server) = serve_once("200 OK", ADMIN_TEAM);
        client.update_team("2", None, Some("")).unwrap();
        let request = server.join().unwrap();
        assert_eq!(
            request.request_line,
            "PATCH /unstable/admin/teams/2 HTTP/1.1"
        );
        assert_eq!(request.api_key.as_deref(), Some("admin-key"));
        assert_eq!(request.body, json!({"email": ""}));
    }

    #[test]
    fn update_team_limits_omits_unspecified_fields_and_returns_effective_limits() {
        let (client, server) = serve_once(
            "200 OK",
            r#"{"limits":{"maxVcpu":2,"maxRamMb":8192,"maxLengthHours":null,"concurrentSandboxes":0,"concurrentTemplateBuilds":null,"diskMb":null,"eventsTtlDays":null,"defaultFreeDiskSizeMb":0,"maxFreeDiskSizeMb":null,"apiTeamRpsList":10,"apiTeamRpsDelete":null,"maxSecrets":null}}"#,
        );
        let patch = TeamLimitsPatch {
            max_vcpu: PatchLimit::Set(2),
            max_length_hours: PatchLimit::Clear,
            concurrent_sandboxes: PatchLimit::Set(0),
            api_team_rps_list: PatchLimit::Set(10),
            ..Default::default()
        };
        let updated = client.update_team_limits("2", &patch).unwrap();
        let request = server.join().unwrap();
        assert_eq!(
            request.request_line,
            "PATCH /unstable/admin/teams/2/limits HTTP/1.1"
        );
        assert_eq!(
            request.body,
            json!({
                "maxVcpu": 2,
                "maxLengthHours": null,
                "concurrentSandboxes": 0,
                "apiTeamRpsList": 10
            })
        );
        assert_eq!(updated.limits.max_ram_mb, Some(8192));
        assert_eq!(updated.limits.max_length_hours, None);
        assert_eq!(updated.limits.concurrent_sandboxes, Some(0));
        assert_eq!(updated.limits.api_team_rps_list, Some(10));
    }

    #[test]
    fn create_api_key_returns_the_raw_key_once() {
        let (client, server) = serve_once(
            "201 Created",
            r#"{"id":"k1","name":"ci","mask":{"prefix":"aenv_","valueLength":40,"maskedValuePrefix":"ab","maskedValueSuffix":"cdef"},"key":"aenv_abcdef"}"#,
        );
        let key = client.create_api_key("t1", "ci").unwrap();
        let request = server.join().unwrap();
        assert_eq!(
            request.request_line,
            "POST /admin/teams/t1/api-keys HTTP/1.1"
        );
        assert_eq!(request.body, json!({ "name": "ci" }));
        assert_eq!(
            (key.id.as_str(), key.key.as_deref()),
            ("k1", Some("aenv_abcdef"))
        );
    }

    #[test]
    fn delete_api_key_targets_the_key() {
        let (client, server) = serve_once("204 No Content", "");
        client.delete_api_key("t1", "k1").unwrap();
        assert_eq!(
            server.join().unwrap().request_line,
            "DELETE /admin/teams/t1/api-keys/k1 HTTP/1.1"
        );
    }

    #[test]
    fn rejected_requests_fail() {
        let (client, server) = serve_once("403 Forbidden", r#"{"items":[],"total":0}"#);
        assert!(client.list_teams().is_err());
        server.join().unwrap();
    }
}
