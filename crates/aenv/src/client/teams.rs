//! Operator API for teams, projects, limits, and team API keys.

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

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AdminTeamBanResult {
    #[serde(rename = "teamID")]
    pub team_id: String,
    pub sandboxes_killed: i32,
    pub sandboxes_failed_to_kill: i32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sandbox_kill_error: Option<String>,
    pub builds_cancelled: i32,
    pub builds_failed_to_cancel: i32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub build_cancel_error: Option<String>,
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
    pub max_length_hours: i64,
    pub concurrent_sandboxes: i64,
    pub concurrent_template_builds: i64,
    pub max_vcpu: i64,
    pub max_ram_mb: i64,
    pub disk_mb: i64,
    pub events_ttl_days: i64,
    pub default_free_disk_size_mb: i64,
    pub max_free_disk_size_mb: i64,
    pub api_team_rps_list: i64,
    pub api_team_rps_delete: i64,
    pub max_secrets: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct TeamLimitsResponse {
    pub limits: TeamLimits,
}

impl Client {
    pub fn list_teams(&self) -> Result<Vec<AdminTeamListItem>> {
        const PAGE_SIZE: i32 = 100;
        let mut items = Vec::new();
        let mut offset: i32 = 0;
        loop {
            let page: AdminTeamList = handle_status(
                self.post("/unstable/admin/teams/query")
                    .send_json(serde_json::json!({
                        "limit": PAGE_SIZE,
                        "offset": offset,
                        "sortBy": "createdAt",
                        "sortOrder": "asc",
                    })),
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
        Ok(handle_status(self.post("/admin/teams").send_json(payload))?.into_json()?)
    }

    pub fn get_team(&self, team: &str) -> Result<AdminTeam> {
        Ok(
            handle_status(self.get(&format!("/unstable/admin/teams/{team}")).call())?
                .into_json()?,
        )
    }

    pub fn ban_team(&self, team: &str, reason: Option<&str>) -> Result<AdminTeamBanResult> {
        let request = self.put(&format!("/unstable/admin/teams/{team}/ban"));
        let response = match reason {
            Some(reason) => request.send_json(serde_json::json!({ "reason": reason })),
            None => request.call(),
        };
        Ok(handle_status(response)?.into_json()?)
    }

    pub fn unban_team(&self, team: &str) -> Result<()> {
        handle_status(
            self.delete(&format!("/unstable/admin/teams/{team}/ban"))
                .call(),
        )?;
        Ok(())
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
        Ok(
            handle_status(self.get(&format!("/unstable/teams/{team}/limits")).call())?
                .into_json()?,
        )
    }

    pub fn put_team_limits(&self, team: &str, limits: &TeamLimits) -> Result<()> {
        handle_status(
            self.put(&format!("/unstable/management/projects/{team}/limits"))
                .send_json(serde_json::json!({
                    "revision": 1,
                    "concurrent_sandboxes": limits.concurrent_sandboxes,
                    "max_sandbox_length_hours": limits.max_length_hours,
                    "max_vcpu": limits.max_vcpu,
                    "max_ram_mb": limits.max_ram_mb,
                    "disk_mb": limits.disk_mb,
                    "concurrent_template_builds": limits.concurrent_template_builds,
                    "events_ttl_days": limits.events_ttl_days,
                    "default_free_disk_size_mb": limits.default_free_disk_size_mb,
                    "max_free_disk_size_mb": limits.max_free_disk_size_mb,
                    "api_team_rps_list": limits.api_team_rps_list,
                    "api_team_rps_delete": limits.api_team_rps_delete,
                    "max_secrets": limits.max_secrets,
                })),
        )?;
        Ok(())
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
        assert_eq!(request.request_line, "POST /admin/teams HTTP/1.1");
        assert_eq!(request.api_key.as_deref(), Some("admin-key"));
        assert_eq!(
            request.body,
            json!({ "slug": "alpha", "name": "Alpha", "email": "alpha@example.com" })
        );
        assert_eq!((team.team_id.as_str(), team.slug.as_str()), ("2", "alpha"));
    }

    #[test]
    fn list_teams_queries_e2b_admin_endpoint() {
        let (client, server) = serve_once(
            "200 OK",
            r#"{"items":[{"id":"1","email":"","name":"admin","isBanned":false,"isBlocked":false,"createdAt":"2026-12-25T00:00:00Z","memberCount":0,"isAdmin":true}],"total":1}"#,
        );
        let teams = client.list_teams().unwrap();
        let request = server.join().unwrap();
        assert_eq!(
            request.request_line,
            "POST /unstable/admin/teams/query HTTP/1.1"
        );
        assert_eq!(teams.len(), 1);
        assert_eq!((teams[0].id.as_str(), teams[0].member_count), ("1", 0));
    }

    #[test]
    fn ban_and_unban_use_dedicated_ban_route_and_preserve_reason() {
        let ban_body = r#"{"teamID":"2","sandboxesKilled":0,"sandboxesFailedToKill":0,"buildsCancelled":0,"buildsFailedToCancel":0}"#;
        let (client, server) = serve_once("200 OK", ban_body);
        let res = client.ban_team("2", Some("billing")).unwrap();
        let request = server.join().unwrap();
        assert_eq!(
            request.request_line,
            "PUT /unstable/admin/teams/2/ban HTTP/1.1"
        );
        assert_eq!(request.body, json!({ "reason": "billing" }));
        assert_eq!(res.team_id, "2");

        let (client, server) = serve_once("200 OK", ban_body);
        client.ban_team("2", None).unwrap();
        let request = server.join().unwrap();
        assert_eq!(
            request.request_line,
            "PUT /unstable/admin/teams/2/ban HTTP/1.1"
        );
        assert_eq!(request.body, Value::Null);

        let (client, server) = serve_once("204 No Content", "");
        client.unban_team("2").unwrap();
        assert_eq!(
            server.join().unwrap().request_line,
            "DELETE /unstable/admin/teams/2/ban HTTP/1.1"
        );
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
    fn put_team_limits_sends_zero_for_unlimited_fields() {
        let (client, server) = serve_once("204 No Content", "");
        let limits = TeamLimits {
            max_vcpu: 2,
            max_length_hours: 1,
            ..Default::default()
        };
        client.put_team_limits("2", &limits).unwrap();
        let request = server.join().unwrap();
        assert_eq!(
            request.request_line,
            "PUT /unstable/management/projects/2/limits HTTP/1.1"
        );
        assert_eq!(request.body["max_vcpu"], json!(2));
        assert_eq!(request.body["max_sandbox_length_hours"], json!(1));
        assert_eq!(request.body["max_ram_mb"], json!(0));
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
