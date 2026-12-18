//! Operator API for teams and team API keys; requires the admin API key.

use super::{handle_status, Client};
use anyhow::Result;
use serde::{Deserialize, Serialize};

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Team {
    #[serde(rename = "teamID")]
    pub team_id: String,
    pub slug: String,
    pub name: String,
    #[serde(default)]
    pub is_admin: bool,
    pub is_banned: bool,
    #[serde(default)]
    pub blocked_reason: Option<String>,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ApiKeyMask {
    pub prefix: String,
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

#[derive(Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TeamLimits {
    pub max_vcpu: Option<u64>,
    pub max_ram_mb: Option<u64>,
    pub max_length_hours: Option<u64>,
}

impl Client {
    pub fn list_teams(&self) -> Result<Vec<Team>> {
        Ok(handle_status(self.get("/admin/teams").call())?.into_json()?)
    }

    pub fn create_team(&self, slug: &str, name: &str) -> Result<Team> {
        Ok(handle_status(
            self.post("/admin/teams")
                .send_json(serde_json::json!({ "slug": slug, "name": name })),
        )?
        .into_json()?)
    }

    pub fn get_team(&self, team: &str) -> Result<Team> {
        Ok(handle_status(self.get(&format!("/admin/teams/{team}")).call())?.into_json()?)
    }

    pub fn set_team_banned(&self, team: &str, banned: bool, reason: Option<&str>) -> Result<Team> {
        Ok(handle_status(
            self.patch(&format!("/admin/teams/{team}"))
                .send_json(serde_json::json!({ "isBanned": banned, "blockedReason": reason })),
        )?
        .into_json()?)
    }

    /// Makes `team` an admin team, whose keys have the admin key's rights, or an ordinary team.
    pub fn set_team_admin(&self, team: &str, admin: bool) -> Result<Team> {
        Ok(handle_status(
            self.patch(&format!("/admin/teams/{team}"))
                .send_json(serde_json::json!({ "isAdmin": admin })),
        )?
        .into_json()?)
    }

    pub fn get_team_limits(&self, team: &str) -> Result<TeamLimits> {
        Ok(handle_status(self.get(&format!("/admin/teams/{team}/limits")).call())?.into_json()?)
    }

    pub fn put_team_limits(&self, team: &str, limits: &TeamLimits) -> Result<TeamLimits> {
        Ok(handle_status(
            self.put(&format!("/admin/teams/{team}/limits"))
                .send_json(limits),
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

    const TEAM: &str =
        r#"{"teamID":"2","slug":"alpha","name":"Alpha","isAdmin":false,"isBanned":false}"#;

    #[test]
    fn create_team_posts_the_slug_and_name_with_the_admin_key() {
        let (client, server) = serve_once("201 Created", TEAM);
        let team = client.create_team("alpha", "Alpha").unwrap();
        let request = server.join().unwrap();
        assert_eq!(request.request_line, "POST /admin/teams HTTP/1.1");
        assert_eq!(request.api_key.as_deref(), Some("admin-key"));
        assert_eq!(request.body, json!({ "slug": "alpha", "name": "Alpha" }));
        assert_eq!((team.team_id.as_str(), team.slug.as_str()), ("2", "alpha"));
    }

    #[test]
    fn ban_and_unban_patch_the_team() {
        for (banned, reason, expected) in [
            (
                true,
                Some("billing"),
                json!({ "isBanned": true, "blockedReason": "billing" }),
            ),
            (
                false,
                None,
                json!({ "isBanned": false, "blockedReason": null }),
            ),
        ] {
            let (client, server) = serve_once("200 OK", TEAM);
            client.set_team_banned("t1", banned, reason).unwrap();
            let request = server.join().unwrap();
            assert_eq!(request.request_line, "PATCH /admin/teams/t1 HTTP/1.1");
            assert_eq!(request.body, expected);
        }
    }

    #[test]
    fn set_team_admin_patches_the_team() {
        let (client, server) = serve_once("200 OK", TEAM);
        client.set_team_admin("2", true).unwrap();
        let request = server.join().unwrap();
        assert_eq!(request.request_line, "PATCH /admin/teams/2 HTTP/1.1");
        assert_eq!(request.body, json!({ "isAdmin": true }));
    }

    #[test]
    fn put_team_limits_sends_every_limit() {
        let (client, server) = serve_once("200 OK", r#"{"maxVcpu":2,"maxLengthHours":1}"#);
        let limits = client
            .put_team_limits(
                "t1",
                &TeamLimits {
                    max_vcpu: Some(2),
                    max_ram_mb: None,
                    max_length_hours: Some(1),
                },
            )
            .unwrap();
        let request = server.join().unwrap();
        assert_eq!(request.request_line, "PUT /admin/teams/t1/limits HTTP/1.1");
        assert_eq!(
            request.body,
            json!({ "maxVcpu": 2, "maxRamMb": null, "maxLengthHours": 1 })
        );
        assert_eq!(
            (limits.max_vcpu, limits.max_ram_mb, limits.max_length_hours),
            (Some(2), None, Some(1))
        );
    }

    #[test]
    fn create_api_key_returns_the_raw_key_once() {
        let (client, server) = serve_once(
            "201 Created",
            r#"{"id":"k1","name":"ci","mask":{"prefix":"e2b_","maskedValuePrefix":"ab","maskedValueSuffix":"cdef"},"key":"e2b_abcdef"}"#,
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
            ("k1", Some("e2b_abcdef"))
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
        let (client, server) = serve_once("403 Forbidden", r#"{"code":403,"message":"forbidden"}"#);
        assert!(client.list_teams().is_err());
        server.join().unwrap();
    }
}
