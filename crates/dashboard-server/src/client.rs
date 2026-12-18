// Share the typed node requests with aenv. The dashboard always gets the
// upstream from the node listener and credentials from the browser.
#[allow(dead_code)]
#[path = "../../aenv/src/client/files.rs"]
pub mod files;
#[allow(dead_code)]
#[path = "../../aenv/src/client/sandboxes.rs"]
pub mod sandboxes;
#[allow(dead_code)]
#[path = "../../aenv/src/client/snapshots.rs"]
pub mod snapshots;
#[allow(dead_code)]
#[path = "../../aenv/src/client/templates.rs"]
pub mod templates;
#[allow(dead_code)]
#[path = "../../aenv/src/client/volumes.rs"]
pub mod volumes;
use crate::grpc::Transport;
use anyhow::{anyhow, Result};
use std::time::Duration;
use ureq::Agent;

#[derive(Clone)]
pub struct Client {
    agent: Agent,
    base: String,
    api_key: String,
}

impl Client {
    pub fn base_url(&self) -> &str {
        &self.base
    }

    pub fn new(url: &str, api_key: &str) -> Result<Self> {
        let base = url.trim_end_matches('/').to_string();
        let agent = ureq::AgentBuilder::new()
            .timeout_connect(Duration::from_secs(5))
            .timeout(Duration::from_secs(120))
            .build();
        Ok(Self {
            agent,
            base,
            api_key: api_key.to_string(),
        })
    }

    pub fn transport(
        &self,
        sandbox_id: &str,
        envd_access_token: Option<&str>,
    ) -> Result<Transport> {
        Transport::new(&self.base, sandbox_id, envd_access_token)
    }

    fn url(&self, path: &str) -> String {
        format!("{}{}", self.base, path)
    }

    pub fn get(&self, path: &str) -> ureq::Request {
        self.agent
            .get(&self.url(path))
            .set("X-API-Key", &self.api_key)
    }

    pub fn post(&self, path: &str) -> ureq::Request {
        self.agent
            .post(&self.url(path))
            .set("X-API-Key", &self.api_key)
    }

    pub fn delete(&self, path: &str) -> ureq::Request {
        self.agent
            .delete(&self.url(path))
            .set("X-API-Key", &self.api_key)
    }
}

pub fn handle_status(resp: Result<ureq::Response, ureq::Error>) -> Result<ureq::Response> {
    match resp {
        Ok(response) => Ok(response),
        Err(ureq::Error::Status(code, response)) => {
            let error = response
                .into_json::<serde_json::Value>()
                .unwrap_or_default();
            Err(anyhow!(
                "HTTP {code}: {}",
                error["message"].as_str().unwrap_or("Request failed")
            ))
        }
        Err(ureq::Error::Transport(error)) => Err(error.into()),
    }
}
