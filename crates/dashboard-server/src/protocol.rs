use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum Page {
    #[default]
    Sandboxes,
    Templates,
    Snapshots,
    Volumes,
    Nodes,
}

#[derive(Serialize, Deserialize, Clone, Debug)]
pub enum AdminAction {
    Teams,
    Team(String),
    CreateTeam {
        slug: String,
        name: String,
        email: String,
    },
    UpdateTeam {
        id: String,
        name: String,
        email: String,
    },
    SetAdmin(String, bool),
    Limits {
        id: String,
        cpu: Option<u64>,
        ram: Option<u64>,
        hours: Option<u64>,
    },
    CreateKey(String, String),
    RevokeKey(String, String),
}

pub const MAX_PAGE_SIZE: u8 = 100;

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct SandboxPage {
    pub limit: u8,
    pub cursor: Option<String>,
    pub state: Option<String>,
    pub oldest: bool,
}

impl Default for SandboxPage {
    fn default() -> Self {
        Self {
            limit: MAX_PAGE_SIZE,
            cursor: None,
            state: None,
            oldest: false,
        }
    }
}

#[derive(Serialize, Deserialize, Clone, Debug)]
pub enum Request {
    Admin(AdminAction),
    List(Page),
    Sandboxes(SandboxPage),
    Sandbox(String),
    Metrics(Vec<String>),
    Start {
        template: String,
        timeout: u32,
        volume: String,
        path: String,
    },
    Timeout(String, u32),
    Pause(String),
    Resume(String),
    Capture(String, String),
    Promote(String),
    Delete(Page, String),
    Build(String, String),
    Volume(String, u64),
    Terminal(String),
    History(String),
    Logs(String),
    ServiceLogs,
    Network(String),
    Processes(String),
    Files {
        id: String,
        path: String,
        preview: bool,
    },
}

#[derive(Serialize, Deserialize, Default, Debug)]
pub struct Reply {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub log_sources: Vec<String>,
    pub rows: Vec<Value>,
    pub notice: String,
    pub endpoint: String,
    #[serde(default)]
    pub created_id: Option<String>,
    #[serde(default)]
    pub unreachable: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_token: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub total_running: Option<u64>,
}
