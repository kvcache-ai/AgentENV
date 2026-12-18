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
pub enum Request {
    List(Page),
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
    pub rows: Vec<Value>,
    pub notice: String,
    pub endpoint: String,
    #[serde(default)]
    pub created_id: Option<String>,
    #[serde(default)]
    pub unreachable: usize,
}
