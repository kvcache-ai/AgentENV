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
impl Page {
    pub fn key(self) -> &'static str {
        match self {
            Self::Sandboxes => "sandboxID",
            Self::Templates => "templateID",
            Self::Snapshots => "snapshotID",
            Self::Volumes => "volumeID",
            Self::Nodes => "id",
        }
    }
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

#[cfg(not(target_arch = "wasm32"))]
mod backend {
    use super::*;
    use crate::client::Client;
    use crate::client::{
        handle_status,
        templates::{CreateTemplateV3, StartTemplateBuildV2},
        volumes::CreateVolume,
    };
    use anyhow::Result;
    use std::collections::{HashMap, HashSet};
    use std::fmt::Write;

    pub fn valid_id(id: &str) -> Result<&str> {
        anyhow::ensure!(
            !id.is_empty()
                && !id.starts_with('-')
                && id
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"-_".contains(&b)),
            "Invalid resource identifier"
        );
        Ok(id)
    }

    fn sandboxes(client: &Client, reply: &mut Reply) -> Result<()> {
        let mut cursor = String::new();
        let mut seen = HashSet::new();
        let mut missing = 0;
        loop {
            let mut req = client
                .get("/v2/sandboxes")
                .set("x-agentenv-allow-partial", "true")
                .query("limit", "100");
            if !cursor.is_empty() {
                req = req.query("nextToken", &cursor);
            }
            let res = handle_status(req.call())?;
            missing = missing.max(
                res.header("x-agentenv-unreachable-node-count")
                    .and_then(|v| v.parse::<usize>().ok())
                    .unwrap_or(0),
            );
            cursor = res.header("x-next-token").unwrap_or("").trim().to_owned();
            reply.rows.extend(res.into_json::<Vec<Value>>()?);
            if cursor.is_empty() {
                break;
            }
            anyhow::ensure!(
                seen.insert(cursor.clone()),
                "Repeated sandbox pagination cursor"
            );
        }
        reply.unreachable = missing;
        if missing > 0 {
            write!(
                reply.notice,
                "Partial results · {missing} unreachable node(s). "
            )?;
        }
        let mut running = reply
            .rows
            .iter_mut()
            .filter(|r| r["state"] == "running")
            .collect::<Vec<_>>();
        for batch in running.chunks_mut(100) {
            let ids = batch
                .iter()
                .filter_map(|r| r["sandboxID"].as_str())
                .collect::<Vec<_>>()
                .join(",");
            let sample = handle_status(
                client
                    .get("/sandboxes/metrics")
                    .query("sandbox_ids", &ids)
                    .call(),
            )
            .and_then(|r| Ok(r.into_json::<Value>()?));
            match sample {
                Ok(data) => {
                    for row in batch {
                        row["metrics"] = data["sandboxes"]
                            [row["sandboxID"].as_str().unwrap_or_default()]
                        .clone();
                    }
                }
                Err(e) => {
                    write!(reply.notice, "Metrics unavailable · {e}")?;
                    break;
                }
            }
        }
        Ok(())
    }

    async fn browse(
        files: &crate::client::files::EnvdFilesClient,
        path: &str,
        preview: bool,
        reply: &mut Reply,
    ) -> Result<()> {
        use envd::filesystem::FileType;
        if preview {
            const LIMIT: usize = 64 * 1024;
            let info = files
                .stat(path, None)
                .await?
                .ok_or_else(|| anyhow::anyhow!("File no longer exists"))?;
            anyhow::ensure!(
                info.r#type() == FileType::File && info.symlink_target.is_none(),
                "Preview requires a regular file"
            );
            anyhow::ensure!(
                (0..=LIMIT as i64).contains(&info.size),
                "Preview limit is 64 KiB"
            );
            let mut res = files.download(path, None).await?;
            let mut data = Vec::new();
            while let Some(chunk) = res.chunk().await? {
                anyhow::ensure!(data.len() + chunk.len() <= LIMIT, "Preview limit is 64 KiB");
                data.extend_from_slice(&chunk);
            }
            anyhow::ensure!(!data.contains(&0), "Binary file");
            reply.notice = String::from_utf8(data)
                .map_err(|_| anyhow::anyhow!("Preview requires UTF-8 text"))?;
        } else {
            let mut entries = files.list_dir(path).await?;
            entries.sort_by(|a, b| {
                (a.r#type() != FileType::Directory, &a.name)
                    .cmp(&(b.r#type() != FileType::Directory, &b.name))
            });
            reply.rows = entries
                .into_iter()
                .filter(|e| !matches!(e.name.as_str(), "" | "." | "..") && !e.name.contains('/'))
                .map(|e| {
                    let kind = match e.r#type() {
                        FileType::Directory => "dir",
                        FileType::File => "file",
                        _ => "other",
                    };
                    serde_json::json!({"name":e.name,"kind":kind,"size":e.size})
                })
                .collect();
        }

        Ok(())
    }

    pub fn execute(client: &Client, request: Request) -> Result<Reply> {
        use Request::*;
        let mut reply = Reply {
            endpoint: client.base_url().into(),
            ..Default::default()
        };
        match request {
            List(page) => match page {
                Page::Sandboxes => sandboxes(client, &mut reply)?,
                Page::Nodes => {
                    reply.rows = handle_status(client.get("/nodes").call())?.into_json()?
                }
                Page::Templates => {
                    reply.rows = client
                        .list_templates()?
                        .into_iter()
                        .map(serde_json::to_value)
                        .collect::<Result<_, _>>()?
                }
                Page::Snapshots => {
                    reply.rows = client
                        .list_snapshots(None)?
                        .into_iter()
                        .map(serde_json::to_value)
                        .collect::<Result<_, _>>()?
                }
                Page::Volumes => {
                    reply.rows = client
                        .list_volumes()?
                        .into_iter()
                        .map(serde_json::to_value)
                        .collect::<Result<_, _>>()?
                }
            },
            Start {
                template,
                timeout,
                volume,
                path,
            } => {
                anyhow::ensure!(
                    !template.is_empty() && timeout > 0,
                    "Enter a template and positive timeout"
                );
                let mounts = if volume.is_empty() && path.is_empty() {
                    None
                } else {
                    anyhow::ensure!(
                        !volume.is_empty() && path.starts_with('/'),
                        "Enter a volume name and absolute mount path"
                    );
                    Some(HashMap::from([(path, volume)]))
                };
                let sandbox = client.create_sandbox(&template, Some(timeout), mounts, None)?;
                reply.notice = format!("Started {}", sandbox.sandbox_id);
                reply.created_id = Some(sandbox.sandbox_id);
            }
            Timeout(id, seconds) => {
                anyhow::ensure!(seconds > 0, "Enter a positive timeout");
                client.set_timeout(valid_id(&id)?, seconds)?;
            }
            Pause(id) => client.pause_sandbox(valid_id(&id)?)?,
            Resume(id) => {
                client.connect_sandbox(valid_id(&id)?, 300)?;
            }
            Capture(id, name) => {
                let snapshot = client
                    .create_snapshot(valid_id(&id)?, (!name.is_empty()).then_some(name.as_str()))?;
                reply.notice = format!("Captured {}", snapshot.snapshot_id);
            }
            Promote(id) => {
                handle_status(
                    client
                        .post(&format!("/snapshots/{}/promote", valid_id(&id)?))
                        .call(),
                )?;
            }
            Delete(page, id) => {
                valid_id(&id)?;
                match page {
                    Page::Sandboxes => client.delete_sandbox(&id)?,
                    Page::Volumes => client.delete_volume(&id)?,
                    Page::Templates => client.delete_template(&id)?,
                    Page::Snapshots => {
                        handle_status(client.delete(&format!("/snapshots/{id}")).call())?;
                    }
                    Page::Nodes => anyhow::bail!("Nodes are read only"),
                }
            }
            Volume(name, size_mb) => {
                anyhow::ensure!(
                    size_mb > 0 && !name.is_empty(),
                    "Enter a name and a positive size"
                );
                client.create_volume(&CreateVolume {
                    name: &name,
                    size_mb,
                    mode: None,
                    from_volume: None,
                    image: None,
                })?;
            }
            Build(name, image) => {
                anyhow::ensure!(
                    !name.is_empty() && !image.is_empty(),
                    "Enter a name and an image"
                );
                let template = client.create_template_v3(&CreateTemplateV3 {
                    name,
                    tags: vec![],
                    cpu_count: None,
                    memory_mb: None,
                    image_only: false,
                })?;
                client.start_template_build_v2(
                    valid_id(&template.template_id)?,
                    valid_id(&template.build_id)?,
                    &StartTemplateBuildV2 {
                        from_image: Some(image),
                        steps: vec![],
                        start_cmd: None,
                        ready_cmd: None,
                    },
                )?;
                reply.notice = format!("Queued build {}", template.build_id);
            }
            ServiceLogs => anyhow::bail!("Service logs are handled by the dashboard host"),
            Logs(id) => {
                #[derive(Deserialize)]
                struct LogPage {
                    logs: Vec<Value>,
                }
                let response = handle_status(
                    client
                        .get(&format!("/v2/sandboxes/{}/logs", valid_id(&id)?))
                        .query("limit", "200")
                        .call(),
                )?;
                reply.rows = response.into_json::<LogPage>()?.logs;
            }
            History(id) => {
                let start = (chrono::Utc::now().timestamp() - 900).to_string();
                reply.rows = handle_status(
                    client
                        .get(&format!("/sandboxes/{}/metrics", valid_id(&id)?))
                        .query("start", &start)
                        .call(),
                )?
                .into_json()?;
            }
            Network(id) => {
                let detail: Value =
                    handle_status(client.get(&format!("/sandboxes/{}", valid_id(&id)?)).call())?
                        .into_json()?;
                reply.rows.push(serde_json::json!({
                    "domain": detail["domain"],
                    "allowInternetAccess": detail["allowInternetAccess"],
                    "allowOut": detail["network"]["allowOut"],
                    "denyOut": detail["network"]["denyOut"]
                }));
            }
            Processes(id) => {
                use envd::process::{ListRequest, ListResponse};
                let detail = client.get_sandbox(valid_id(&id)?)?;
                let transport = client.transport(&id, detail.envd_access_token.as_deref())?;
                let list: ListResponse = tokio::runtime::Handle::current().block_on(async {
                    tokio::time::timeout(
                        std::time::Duration::from_secs(10),
                        transport.unary("List", ListRequest {}),
                    )
                    .await?
                })?;
                for process in list.processes {
                    // Keep the guest environment and arguments on the bridge.
                    let command = process.config.map(|c| c.cmd);
                    reply
                        .rows
                        .push(serde_json::json!({"pid":process.pid,"command":command}));
                }
            }
            Files { id, path, preview } => {
                valid_id(&id)?;
                anyhow::ensure!(
                    path.starts_with('/')
                        && !path.contains('\0')
                        && !path.split('/').any(|s| s == ".."),
                    "Invalid guest path"
                );
                // The dashboard executes requests on Tokio's blocking pool.
                let files = client.files(&id)?;
                tokio::runtime::Handle::current().block_on(async {
                    tokio::time::timeout(
                        std::time::Duration::from_secs(15),
                        browse(&files, &path, preview, &mut reply),
                    )
                    .await?
                })?;
            }
            Terminal(_) => anyhow::bail!("Expected a terminal connection"),
        }
        Ok(reply)
    }
}
#[cfg(not(target_arch = "wasm32"))]
pub use backend::*;
