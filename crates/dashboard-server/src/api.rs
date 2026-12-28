use crate::client::Client;
use crate::client::{
    handle_status,
    templates::{CreateTemplateV3, StartTemplateBuildV2},
    volumes::CreateVolume,
};
pub use crate::protocol::*;
use anyhow::Result;
use serde::Deserialize;
use serde_json::Value;
use std::collections::HashMap;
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

fn sandboxes(
    client: &Client,
    reply: &mut Reply,
    limit: u8,
    cursor: Option<&str>,
    state: Option<&str>,
    oldest: bool,
) -> Result<()> {
    anyhow::ensure!((1..=100).contains(&limit), "Invalid page size");
    let mut req = client
        .get("/v2/sandboxes")
        .set("x-agentenv-allow-partial", "true")
        .query("limit", &limit.to_string())
        .query("order", if oldest { "asc" } else { "desc" });
    if let Some(token) = cursor {
        req = req.query("nextToken", token);
    }
    if let Some(state) = state {
        anyhow::ensure!(matches!(state, "running" | "paused"), "Invalid state");
        req = req.query("state", state);
    }
    let res = handle_status(req.call())?;
    reply.unreachable = res
        .header("x-agentenv-unreachable-node-count")
        .and_then(|v| v.parse().ok())
        .unwrap_or_default();
    if reply.unreachable > 0 {
        write!(
            reply.notice,
            "Partial results · {} unreachable node(s). ",
            reply.unreachable
        )?;
    } else {
        reply.total_running = res.header("x-total-running").and_then(|v| v.parse().ok());
    }
    reply.next_token = res
        .header("x-next-token")
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_owned);
    anyhow::ensure!(
        cursor.is_none() || reply.next_token.as_deref() != cursor,
        "Repeated sandbox pagination cursor"
    );
    reply.rows = res.into_json()?;
    anyhow::ensure!(
        reply.rows.len() <= usize::from(limit),
        "Oversized sandbox page"
    );
    attach_metrics(client, reply)
}

fn sandbox(client: &Client, reply: &mut Reply, id: &str) -> Result<()> {
    let response = client.get(&format!("/sandboxes/{}", valid_id(id)?)).call();
    if matches!(response, Err(ureq::Error::Status(404, _))) {
        return Ok(());
    }
    let detail: Value = handle_status(response)?.into_json()?;
    // The detail endpoint also returns guest credentials. Only expose inventory fields.
    let mut row = serde_json::Map::new();
    for field in [
        "sandboxID",
        "templateID",
        "alias",
        "metadata",
        "state",
        "cpuCount",
        "memoryMB",
        "diskSizeMB",
        "startedAt",
        "endAt",
        "expiresAt",
    ] {
        if let Some(value) = detail.get(field) {
            row.insert(field.into(), value.clone());
        }
    }
    reply.rows.push(Value::Object(row));
    attach_metrics(client, reply)
}

fn attach_metrics(client: &Client, reply: &mut Reply) -> Result<()> {
    let ids = reply
        .rows
        .iter()
        .filter(|r| r["state"] == "running")
        .filter_map(|r| r["sandboxID"].as_str())
        .collect::<Vec<_>>();
    if ids.is_empty() {
        return Ok(());
    }
    let sample = handle_status(
        client
            .get("/sandboxes/metrics")
            .query("sandbox_ids", &ids.join(","))
            .call(),
    )
    .and_then(|r| Ok(r.into_json::<Value>()?));
    match sample {
        Ok(data) => {
            for row in &mut reply.rows {
                if row["state"] == "running" {
                    row["metrics"] =
                        data["sandboxes"][row["sandboxID"].as_str().unwrap_or_default()].clone();
                }
            }
        }
        Err(e) => write!(reply.notice, "Metrics unavailable · {e}")?,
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
        reply.notice =
            String::from_utf8(data).map_err(|_| anyhow::anyhow!("Preview requires UTF-8 text"))?;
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

fn manage(client: &Client, action: AdminAction, reply: &mut Reply) -> Result<()> {
    use crate::client::teams::TeamLimitsPatch;
    match action {
        AdminAction::Teams => {
            reply.rows = client
                .list_teams()?
                .into_iter()
                .map(serde_json::to_value)
                .collect::<Result<_, _>>()?
        }
        AdminAction::Team(id) => {
            let id = valid_id(&id)?;
            let team = client.get_team(id)?;
            let limits = client.get_team_limits(id)?.limits;
            let keys = client.list_api_keys(id)?;
            reply
                .rows
                .push(serde_json::json!({"team":team, "limits":limits, "keys":keys}));
        }
        AdminAction::CreateTeam { slug, name, email } => {
            let team = client.create_team(&slug, &name, Some(&email))?;
            reply.notice = format!("Created team {}", team.slug);
            reply.created_id = Some(team.team_id);
        }
        AdminAction::UpdateTeam { id, name, email } => {
            client.update_team(valid_id(&id)?, Some(&name), Some(&email))?;
        }
        AdminAction::SetAdmin(id, admin) => {
            if admin {
                client.promote_team(valid_id(&id)?)?;
            } else {
                client.demote_team(valid_id(&id)?)?;
            }
        }
        AdminAction::Limits {
            id,
            cpu,
            ram,
            hours,
        } => {
            client.update_team_limits(
                valid_id(&id)?,
                &TeamLimitsPatch {
                    max_vcpu: cpu,
                    max_ram_mb: ram,
                    max_length_hours: hours,
                },
            )?;
        }
        AdminAction::CreateKey(id, name) => {
            let key = client.create_api_key(valid_id(&id)?, &name)?;
            reply.rows.push(serde_json::json!({"key":key.key.ok_or_else(||anyhow::anyhow!("Missing new API key"))?}));
        }
        AdminAction::RevokeKey(id, key) => {
            client.delete_api_key(valid_id(&id)?, valid_id(&key)?)?
        }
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
        Admin(action) => manage(client, action, &mut reply)?,
        Sandboxes {
            limit,
            cursor,
            state,
            oldest,
        } => sandboxes(
            client,
            &mut reply,
            limit,
            cursor.as_deref(),
            state.as_deref(),
            oldest,
        )?,
        Sandbox(id) => sandbox(client, &mut reply, &id)?,
        Metrics(ids) => {
            anyhow::ensure!(ids.len() <= 100, "Too many sandbox IDs");
            for id in ids {
                reply
                    .rows
                    .push(serde_json::json!({"sandboxID":valid_id(&id)?,"state":"running"}));
            }
            attach_metrics(client, &mut reply)?;
        }
        List(page) => match page {
            Page::Sandboxes => sandboxes(client, &mut reply, 50, None, None, false)?,
            Page::Nodes => reply.rows = handle_status(client.get("/nodes").call())?.into_json()?,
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
