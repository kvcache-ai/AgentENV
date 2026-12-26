//! Guest metadata (MMDS V2 compatible) handler and node-side responder.
use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::Ipv4Addr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use anyhow::{bail, ensure, Context, Result};
use serde_json::Value;

use crate::sandbox::guest_metadata::GuestMetadata;
use crate::sandbox::network::NetworkAddressPlan;
use crate::types::ImageConfigs;

pub(crate) const METADATA_SIZE_LIMIT: usize = 1_048_576;
pub(crate) const METADATA_ADDRESS: &str = "169.254.169.254";
pub(crate) const MAX_TOKEN_TTL_SECS: i64 = 21_600;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct MetadataReply {
    pub(crate) status: u16,
    pub(crate) content_type: &'static str,
    pub(crate) body: Vec<u8>,
}

impl MetadataReply {
    fn text(status: u16, body: impl Into<String>) -> Self {
        Self {
            status,
            content_type: "text/plain",
            body: body.into().into_bytes(),
        }
    }

    fn json(status: u16, body: &Value) -> Result<Self> {
        Ok(Self {
            status,
            content_type: "application/json",
            body: serde_json::to_vec(body)?,
        })
    }
}

pub(crate) struct MetadataHandler {
    document: Value,
    document_bytes: Vec<u8>,
    image_configs: Vec<u8>,
    tokens: HashMap<String, Instant>,
}

impl MetadataHandler {
    pub(crate) fn new(
        metadata: &GuestMetadata,
        image_configs: Option<&ImageConfigs>,
    ) -> Result<Self> {
        let mut document = serde_json::to_value(metadata)?;
        if let Some(configs) = image_configs {
            if !configs.is_empty() {
                document["imageConfigs"] = configs.to_value();
            }
        }
        Self::from_document(document)
    }

    pub(crate) fn from_document(document: Value) -> Result<Self> {
        let document_bytes = serde_json::to_vec(&document)?;
        ensure!(
            document_bytes.len() <= METADATA_SIZE_LIMIT,
            "metadata document is {} bytes, exceeds {METADATA_SIZE_LIMIT}",
            document_bytes.len()
        );
        let image_configs = match document.get("imageConfigs") {
            Some(value) => serde_json::to_vec(value)?,
            None => Vec::new(),
        };
        Ok(Self {
            document,
            document_bytes,
            image_configs,
            tokens: HashMap::new(),
        })
    }

    pub(crate) fn document_len(&self) -> usize {
        self.document_bytes.len()
    }

    pub(crate) fn handle(
        &mut self,
        method: &str,
        path: &str,
        headers: &[(String, String)],
        now: Instant,
    ) -> MetadataReply {
        let path = path.split('?').next().unwrap_or(path);
        let header = |name: &str| {
            headers
                .iter()
                .find(|(key, _)| key.eq_ignore_ascii_case(name))
                .map(|(_, value)| value.as_str())
        };
        if method == "PUT" && path == "/latest/api/token" {
            if header("x-forwarded-for").is_some() {
                return MetadataReply::text(403, "forbidden");
            }
            let Some(ttl) = header("x-metadata-token-ttl-seconds") else {
                return MetadataReply::text(400, "missing ttl");
            };
            let Ok(ttl) = ttl.trim().parse::<i64>() else {
                return MetadataReply::text(400, "invalid ttl");
            };
            if !(1..=MAX_TOKEN_TTL_SECS).contains(&ttl) {
                return MetadataReply::text(400, "invalid ttl");
            }
            let token = uuid::Uuid::new_v4().simple().to_string();
            self.tokens
                .insert(token.clone(), now + Duration::from_secs(ttl as u64));
            return MetadataReply::text(200, token);
        }
        if method != "GET" {
            return MetadataReply::text(404, "not found");
        }
        let Some(token) = header("x-metadata-token") else {
            return MetadataReply::text(401, "unauthorized");
        };
        let valid = self.tokens.get(token).is_some_and(|expires| *expires > now);
        if !valid {
            return MetadataReply::text(401, "unauthorized");
        }
        let accept_json = header("accept")
            .is_some_and(|accept| accept.to_ascii_lowercase().contains("application/json"));
        if path == "/" {
            return MetadataReply {
                status: 200,
                content_type: "application/json",
                body: self.document_bytes.clone(),
            };
        }
        if path == "/imageConfigs" {
            if self.image_configs.is_empty() {
                return MetadataReply::text(404, "not found");
            }
            return MetadataReply {
                status: 200,
                content_type: "application/json",
                body: self.image_configs.clone(),
            };
        }
        let mut current = &self.document;
        for segment in path.trim_start_matches('/').split('/') {
            if segment.is_empty() {
                continue;
            }
            let next = match current {
                Value::Object(map) => map.get(segment),
                Value::Array(array) => segment.parse::<usize>().ok().and_then(|i| array.get(i)),
                _ => None,
            };
            let Some(next) = next else {
                return MetadataReply::text(404, "not found");
            };
            current = next;
        }
        if accept_json || current.is_object() || current.is_array() {
            match MetadataReply::json(200, current) {
                Ok(reply) => reply,
                Err(_) => MetadataReply::text(500, "serialize error"),
            }
        } else {
            match current {
                Value::String(text) => MetadataReply::text(200, text.clone()),
                Value::Number(number) => MetadataReply::text(200, number.to_string()),
                Value::Bool(value) => MetadataReply::text(200, value.to_string()),
                Value::Null => MetadataReply::text(404, "not found"),
                _ => MetadataReply::text(500, "unsupported value"),
            }
        }
    }
}

/// iptables rule arguments redirecting guest metadata traffic to the responder.
pub(crate) fn redirect_rule_args(vm_ip: Ipv4Addr, port: u16, insert: bool) -> Vec<String> {
    let action = if insert { "-I" } else { "-D" };
    let mut args = vec![
        "-t".to_string(),
        "nat".to_string(),
        action.to_string(),
        "PREROUTING".to_string(),
    ];
    if insert {
        args.push("1".to_string());
    }
    args.extend([
        "-i".to_string(),
        "tap0".to_string(),
        "-s".to_string(),
        format!("{vm_ip}/32"),
        "-d".to_string(),
        format!("{METADATA_ADDRESS}/32"),
        "-p".to_string(),
        "tcp".to_string(),
        "--dport".to_string(),
        "80".to_string(),
        "-j".to_string(),
        "REDIRECT".to_string(),
        "--to-ports".to_string(),
        port.to_string(),
    ]);
    args
}

pub(crate) struct MetadataResponder {
    stop: Arc<AtomicBool>,
    thread: Option<JoinHandle<Result<()>>>,
}

impl MetadataResponder {
    pub(crate) fn start(namespace: PathBuf, mut handler: MetadataHandler) -> Result<Self> {
        ensure!(
            handler.document_len() <= METADATA_SIZE_LIMIT,
            "metadata too large"
        );
        let stop = Arc::new(AtomicBool::new(false));
        let stop_thread = Arc::clone(&stop);
        let ns_for_thread = namespace;
        let (ready_tx, ready_rx) = mpsc::channel::<Result<()>>();
        let thread = std::thread::Builder::new()
            .name("sv-metadata".into())
            .spawn(move || -> Result<()> {
                let ns = std::fs::File::open(&ns_for_thread).context("open metadata netns")?;
                nix::sched::setns(&ns, nix::sched::CloneFlags::CLONE_NEWNET)
                    .context("enter metadata netns")?;
                let plan = NetworkAddressPlan::from_config(
                    &crate::cfg::ConfigManager::global_config().network,
                )?;
                let tap_ip = plan.tap_ip();
                let vm_ip = plan.vm_ip();
                let listener = std::net::TcpListener::bind((tap_ip, 0))
                    .context("bind StratoVirt metadata responder")?;
                listener.set_nonblocking(true)?;
                let port = listener.local_addr()?.port();
                install_rule(&vm_ip, port, true)?;
                let _ = ready_tx.send(Ok(()));
                while !stop_thread.load(Ordering::Acquire) {
                    match listener.accept() {
                        Ok((mut stream, peer)) => {
                            if peer.ip() != std::net::IpAddr::V4(vm_ip) {
                                continue;
                            }
                            let _ = stream.set_read_timeout(Some(Duration::from_secs(1)));
                            let _ = stream.set_nonblocking(false);
                            let _ = serve_connection(&mut stream, &mut handler);
                        }
                        Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                            std::thread::sleep(Duration::from_millis(5));
                        }
                        Err(error) => {
                            let _ = remove_rule(&vm_ip, port);
                            return Err(error).context("accept metadata connection");
                        }
                    }
                }
                remove_rule(&vm_ip, port)?;
                Ok(())
            })?;
        match ready_rx.recv_timeout(Duration::from_secs(5)) {
            Ok(Ok(())) => Ok(Self {
                stop,
                thread: Some(thread),
            }),
            Ok(Err(error)) => {
                let _ = thread.join();
                Err(error)
            }
            Err(_) => {
                stop.store(true, Ordering::Release);
                let _ = thread.join();
                bail!("timed out starting StratoVirt metadata responder")
            }
        }
    }

    pub(crate) async fn stop(mut self) -> Result<()> {
        self.stop.store(true, Ordering::Release);
        if let Some(thread) = self.thread.take() {
            thread
                .join()
                .map_err(|_| anyhow::anyhow!("metadata responder panicked"))??;
        }
        Ok(())
    }
}

impl Drop for MetadataResponder {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

pub(crate) fn install_rule(vm_ip: &Ipv4Addr, port: u16, insert: bool) -> Result<()> {
    let args = redirect_rule_args(*vm_ip, port, insert);
    let output = crate::privileges::run_with_scoped_capabilities(
        &[crate::privileges::CAP_NET_ADMIN],
        || {
            std::process::Command::new("iptables")
                .args(&args)
                .output()
                .context("run iptables for metadata redirect")
        },
    )?;
    ensure!(
        output.status.success(),
        "iptables metadata rule failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    Ok(())
}

fn remove_rule(vm_ip: &Ipv4Addr, port: u16) -> Result<()> {
    install_rule(vm_ip, port, false)
}

fn serve_connection(stream: &mut std::net::TcpStream, handler: &mut MetadataHandler) -> Result<()> {
    let mut buffer = [0u8; 16 * 1024];
    let n = stream.read(&mut buffer)?;
    if n == 0 {
        return Ok(());
    }
    let request = String::from_utf8_lossy(&buffer[..n]);
    let mut lines = request.lines();
    let request_line = lines.next().unwrap_or_default();
    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or_default();
    let path = parts.next().unwrap_or("/");
    let headers = lines
        .filter_map(|line| {
            line.split_once(':')
                .map(|(k, v)| (k.trim().to_string(), v.trim().to_string()))
        })
        .collect::<Vec<_>>();
    let reply = handler.handle(method, path, &headers, Instant::now());
    let reason = match reply.status {
        200 => "OK",
        400 => "Bad Request",
        401 => "Unauthorized",
        403 => "Forbidden",
        404 => "Not Found",
        _ => "Error",
    };
    write!(
        stream,
        "HTTP/1.1 {} {}\r\nContent-Type: {}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        reply.status,
        reason,
        reply.content_type,
        reply.body.len()
    )?;
    stream.write_all(&reply.body)?;
    stream.flush()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn headers(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    fn handler() -> MetadataHandler {
        let mut configs = ImageConfigs::new();
        configs.add(Some("data"), "/mnt/data", json!({"Env": ["DATA=1"]}));
        configs.add(None::<String>, "/", json!({"Cmd": ["/bin/sh"]}));
        let mut extra = serde_json::Map::new();
        extra.insert("imageConfigs".into(), configs.to_value());
        let metadata = GuestMetadata::new(
            crate::types::SandboxId::from_uuid(uuid::Uuid::from_u128(1)),
            "snap-1",
        )
        .with_extra(extra);
        MetadataHandler::new(&metadata, Some(&configs)).unwrap()
    }

    #[test]
    fn vmm_stratovirt_metadata_token_root_and_image_configs() {
        let mut h = handler();
        let now = Instant::now();
        let reply = h.handle(
            "PUT",
            "/latest/api/token",
            &headers(&[("X-Metadata-Token-Ttl-Seconds", "60")]),
            now,
        );
        assert_eq!(reply.status, 200);
        let token = String::from_utf8(reply.body.clone()).unwrap();
        assert!(!token.starts_with('"'));
        let auth = headers(&[("x-metadata-token", token.as_str())]);
        let root = h.handle("GET", "/", &auth, now);
        assert_eq!(root.status, 200);
        let body: Value = serde_json::from_slice(&root.body).unwrap();
        assert_eq!(body["instanceID"], "00000000-0000-0000-0000-000000000001");
        let configs = h.handle(
            "GET",
            "/imageConfigs",
            &headers(&[
                ("x-metadata-token", token.as_str()),
                ("Accept", "application/json"),
            ]),
            now,
        );
        assert_eq!(configs.status, 200);
        let array: Value = serde_json::from_slice(&configs.body).unwrap();
        assert!(array.is_array());
        assert_eq!(array[0]["driveId"], "data");
        let leaf = h.handle("GET", "/envID", &auth, now);
        assert_eq!(leaf.status, 200);
        assert_eq!(leaf.body, b"snap-1");
    }

    #[test]
    fn vmm_stratovirt_metadata_rejects_bad_tokens_and_ttl() {
        let mut h = handler();
        let now = Instant::now();
        assert_eq!(
            h.handle(
                "PUT",
                "/latest/api/token",
                &headers(&[
                    ("X-Forwarded-For", "10.0.0.1"),
                    ("X-Metadata-Token-Ttl-Seconds", "60")
                ]),
                now
            )
            .status,
            403
        );
        for ttl in ["0", "21601", "abc", ""] {
            assert_eq!(
                h.handle(
                    "PUT",
                    "/latest/api/token",
                    &headers(&[("X-Metadata-Token-Ttl-Seconds", ttl)]),
                    now
                )
                .status,
                400
            );
        }
        let token = String::from_utf8(
            h.handle(
                "PUT",
                "/latest/api/token",
                &headers(&[("X-Metadata-Token-Ttl-Seconds", "1")]),
                now,
            )
            .body,
        )
        .unwrap();
        assert_eq!(
            h.handle(
                "GET",
                "/",
                &headers(&[("x-metadata-token", "foreign")]),
                now
            )
            .status,
            401
        );
        assert_eq!(h.handle("GET", "/", &headers(&[]), now).status, 401);
        assert_eq!(
            h.handle(
                "GET",
                "/",
                &headers(&[("x-metadata-token", token.as_str())]),
                now + Duration::from_secs(2)
            )
            .status,
            401
        );
    }

    #[test]
    fn vmm_stratovirt_metadata_size_limit_and_rule_builder() {
        let mut document = json!({"instanceID": "x"});
        document["big"] = Value::String("a".repeat(METADATA_SIZE_LIMIT));
        assert!(MetadataHandler::from_document(document).is_err());
        let args = redirect_rule_args("169.254.0.21".parse().unwrap(), 45678, true);
        assert_eq!(&args[..4], ["-t", "nat", "-I", "PREROUTING"]);
        assert_eq!(args[4], "1");
        assert_eq!(
            &args[5..],
            [
                "-i",
                "tap0",
                "-s",
                "169.254.0.21/32",
                "-d",
                "169.254.169.254/32",
                "-p",
                "tcp",
                "--dport",
                "80",
                "-j",
                "REDIRECT",
                "--to-ports",
                "45678"
            ]
        );
        let delete = redirect_rule_args("169.254.0.21".parse().unwrap(), 45678, false);
        assert_eq!(&delete[..4], ["-t", "nat", "-D", "PREROUTING"]);
    }
}
