//! Read the local AENV service journal on the node.
use super::api::Reply;
use anyhow::{ensure, Context, Result};
use chrono::DateTime;
use serde_json::{json, Value};
use std::{process::Stdio, time::Duration};
use tokio::{io::AsyncReadExt, process::Command};

const LIMIT: usize = 200;
const MAX_BYTES: u64 = 2 * 1024 * 1024;

pub async fn read() -> Result<Reply> {
    tokio::time::timeout(Duration::from_secs(5), read_source())
        .await
        .context("Timed out reading AENV logs")?
}
async fn read_source() -> Result<Reply> {
    // Restrict the journal to units shipped by AENV. Never accept a unit or command from the UI.
    let mut child = Command::new("journalctl")
        .args([
            "--no-pager",
            "--reverse",
            "--lines=200",
            "--output=json",
            "--output-fields=MESSAGE,_SYSTEMD_UNIT,UNIT,PRIORITY",
            "--unit=aenv.service",
            "--unit=agentenv-gateway.service",
            "--unit=agentenv-scheduler.service",
        ])
        .kill_on_drop(true)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .context("journalctl unavailable on the dashboard host.")?;
    let mut bytes = Vec::new();
    child
        .stdout
        .take()
        .unwrap()
        .take(MAX_BYTES + 1)
        .read_to_end(&mut bytes)
        .await?;
    if bytes.len() as u64 > MAX_BYTES {
        child.kill().await?;
        bytes.truncate(
            bytes
                .iter()
                .rposition(|b| *b == b'\n')
                .context("Journal entry too large")?,
        );
    } else {
        ensure!(
            child.wait().await?.success(),
            "Cannot read AENV services. Check journal permissions on the dashboard host."
        );
    }
    let rows = String::from_utf8_lossy(&bytes)
        .lines()
        .take(LIMIT)
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .filter_map(|item| journal_entry(&item))
        .collect::<Vec<_>>();
    let notice = if rows.is_empty() {
        "No AENV journal entries on the dashboard host. Check service location and journal access."
    } else {
        "Dashboard host · system journal · node, gateway and scheduler"
    };
    Ok(Reply {
        rows,
        notice: notice.into(),
        ..Default::default()
    })
}

// journalctl serializes messages containing control characters as byte arrays.
fn journal_entry(item: &Value) -> Option<Value> {
    let message = match &item["MESSAGE"] {
        Value::String(s) => std::borrow::Cow::Borrowed(s.as_str()),
        Value::Array(bytes) => {
            let data = bytes
                .iter()
                .map(|n| u8::try_from(n.as_u64()?).ok())
                .collect::<Option<Vec<_>>>()?;
            std::borrow::Cow::Owned(String::from_utf8_lossy(&data).into_owned())
        }
        Value::Null if item.get("MESSAGE").is_some() => {
            std::borrow::Cow::Borrowed("Message omitted by journalctl (entry too large)")
        }
        _ => return None,
    };
    Some(entry(&message, Some(item)))
}

fn plain_text(line: &str) -> std::borrow::Cow<'_, str> {
    if !line.contains('\x1b') {
        return line.into();
    }
    let mut chars = line.chars().peekable();
    let mut clean = String::with_capacity(line.len());
    while let Some(ch) = chars.next() {
        if ch != '\x1b' {
            clean.push(ch);
        } else if chars.next_if_eq(&'[').is_some() {
            for c in chars.by_ref() {
                if ('@'..='~').contains(&c) {
                    break;
                }
            }
        }
    }
    clean.into()
}

fn entry(raw: &str, journal: Option<&Value>) -> Value {
    let clean = plain_text(raw);
    let line = clean.trim();
    let record = serde_json::from_str::<Value>(line).unwrap_or_default();
    let mut fields = record["fields"].as_object().cloned().unwrap_or_default();
    let message = fields
        .remove("message")
        .or_else(|| record.get("message").cloned())
        .or_else(|| record.get("msg").cloned())
        .unwrap_or_else(|| json!(line));
    if let Some(target) = record.get("target") {
        fields.insert("target".into(), target.clone());
    }
    let mut stamp = record
        .get("timestamp")
        .or_else(|| record.get("time"))
        .and_then(Value::as_str)
        .or_else(|| line.split_whitespace().next())
        .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
        .map(|d| d.to_rfc3339());
    let mut fallback = "info";
    if let Some(j) = journal {
        if let Some(unit) = j.get("UNIT").or_else(|| j.get("_SYSTEMD_UNIT")) {
            fields.insert("service".into(), unit.clone());
        }
        if let Some(t) = j["__REALTIME_TIMESTAMP"]
            .as_str()
            .and_then(|t| t.parse().ok())
            .and_then(DateTime::from_timestamp_micros)
        {
            stamp = Some(t.to_rfc3339());
        }
        fallback = match j["PRIORITY"].as_str() {
            Some("0" | "1" | "2" | "3") => "error",
            Some("4") => "warn",
            Some("7") => "debug",
            _ => "info",
        };
    }
    let level = record["level"]
        .as_str()
        .or_else(|| {
            line.split_whitespace().take(4).find(|word| {
                matches!(
                    *word,
                    "DEBUG" | "INFO" | "WARN" | "ERROR" | "TRACE" | "FATAL"
                )
            })
        })
        .unwrap_or(fallback)
        .to_ascii_lowercase();
    let level = match level.as_str() {
        "trace" => "debug",
        "warning" => "warn",
        "fatal" => "error",
        v => v,
    };
    for v in fields.values_mut() {
        if !v.is_string() {
            *v = json!(v.to_string());
        }
    }
    json!({"timestamp":stamp,"message":message,"level":level,"fields":fields})
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn journal_decodes_colored_bytes_and_plain_strings() {
        let bytes = "\x1b[2m2026-12-17T10:10:01Z\x1b[0m \x1b[33m WARN\x1b[0m aenv: retrying café"
            .as_bytes();
        let row =
            journal_entry(&json!({"MESSAGE":bytes,"_SYSTEMD_UNIT":"aenv.service","PRIORITY":"6"}))
                .unwrap();
        assert_eq!(
            row["message"],
            "2026-12-17T10:10:01Z  WARN aenv: retrying café"
        );
        assert_eq!(row["level"], "warn");
        assert_eq!(row["fields"]["service"], "aenv.service");
        assert_eq!(
            journal_entry(&json!({"MESSAGE":"started"})).unwrap()["message"],
            "started"
        );
        assert!(journal_entry(&json!({"MESSAGE":[256]})).is_none());
    }
    #[test]
    fn journal_retains_unit_and_structured_tracing_fields() {
        let j = json!({"_SYSTEMD_UNIT":"aenv.service","__REALTIME_TIMESTAMP":"1600000000123456","PRIORITY":"6"});
        let row = entry(
            r#"{"level":"ERROR","fields":{"message":"start failed","attempt":3},"target":"node"}"#,
            Some(&j),
        );
        assert_eq!(row["timestamp"], "2020-09-13T12:26:40.123456+00:00");
        assert_eq!(row["message"], "start failed");
        assert_eq!(row["level"], "error");
        assert_eq!(
            row["fields"],
            json!({"service":"aenv.service","attempt":"3","target":"node"})
        );
    }
}
