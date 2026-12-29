//! Recent AENV service logs that work in systemd, Docker and Kubernetes.
//!
//! The node's own tracing events are captured in a bounded in-memory ring
//! buffer. Additional service logs can be read from files configured with
//! `AENV_SERVICE_LOG_FILES` (for example log files mounted into a container or
//! pod). No host init system or subprocess is required.
use super::api::Reply;
use anyhow::{bail, Context, Result};
use chrono::{DateTime, Utc};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, VecDeque},
    fs::File,
    io::{Read, Seek, SeekFrom},
    path::{Path, PathBuf},
    sync::{Mutex, OnceLock},
    time::Duration,
};
use tracing::{
    field::{Field, Visit},
    Event, Subscriber,
};
use tracing_subscriber::layer::{Context as LayerContext, Layer};

const LIMIT: usize = 200;
const MAX_BYTES: usize = 2 * 1024 * 1024;
const FILES_ENV: &str = "AENV_SERVICE_LOG_FILES";
const NODE_SERVICE: &str = "node";

#[derive(Clone, Debug)]
struct Record {
    at: Option<DateTime<Utc>>,
    level: String,
    message: String,
    fields: BTreeMap<String, String>,
}

impl Record {
    fn size(&self) -> usize {
        self.message.len()
            + self
                .fields
                .iter()
                .map(|(key, value)| key.len() + value.len() + 4)
                .sum::<usize>()
            + 64
    }

    fn into_value(self) -> Value {
        json!({
            "timestamp": self.at.map(|at| at.to_rfc3339_opts(chrono::SecondsFormat::Micros, true)),
            "level": self.level,
            "message": self.message,
            "fields": self.fields,
        })
    }
}

#[derive(Default)]
struct Buffer {
    entries: VecDeque<Record>,
    bytes: usize,
}

impl Buffer {
    fn push(&mut self, record: Record) {
        let size = record.size();
        if size > MAX_BYTES {
            return;
        }
        while !self.entries.is_empty()
            && (self.entries.len() >= LIMIT || self.bytes + size > MAX_BYTES)
        {
            if let Some(old) = self.entries.pop_front() {
                self.bytes = self.bytes.saturating_sub(old.size());
            }
        }
        self.bytes += size;
        self.entries.push_back(record);
    }

    #[cfg(test)]
    fn clear(&mut self) {
        self.entries.clear();
        self.bytes = 0;
    }
}

static BUFFER: OnceLock<Mutex<Buffer>> = OnceLock::new();

fn buffer() -> &'static Mutex<Buffer> {
    BUFFER.get_or_init(Default::default)
}

/// Tracing layer that records node events for the dashboard's log view.
pub struct LogLayer;

impl<S: Subscriber> Layer<S> for LogLayer {
    fn on_event(&self, event: &Event<'_>, _ctx: LayerContext<'_, S>) {
        let mut visitor = EventFields::default();
        event.record(&mut visitor);
        let mut fields = visitor.fields;
        fields.insert("service".into(), NODE_SERVICE.into());
        fields.insert("target".into(), event.metadata().target().to_owned());
        let record = Record {
            at: Some(Utc::now()),
            level: level_name(*event.metadata().level()).into(),
            message: visitor
                .message
                .unwrap_or_else(|| event.metadata().name().to_owned()),
            fields,
        };
        buffer().lock().unwrap().push(record);
    }
}

fn level_name(level: tracing::Level) -> &'static str {
    match level {
        tracing::Level::TRACE | tracing::Level::DEBUG => "debug",
        tracing::Level::INFO => "info",
        tracing::Level::WARN => "warn",
        tracing::Level::ERROR => "error",
    }
}

#[derive(Default)]
struct EventFields {
    message: Option<String>,
    fields: BTreeMap<String, String>,
}

impl EventFields {
    fn insert(&mut self, name: &str, value: String) {
        if name == "message" {
            self.message = Some(value);
        } else {
            self.fields.insert(name.to_owned(), value);
        }
    }
}

impl Visit for EventFields {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        self.insert(field.name(), format!("{value:?}"));
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        self.insert(field.name(), value.to_owned());
    }

    fn record_error(&mut self, field: &Field, value: &(dyn std::error::Error + 'static)) {
        self.insert(field.name(), value.to_string());
    }
}

pub async fn read() -> Result<Reply> {
    tokio::time::timeout(
        Duration::from_secs(5),
        tokio::task::spawn_blocking(read_sources),
    )
    .await
    .context("Timed out reading AENV logs")?
    .context("AENV log reader failed")?
}

fn read_sources() -> Result<Reply> {
    let mut records = {
        let guard = buffer().lock().unwrap();
        guard.entries.iter().cloned().collect::<Vec<_>>()
    };
    let sources = parse_file_sources(&std::env::var(FILES_ENV).unwrap_or_default())?;
    let mut labels = Vec::new();
    let mut warnings = Vec::new();
    let mut budget = MAX_BYTES;
    for (index, (name, path)) in sources.iter().enumerate() {
        labels.push(name.clone());
        if budget == 0 {
            warnings.push(format!("{name} skipped: byte limit reached"));
            continue;
        }
        let share = (budget / (sources.len() - index)).max(1);
        match read_tail(path, share) {
            Ok(tail) => {
                budget = budget.saturating_sub(tail.used);
                let text = String::from_utf8_lossy(&tail.bytes);
                for line in text.lines() {
                    if let Some(record) = parse_line(line, name, tail.modified) {
                        records.push(record);
                    }
                }
            }
            Err(error) => warnings.push(format!("{name} log unavailable: {error:#}")),
        }
    }
    // Share the window between sources so a busy node cannot hide a quiet
    // service. Give unused slots back to the other sources.
    records.sort_by_key(|record| std::cmp::Reverse(record.at));
    if records.len() > LIMIT && !sources.is_empty() {
        let mut counts = BTreeMap::new();
        let mut ranked = records
            .into_iter()
            .map(|record| {
                let count = counts.entry(record.fields["service"].clone()).or_insert(0);
                *count += 1;
                (*count, record)
            })
            .collect::<Vec<_>>();
        ranked.sort_by_key(|(rank, _)| *rank);
        records = ranked
            .into_iter()
            .take(LIMIT)
            .map(|(_, record)| record)
            .collect();
        records.sort_by_key(|record| std::cmp::Reverse(record.at));
    }
    let rows = records
        .into_iter()
        .map(Record::into_value)
        .collect::<Vec<_>>();
    let mut notice = if labels.is_empty() {
        "Node log buffer · set AENV_SERVICE_LOG_FILES for other services".to_owned()
    } else {
        format!("Node log buffer · {}", labels.join(", "))
    };
    for warning in warnings {
        notice.push_str(" · ");
        notice.push_str(&warning);
    }
    if rows.is_empty() {
        notice = format!("No recent AENV logs · {notice}");
    }
    Ok(Reply {
        log_sources: labels,
        rows,
        notice,
        ..Default::default()
    })
}

fn parse_file_sources(raw: &str) -> Result<Vec<(String, PathBuf)>> {
    let mut sources = Vec::new();
    for entry in raw.split(',') {
        let entry = entry.trim();
        if entry.is_empty() {
            continue;
        }
        let Some((name, path)) = entry.split_once('=') else {
            bail!("Invalid {FILES_ENV} entry {entry:?}: expected name=/path/to/file");
        };
        let name = name.trim();
        let path = path.trim();
        if name.is_empty()
            || !name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
        {
            bail!("Invalid {FILES_ENV} service name {name:?}");
        }
        if path.is_empty() || !path.starts_with('/') || path.contains('\0') {
            bail!("Invalid {FILES_ENV} path {path:?}: expected an absolute path");
        }
        sources.push((name.to_owned(), PathBuf::from(path)));
    }
    Ok(sources)
}

struct Tail {
    bytes: Vec<u8>,
    modified: Option<DateTime<Utc>>,
    used: usize,
}

fn read_tail(path: &Path, budget: usize) -> Result<Tail> {
    let mut file = File::open(path).with_context(|| format!("cannot open {}", path.display()))?;
    let metadata = file.metadata()?;
    let modified = metadata.modified().ok().map(DateTime::<Utc>::from);
    let len = metadata.len();
    let take = usize::try_from(len.min(budget as u64)).unwrap_or(budget);
    let truncated = len > take as u64;
    if truncated {
        file.seek(SeekFrom::Start(len - take as u64))?;
    }
    let mut bytes = Vec::with_capacity(take);
    file.by_ref().take(take as u64).read_to_end(&mut bytes)?;
    if truncated {
        // Drop the partial first line of a tail read.
        match bytes.iter().position(|byte| *byte == b'\n') {
            Some(pos) => {
                bytes.drain(..=pos);
            }
            None => bytes.clear(),
        }
    }
    Ok(Tail {
        bytes,
        modified,
        used: take,
    })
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

fn is_level_word(word: &str) -> bool {
    matches!(
        word.to_ascii_uppercase().as_str(),
        "DEBUG" | "INFO" | "WARN" | "ERROR" | "TRACE" | "FATAL"
    )
}

fn normalize_level(level: &str) -> String {
    match level.to_ascii_lowercase().as_str() {
        "trace" => "debug".into(),
        "warning" => "warn".into(),
        "fatal" | "panic" | "dpanic" | "err" => "error".into(),
        value => value.to_owned(),
    }
}

fn parse_line(raw: &str, service: &str, fallback: Option<DateTime<Utc>>) -> Option<Record> {
    let clean = plain_text(raw);
    let line = clean.trim();
    if line.is_empty() {
        return None;
    }
    let record: Value = serde_json::from_str(line).unwrap_or_default();
    let mut fields = record["fields"].as_object().cloned().unwrap_or_default();
    let message = fields
        .remove("message")
        .or_else(|| record.get("message").cloned())
        .or_else(|| record.get("msg").cloned())
        .unwrap_or_else(|| json!(line));
    let mut message = match message {
        Value::String(text) => text,
        other => other.to_string(),
    };
    if let Some(target) = record.get("target") {
        fields.insert("target".into(), target.clone());
    }
    let timestamp = |stamp: &str| {
        DateTime::parse_from_rfc3339(stamp)
            .ok()
            .map(|stamp| stamp.with_timezone(&Utc))
    };
    let mut at = ["timestamp", "time", "ts"]
        .iter()
        .find_map(|key| record.get(*key).and_then(Value::as_str).and_then(timestamp));
    let level = record
        .get("level")
        .and_then(Value::as_str)
        .or_else(|| {
            line.split_whitespace()
                .take(4)
                .find(|word| is_level_word(word))
        })
        .unwrap_or("info");
    let level = normalize_level(level);
    // Avoid repeating a plain tracing line's prefix in the rendered message.
    if !record.is_object() {
        if let Some((time, rest)) = line
            .split_once(char::is_whitespace)
            .and_then(|(stamp, rest)| Some((timestamp(stamp)?, rest.trim_start())))
        {
            at = Some(time);
            let body = match rest.split_once(char::is_whitespace) {
                Some((word, body)) if is_level_word(word) => body.trim_start(),
                _ => rest,
            };
            let body = match body.split_once(": ") {
                Some((target, body)) if !target.contains(char::is_whitespace) => {
                    fields.insert("target".into(), json!(target));
                    body
                }
                _ => body,
            };
            message = body.to_owned();
        }
    }
    let at = at.or(fallback);
    fields.insert("service".into(), json!(service));
    let fields = fields
        .into_iter()
        .map(|(key, value)| {
            let value = match value {
                Value::String(text) => text,
                other => other.to_string(),
            };
            (key, value)
        })
        .collect();
    Some(Record {
        at,
        level,
        message,
        fields,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tracing_subscriber::layer::SubscriberExt;

    static TEST_LOCK: Mutex<()> = Mutex::new(());

    fn temp_file(contents: &[u8]) -> PathBuf {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "aenv-service-logs-{}-{}.log",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let mut file = File::create(&path).unwrap();
        file.write_all(contents).unwrap();
        path
    }

    #[test]
    fn parses_structured_plain_and_colored_lines() {
        let row = parse_line(
            r#"{"level":"ERROR","fields":{"message":"start failed","attempt":3},"target":"node","timestamp":"2026-12-17T10:10:01Z"}"#,
            "node",
            None,
        )
        .unwrap();
        assert_eq!(row.message, "start failed");
        assert_eq!(row.level, "error");
        assert_eq!(row.at.unwrap().to_rfc3339(), "2026-12-17T10:10:01+00:00");
        assert_eq!(
            row.fields,
            BTreeMap::from([
                ("attempt".into(), "3".into()),
                ("service".into(), "node".into()),
                ("target".into(), "node".into()),
            ])
        );

        // Go zap JSON logs use `ts`, `msg` and `level`.
        let row = parse_line(
            r#"{"ts":"2026-12-17T10:10:02.123Z","level":"warning","msg":"slow","component":"gateway"}"#,
            "gateway",
            None,
        )
        .unwrap();
        assert_eq!(row.message, "slow");
        assert_eq!(row.level, "warn");
        assert_eq!(row.fields["service"], "gateway");

        let colored = "\x1b[2m2026-12-17T10:10:01Z\x1b[0m \x1b[33m WARN\x1b[0m aenv: retrying café";
        let row = parse_line(colored, "node", None).unwrap();
        assert_eq!(row.message, "retrying café");
        assert_eq!(row.fields["target"], "aenv");
        assert_eq!(row.level, "warn");
        assert_eq!(row.at.unwrap().to_rfc3339(), "2026-12-17T10:10:01+00:00");
        assert_eq!(row.fields["service"], "node");

        assert!(parse_line("  ", "node", None).is_none());
    }

    #[test]
    fn parses_configured_log_file_sources() {
        assert_eq!(parse_file_sources("").unwrap(), vec![]);
        assert_eq!(
            parse_file_sources(" gateway=/var/log/gateway.log , scheduler=/var/log/scheduler.log ")
                .unwrap(),
            vec![
                ("gateway".to_owned(), PathBuf::from("/var/log/gateway.log")),
                (
                    "scheduler".to_owned(),
                    PathBuf::from("/var/log/scheduler.log")
                ),
            ]
        );
        for bad in [
            "gateway",
            "= /var/log/a.log",
            "bad name=/var/log/a.log",
            "gateway=relative.log",
            "gateway=/var/log/../a\0.log",
        ] {
            assert!(parse_file_sources(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn reads_the_tail_of_a_large_file_and_drops_the_partial_line() {
        let _guard = TEST_LOCK.lock().unwrap();
        let mut contents = String::new();
        for i in 0..100 {
            contents.push_str(&format!(
                "{{\"ts\":\"2026-12-17T10:00:{:02}Z\",\"level\":\"info\",\"msg\":\"line {i}\"}}\n",
                i % 60
            ));
        }
        let path = temp_file(contents.as_bytes());
        let tail = read_tail(&path, 317).unwrap();
        assert_eq!(tail.used, 317);
        let text = String::from_utf8(tail.bytes).unwrap();
        assert!(
            text.lines()
                .all(|line| serde_json::from_str::<Value>(line).is_ok()),
            "partial first line was kept: {text:?}"
        );
        assert!(text.contains("line 99"));
        assert!(!text.contains("line 0"));
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn buffer_bounds_entries_and_bytes() {
        let mut buffer = Buffer::default();
        for i in 0..(LIMIT + 10) {
            buffer.push(Record {
                at: Some(Utc::now()),
                level: "info".into(),
                message: format!("entry {i}"),
                fields: BTreeMap::new(),
            });
        }
        assert_eq!(buffer.entries.len(), LIMIT);
        assert_eq!(buffer.entries.front().unwrap().message, "entry 10");
        assert_eq!(buffer.entries.back().unwrap().message, "entry 209");

        let mut buffer = Buffer::default();
        buffer.push(Record {
            at: None,
            level: "info".into(),
            message: "x".repeat(MAX_BYTES),
            fields: BTreeMap::new(),
        });
        assert!(buffer.entries.is_empty());
    }

    #[test]
    fn busy_node_does_not_evict_quiet_services() {
        let _guard = TEST_LOCK.lock().unwrap();
        let gateway = temp_file(b"2026-01-01T00:00:00Z INFO gateway: listening\n");
        let scheduler = temp_file(b"2026-01-02T00:00:00Z INFO scheduler: ready\n");
        std::env::set_var(
            FILES_ENV,
            format!(
                "gateway={},scheduler={}",
                gateway.display(),
                scheduler.display()
            ),
        );
        tracing::subscriber::with_default(tracing_subscriber::registry().with(LogLayer), || {
            for i in 0..LIMIT {
                tracing::info!(i, "busy");
            }
        });
        let reply = read_sources().unwrap();
        std::env::remove_var(FILES_ENV);
        buffer().lock().unwrap().clear();
        std::fs::remove_file(gateway).unwrap();
        std::fs::remove_file(scheduler).unwrap();
        assert_eq!(reply.rows.len(), LIMIT);
        assert_eq!(reply.rows[0]["fields"]["service"], "node");
        assert_eq!(reply.rows[LIMIT - 2]["fields"]["service"], "scheduler");
        assert_eq!(reply.rows[LIMIT - 1]["fields"]["service"], "gateway");
    }

    #[test]
    fn captures_node_tracing_events_and_reads_configured_files() {
        let _guard = TEST_LOCK.lock().unwrap();
        buffer().lock().unwrap().clear();
        std::env::remove_var(FILES_ENV);
        tracing::subscriber::with_default(tracing_subscriber::registry().with(LogLayer), || {
            tracing::warn!(target: "agentenv", attempt = 2, "retrying");
            tracing::info!(target: "agentenv::api", "served");
        });
        let reply = read_sources().unwrap();
        assert_eq!(reply.rows.len(), 2);
        let warn = reply
            .rows
            .iter()
            .find(|row| row["message"] == "retrying")
            .unwrap();
        assert_eq!(warn["level"], "warn");
        assert_eq!(warn["fields"]["service"], "node");
        assert_eq!(warn["fields"]["target"], "agentenv");
        assert_eq!(warn["fields"]["attempt"], "2");
        assert!(reply.notice.contains("Node log buffer"));

        let path = temp_file(b"2026-12-17T10:10:01Z ERROR gateway: upstream failed\n");
        std::env::set_var(FILES_ENV, format!("gateway={}", path.display()));
        let reply = read_sources().unwrap();
        std::env::remove_var(FILES_ENV);
        std::fs::remove_file(path).unwrap();
        assert_eq!(reply.rows.len(), 3);
        let gateway = reply
            .rows
            .iter()
            .find(|row| row["fields"]["service"] == "gateway")
            .unwrap();
        assert_eq!(gateway["timestamp"], "2026-12-17T10:10:01.000000Z");
        assert_eq!(gateway["fields"]["target"], "gateway");
        assert_eq!(gateway["message"], "upstream failed");
        assert_eq!(gateway["level"], "error");
        assert!(reply.notice.contains("gateway"));

        std::env::set_var(FILES_ENV, "gateway=/nonexistent/aenv-gateway.log");
        let reply = read_sources().unwrap();
        std::env::remove_var(FILES_ENV);
        assert_eq!(reply.rows.len(), 2);
        assert!(reply.notice.contains("gateway log unavailable"));
        assert!(reply.log_sources.iter().any(|name| name == "gateway"));

        std::env::set_var(FILES_ENV, "gateway");
        assert!(read_sources().is_err());
        std::env::remove_var(FILES_ENV);
        buffer().lock().unwrap().clear();
    }
}
