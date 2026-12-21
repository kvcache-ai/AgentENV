//! A bounded QMP session: negotiate capabilities and match replies by ID,
//! skipping asynchronous events.
use anyhow::{bail, Context, Result};
use serde_json::{json, Value};
use std::path::Path;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixStream;
use tokio::time::{timeout, Duration};

/// Bound on one QMP session, from connect to the command's reply.
const QMP_TIMEOUT: Duration = Duration::from_secs(5);
/// Bound on one QMP message.
const MAX_MESSAGE_BYTES: usize = 64 * 1024 * 1024;

/// QEMU is not listening on the socket yet: it does not exist or refuses
/// connections. Every other failure means QEMU answered, or is stuck.
#[derive(Debug, thiserror::Error)]
#[error("QMP socket is not accepting connections: {0}")]
pub(super) struct QmpUnavailable(std::io::Error);

/// Run `command` with `arguments` in a new QMP session on `path` and return
/// its reply.
pub(super) async fn execute(path: &Path, command: &str, arguments: Option<Value>) -> Result<Value> {
    execute_with_timeout(path, command, arguments, QMP_TIMEOUT).await
}

/// Run `command` in a new QMP session bounded by `session_timeout`, for
/// callers that manage their own readiness deadline.
pub(super) async fn execute_with_timeout(
    path: &Path,
    command: &str,
    arguments: Option<Value>,
    session_timeout: Duration,
) -> Result<Value> {
    timeout(session_timeout, async {
        let stream = UnixStream::connect(path)
            .await
            .map_err(|error| match error.kind() {
                std::io::ErrorKind::NotFound | std::io::ErrorKind::ConnectionRefused => {
                    anyhow::Error::new(QmpUnavailable(error))
                }
                _ => anyhow::Error::new(error).context("connect to QMP socket"),
            })?;
        let mut io = BufReader::new(stream);
        let greeting = read_message(&mut io).await?;
        anyhow::ensure!(greeting.get("QMP").is_some(), "invalid QMP greeting");
        let mut result = Value::Null;
        let requests = [("qmp_capabilities", None), (command, arguments)];
        for (id, (name, arguments)) in requests.into_iter().enumerate() {
            let mut request = json!({"execute": name, "id": id});
            if let Some(arguments) = arguments {
                request["arguments"] = arguments;
            }
            let mut request = serde_json::to_vec(&request)?;
            request.push(b'\n');
            io.write_all(&request).await?;
            loop {
                let mut message = read_message(&mut io).await?;
                if message.get("id") != Some(&json!(id)) {
                    continue;
                }
                if let Some(error) = message.get("error") {
                    bail!("QMP {name}: {error}");
                }
                result = message
                    .get_mut("return")
                    .context("QMP reply has no return value")?
                    .take();
                break;
            }
        }
        Ok(result)
    })
    .await
    .context("QMP request timed out")?
}

async fn read_message(io: &mut BufReader<UnixStream>) -> Result<Value> {
    let mut bytes = Vec::new();
    loop {
        let available = io.fill_buf().await?;
        anyhow::ensure!(!available.is_empty(), "QMP disconnected");
        let end = available.iter().position(|b| *b == b'\n');
        let count = end.map_or(available.len(), |i| i + 1);
        anyhow::ensure!(
            bytes.len() + count <= MAX_MESSAGE_BYTES,
            "QMP message too large"
        );
        bytes.extend_from_slice(&available[..count]);
        io.consume(count);
        if end.is_some() {
            return Ok(serde_json::from_slice(&bytes)?);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::UnixListener;

    #[tokio::test]
    async fn qmp_negotiates_and_ignores_events() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("qmp.socket");
        let listener = UnixListener::bind(&path).unwrap();
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let mut io = BufReader::new(socket);
            io.write_all(b"{\"QMP\":{}}\n").await.unwrap();
            for (id, command) in ["qmp_capabilities", "query-status"].iter().enumerate() {
                let request = read_message(&mut io).await.unwrap();
                assert_eq!(request["execute"], *command);
                let response = format!("{{\"event\":\"STOP\"}}\n{{\"return\":{{\"status\":\"running\"}},\"id\":{id}}}\n");
                io.write_all(response.as_bytes()).await.unwrap();
            }
        });
        assert_eq!(
            execute(&path, "query-status", None).await.unwrap()["status"],
            "running"
        );
        server.await.unwrap();
    }

    #[tokio::test]
    async fn qmp_sends_arguments_with_the_command_only() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("qmp.socket");
        let listener = UnixListener::bind(&path).unwrap();
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let mut io = BufReader::new(socket);
            io.write_all(b"{\"QMP\":{}}\n").await.unwrap();
            let negotiation = read_message(&mut io).await.unwrap();
            assert!(negotiation.get("arguments").is_none());
            io.write_all(b"{\"return\":{},\"id\":0}\n").await.unwrap();
            let request = read_message(&mut io).await.unwrap();
            assert_eq!(request["execute"], "restore");
            assert_eq!(request["arguments"], json!({"vm-state": "/state.mig"}));
            io.write_all(b"{\"return\":{},\"id\":1}\n").await.unwrap();
        });
        execute(&path, "restore", Some(json!({"vm-state": "/state.mig"})))
            .await
            .unwrap();
        server.await.unwrap();
    }

    #[tokio::test]
    async fn qmp_reports_command_error() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("qmp.socket");
        let listener = UnixListener::bind(&path).unwrap();
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let mut io = BufReader::new(socket);
            io.write_all(b"{\"QMP\":{}}\n").await.unwrap();
            read_message(&mut io).await.unwrap();
            io.write_all(b"{\"return\":{},\"id\":0}\n").await.unwrap();
            read_message(&mut io).await.unwrap();
            io.write_all(b"{\"error\":{\"desc\":\"unsupported\"},\"id\":1}\n")
                .await
                .unwrap();
        });
        assert!(execute(&path, "bad", None)
            .await
            .unwrap_err()
            .to_string()
            .contains("unsupported"));
        server.await.unwrap();
    }

    #[tokio::test]
    async fn qmp_disconnect_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("qmp.socket");
        let listener = UnixListener::bind(&path).unwrap();
        let server = tokio::spawn(async move {
            let _ = listener.accept().await.unwrap();
        });
        let error = execute(&path, "quit", None).await.unwrap_err();
        assert!(!error.is::<QmpUnavailable>(), "{error:#}");
        server.await.unwrap();
    }

    #[tokio::test]
    async fn missing_socket_is_unavailable() {
        let dir = tempfile::tempdir().unwrap();
        let error = execute(&dir.path().join("qmp.socket"), "query-status", None)
            .await
            .unwrap_err();
        assert!(error.is::<QmpUnavailable>(), "{error:#}");
    }
}
