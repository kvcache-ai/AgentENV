use crate::api::{Page, Request, execute};
use aenv_cli::client::Client;
use serde_json::{Value, json};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;

fn fixture(
    responses: Vec<(&'static str, Value)>,
) -> (Client, std::thread::JoinHandle<Vec<(String, Value)>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let client = Client::new(
        &format!("http://{}", listener.local_addr().unwrap()),
        "fixture",
    )
    .unwrap();
    let task = std::thread::spawn(move || {
        let mut requests = Vec::new();
        for (headers, response) in responses {
            let (mut conn, _) = listener.accept().unwrap();
            let mut input = BufReader::new(&mut conn);
            let mut line = String::new();
            input.read_line(&mut line).unwrap();
            let mut len = 0;
            let mut auth = false;
            for header in input.by_ref().lines() {
                let header = header.unwrap().to_ascii_lowercase();
                if header.is_empty() {
                    break;
                }
                if let Some(n) = header.strip_prefix("content-length: ") {
                    len = n.parse().unwrap()
                }
                auth |= header == "x-api-key: fixture";
            }
            assert!(auth);
            let mut bytes = vec![0; len];
            input.read_exact(&mut bytes).unwrap();
            requests.push((line, serde_json::from_slice(&bytes).unwrap_or(Value::Null)));
            let body = response.to_string();
            write!(conn,"HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Type: application/json\r\n{headers}Content-Length: {}\r\n\r\n{body}",body.len()).unwrap();
        }
        requests
    });
    (client, task)
}

#[test]
fn aggregates_partial_pages_and_batches_running_guests() {
    let rows = (0..100)
        .map(|i| json!({"sandboxID":format!("s{i}"),"state":"running"}))
        .collect::<Vec<_>>();
    let (client, task) = fixture(vec![
        (
            "X-Next-Token: abc\r\nx-agentenv-unreachable-node-count: 2\r\n",
            json!(rows),
        ),
        (
            "",
            json!([{"sandboxID":"s100","state":"running"},{"sandboxID":"sleeping","state":"paused"}]),
        ),
        ("", json!({"sandboxes":{"s1":{"cpuUsedPct":42}}})),
        ("", json!({"sandboxes":{}})),
    ]);
    let data = execute(&client, Request::List(Page::Sandboxes)).unwrap();
    assert_eq!(data.rows.len(), 102);
    assert_eq!(data.rows[1]["metrics"]["cpuUsedPct"], 42);
    assert!(data.rows[0]["metrics"].is_null());
    assert!(data.notice.contains("2 unreachable"));
    let requests = task.join().unwrap();
    assert!(requests[1].0.contains("nextToken=abc"));
    assert!(
        requests[3]
            .0
            .starts_with("GET /sandboxes/metrics?sandbox_ids=s100 ")
    );
}

#[test]
fn rejects_repeated_cursor() {
    let (client, task) = fixture(vec![("X-Next-Token: abc\r\n", json!([])); 2]);
    let result = execute(&client, Request::List(Page::Sandboxes));
    assert!(result.unwrap_err().to_string().contains("cursor"));
    task.join().unwrap();
}

#[test]
fn mounted_sandbox_keeps_access_tokens_in_client() {
    let (client, task) = fixture(vec![(
        "",
        json!({"sandboxID":"s1","envdAccessToken":"private"}),
    )]);
    let reply = execute(
        &client,
        Request::Start {
            template: "base".into(),
            timeout: 120,
            volume: "work".into(),
            path: "/work".into(),
        },
    )
    .unwrap();
    assert_eq!(reply.created_id.as_deref(), Some("s1"));
    assert!(!serde_json::to_string(&reply).unwrap().contains("private"));
    let requests = task.join().unwrap();
    assert!(requests[0].0.starts_with("POST /v2/sandboxes "));
    assert_eq!(
        requests[0].1,
        json!({"templateID":"base","timeout":120,"volumeMounts":[{"name":"work","path":"/work"}]})
    );
}

#[test]
fn timeout_requires_a_positive_duration_and_targets_the_selected_id() {
    let (client, task) = fixture(vec![("", json!({}))]);
    assert!(execute(&client, Request::Timeout("s1".into(), 0)).is_err());
    execute(&client, Request::Timeout("s1".into(), 1800)).unwrap();
    let requests = task.join().unwrap();
    assert!(requests[0].0.starts_with("POST /sandboxes/s1/timeout "));
    assert_eq!(requests[0].1, json!({"timeout":1800}));
}

#[test]
fn rejects_paths_and_cli_flags_as_terminal_targets() {
    for id in ["", "../nodes", "abc?token", "-h", "--help", "two words"] {
        assert!(crate::api::valid_id(id).is_err());
    }
}

#[test]
fn terminal_keys_encode_control_bytes_and_escape_sequences() {
    for (key, expected) in [
        ("ctrl-c", "\x03"),
        ("enter", "\r"),
        ("tab", "\t"),
        ("shift-tab", "\x1b[Z"),
        ("up", "\x1b[A"),
        ("backspace", "\x7f"),
    ] {
        let key = gpui::Keystroke::parse(key).unwrap();
        assert_eq!(crate::session::key(&key), expected.as_bytes());
    }
}

#[test]
fn guest_files_reject_invalid_targets_before_accessing_the_server() {
    let client = Client::new("http://127.0.0.1:1", "fixture").unwrap();
    for (id, path, error) in [
        ("a", "relative", "Invalid guest path"),
        ("a", "/work/../foo", "Invalid guest path"),
        ("a", "/work/\0", "Invalid guest path"),
        ("a/b", "/", "Invalid resource identifier"),
    ] {
        let request = Request::Files {
            id: id.into(),
            path: path.into(),
            preview: true,
        };
        assert_eq!(execute(&client, request).unwrap_err().to_string(), error);
    }
}

#[test]
fn history_is_bounded_and_network_details_omit_guest_credentials() {
    let (client, task) = fixture(vec![
        ("", json!([{"timestampUnix":1}])),
        (
            "",
            json!({"domain":"dev.local","envdAccessToken":"sensitive","network":{"allowOut":["dev.local"],"extra":"sensitive"}}),
        ),
    ]);
    let history = execute(&client, Request::History("guest".into())).unwrap();
    assert_eq!(history.rows[0]["timestampUnix"], 1);
    let network = execute(&client, Request::Network("guest".into())).unwrap();
    assert_eq!(network.rows[0]["allowOut"][0], "dev.local");
    assert!(
        !serde_json::to_string(&network)
            .unwrap()
            .contains("sensitive")
    );
    let calls = task.join().unwrap();
    assert!(
        calls[0]
            .0
            .starts_with("GET /sandboxes/guest/metrics?start=")
    );
    assert!(calls[1].0.starts_with("GET /sandboxes/guest "));
}

#[test]
fn logs_use_the_authenticated_guest_endpoint_and_preserve_fields() {
    let row = json!({"timestamp":"2026-12-17T00:00:00Z","level":"warn","message":"retrying","fields":{"source":"worker"}});
    let (client, task) = fixture(vec![("", json!({"logs":[row]}))]);
    let result = execute(&client, Request::Logs("guest".into())).unwrap();
    assert_eq!(result.rows, vec![row]);
    assert!(
        task.join().unwrap()[0]
            .0
            .starts_with("GET /v2/sandboxes/guest/logs?limit=200 ")
    );
    assert!(
        execute(&client, Request::Logs("../invalid".into()))
            .unwrap_err()
            .to_string()
            .contains("Invalid resource")
    );
}
