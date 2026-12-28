use crate::api::{execute, Page, Request};
use crate::client::Client;
use serde_json::{json, Value};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;

type RequestHeaders = Vec<(String, String)>;
type RecordedRequests = Vec<(String, Value, RequestHeaders)>;

fn fixture(
    responses: Vec<(&'static str, Value)>,
) -> (Client, std::thread::JoinHandle<RecordedRequests>) {
    fixture_status(
        responses
            .into_iter()
            .map(|(headers, body)| (headers, 200, body))
            .collect(),
    )
}

fn fixture_status(
    responses: Vec<(&'static str, u16, Value)>,
) -> (Client, std::thread::JoinHandle<RecordedRequests>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let client = Client::new(
        &format!("http://{}", listener.local_addr().unwrap()),
        "fixture",
    )
    .unwrap();
    let task = std::thread::spawn(move || {
        let mut requests = Vec::new();
        for (headers, status, response) in responses {
            let (mut conn, _) = listener.accept().unwrap();
            let mut input = BufReader::new(&mut conn);
            let mut line = String::new();
            input.read_line(&mut line).unwrap();
            let mut len = 0;
            let mut auth = false;
            let mut captured = Vec::new();
            for header in input.by_ref().lines() {
                let header = header.unwrap();
                let lower = header.to_ascii_lowercase();
                if lower.is_empty() {
                    break;
                }
                if let Some((name, value)) = lower.split_once(':') {
                    captured.push((name.trim().to_owned(), value.trim().to_owned()));
                }
                if let Some(n) = lower.strip_prefix("content-length: ") {
                    len = n.trim().parse().unwrap()
                }
                auth |= lower == "x-api-key: fixture";
            }
            assert!(auth);
            let mut bytes = vec![0; len];
            input.read_exact(&mut bytes).unwrap();
            requests.push((
                line,
                serde_json::from_slice(&bytes).unwrap_or(Value::Null),
                captured,
            ));
            let body = response.to_string();
            let reason = if status == 200 { "OK" } else { "Error" };
            write!(conn,"HTTP/1.1 {status} {reason}\r\nConnection: close\r\nContent-Type: application/json\r\n{headers}Content-Length: {}\r\n\r\n{body}",body.len()).unwrap();
        }
        requests
    });
    (client, task)
}

fn header<'a>(headers: &'a RequestHeaders, name: &str) -> Option<&'a str> {
    headers
        .iter()
        .find(|(key, _)| key == name)
        .map(|(_, value)| value.as_str())
}

fn metric_ids(line: &str) -> Vec<String> {
    let raw = line.split("sandbox_ids=").nth(1).unwrap();
    let raw = raw.split_whitespace().next().unwrap().replace("%2C", ",");
    raw.split(',').map(str::to_owned).collect()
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
    assert!(requests[0].0.starts_with("GET /v2/sandboxes?limit=100 "));
    assert_eq!(
        header(&requests[0].2, "x-agentenv-allow-partial"),
        Some("true")
    );
    assert!(requests[1].0.contains("nextToken=abc"));
    assert_eq!(
        header(&requests[1].2, "x-agentenv-allow-partial"),
        Some("true")
    );
    assert!(requests[2]
        .0
        .starts_with("GET /sandboxes/metrics?sandbox_ids="));
    assert_eq!(metric_ids(&requests[2].0).len(), 100);
    assert!(requests[3]
        .0
        .starts_with("GET /sandboxes/metrics?sandbox_ids=s100 "));
}

#[test]
fn paginates_all_pages_and_keeps_the_largest_unreachable_count() {
    let (client, task) = fixture(vec![
        (
            "X-Next-Token: cursor-1\r\nx-agentenv-unreachable-node-count: 1\r\n",
            json!([{"sandboxID":"s1","state":"paused"}]),
        ),
        (
            "X-Next-Token: cursor-2\r\nx-agentenv-unreachable-node-count: 3\r\n",
            json!([{"sandboxID":"s2","state":"paused"}]),
        ),
        (
            "x-agentenv-unreachable-node-count: 2\r\n",
            json!([{"sandboxID":"s3","state":"paused"}]),
        ),
    ]);
    let data = execute(&client, Request::List(Page::Sandboxes)).unwrap();
    assert_eq!(
        data.rows
            .iter()
            .map(|row| row["sandboxID"].as_str().unwrap())
            .collect::<Vec<_>>(),
        vec!["s1", "s2", "s3"]
    );
    assert_eq!(data.unreachable, 3);
    assert!(data.notice.contains("3 unreachable"));
    let requests = task.join().unwrap();
    assert_eq!(requests.len(), 3);
    assert!(!requests[0].0.contains("nextToken="));
    assert!(requests[1].0.contains("nextToken=cursor-1"));
    assert!(requests[2].0.contains("nextToken=cursor-2"));
    for (line, _, headers) in &requests {
        assert!(line.starts_with("GET /v2/sandboxes?limit=100"), "{line}");
        assert_eq!(header(headers, "x-agentenv-allow-partial"), Some("true"));
    }
}

#[test]
fn complete_listing_has_no_partial_notice() {
    let (client, task) = fixture(vec![("", json!([]))]);
    let data = execute(&client, Request::List(Page::Sandboxes)).unwrap();
    assert!(data.rows.is_empty());
    assert_eq!(data.unreachable, 0);
    assert_eq!(data.notice, "");
    task.join().unwrap();
}

#[test]
fn empty_next_token_header_finishes_pagination() {
    let (client, task) = fixture(vec![("X-Next-Token:   \r\n", json!([]))]);
    let data = execute(&client, Request::List(Page::Sandboxes)).unwrap();
    assert!(data.rows.is_empty());
    assert_eq!(task.join().unwrap().len(), 1);
}

#[test]
fn metrics_requests_batch_running_sandboxes_in_hundreds() {
    let running = |start: usize, count: usize| {
        (start..start + count)
            .map(|i| json!({"sandboxID":format!("s{i}"),"state":"running"}))
            .collect::<Vec<_>>()
    };
    let mut second = running(100, 50);
    second.push(json!({"sandboxID":"paused","state":"paused"}));
    let (client, task) = fixture(vec![
        ("X-Next-Token: next\r\n", json!(running(0, 100))),
        ("", json!(second)),
        ("", json!({"sandboxes":{"s0":{"cpuUsedPct":10}}})),
        ("", json!({"sandboxes":{"s149":{"cpuUsedPct":90}}})),
    ]);
    let data = execute(&client, Request::List(Page::Sandboxes)).unwrap();
    assert_eq!(data.rows.len(), 151);
    assert_eq!(data.rows[0]["metrics"]["cpuUsedPct"], 10);
    assert_eq!(data.rows[149]["metrics"]["cpuUsedPct"], 90);
    assert!(data.rows[150]["metrics"].is_null());
    let requests = task.join().unwrap();
    assert_eq!(requests.len(), 4);
    assert_eq!(metric_ids(&requests[2].0).len(), 100);
    assert_eq!(metric_ids(&requests[3].0).len(), 50);
    assert!(metric_ids(&requests[3].0).iter().any(|id| id == "s100"));
    assert!(!metric_ids(&requests[3].0).iter().any(|id| id == "paused"));
}

#[test]
fn metrics_failure_keeps_rows_and_reports_the_error() {
    let (client, task) = fixture_status(vec![
        ("", 200, json!([{"sandboxID":"s1","state":"running"}])),
        ("", 500, json!({"message":"metrics down"})),
    ]);
    let data = execute(&client, Request::List(Page::Sandboxes)).unwrap();
    assert_eq!(data.rows.len(), 1);
    assert_eq!(data.rows[0]["sandboxID"], "s1");
    assert!(data.notice.contains("Metrics unavailable"));
    assert!(data.notice.contains("metrics down"));
    task.join().unwrap();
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
    assert!(!serde_json::to_string(&network)
        .unwrap()
        .contains("sensitive"));
    let calls = task.join().unwrap();
    assert!(calls[0]
        .0
        .starts_with("GET /sandboxes/guest/metrics?start="));
    assert!(calls[1].0.starts_with("GET /sandboxes/guest "));
}

#[test]
fn logs_use_the_authenticated_guest_endpoint_and_preserve_fields() {
    let row = json!({"timestamp":"2026-12-17T00:00:00Z","level":"warn","message":"retrying","fields":{"source":"worker"}});
    let (client, task) = fixture(vec![("", json!({"logs":[row]}))]);
    let result = execute(&client, Request::Logs("guest".into())).unwrap();
    assert_eq!(result.rows, vec![row]);
    assert!(task.join().unwrap()[0]
        .0
        .starts_with("GET /v2/sandboxes/guest/logs?limit=200 "));
    assert!(execute(&client, Request::Logs("../invalid".into()))
        .unwrap_err()
        .to_string()
        .contains("Invalid resource"));
}

#[test]
fn selected_team_reaches_reads_writes_and_guest_authorization() {
    let (mut client, task) = fixture_status(vec![
        ("", 200, json!([])),
        ("", 404, json!({"message":"Sandbox not found"})),
        ("", 404, json!({"message":"Sandbox not found"})),
        (
            "",
            400,
            json!({"message":"Requested timeout exceeds team limit"}),
        ),
    ]);
    client.team_id = Some("7".into());
    execute(&client, Request::List(Page::Sandboxes)).unwrap();
    for request in [
        Request::Processes("foreign".into()),
        Request::Pause("foreign".into()),
    ] {
        let err = execute(&client, request).unwrap_err();
        assert!(err.to_string().contains("404"));
    }
    let err = execute(
        &client,
        Request::Start {
            template: "base".into(),
            timeout: 7200,
            volume: String::new(),
            path: String::new(),
        },
    )
    .unwrap_err();
    assert!(err
        .to_string()
        .contains("Requested timeout exceeds team limit"));
    for (_, _, headers) in task.join().unwrap() {
        assert_eq!(header(&headers, "x-team-id"), Some("7"));
    }
}
