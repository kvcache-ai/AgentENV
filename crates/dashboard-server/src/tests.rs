use crate::api::{execute, Page, Request, SandboxPage};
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
fn default_page_fetches_one_batch_for_all_100_running_sandboxes() {
    let ids: Vec<_> = (0..100).map(|i| format!("s{i}")).collect();
    let rows = ids
        .iter()
        .map(|id| json!({"sandboxID":id,"state":"running"}))
        .collect();
    let (client, task) = fixture(vec![
        ("X-Next-Token: more\r\n", Value::Array(rows)),
        ("", json!({"sandboxes":{"s99":{"cpuUsedPct":42}}})),
    ]);
    let data = execute(&client, Request::List(Page::Sandboxes)).unwrap();
    assert_eq!(data.rows[99]["metrics"]["cpuUsedPct"], 42);
    let calls = task.join().unwrap();
    assert_eq!(calls.len(), 2);
    assert!(calls[0]
        .0
        .starts_with("GET /v2/sandboxes?limit=100&order=desc "));
    assert_eq!(metric_ids(&calls[1].0), ids);
}

#[test]
fn one_page_forwards_filters_and_only_samples_its_running_rows() {
    let (client, task) = fixture(vec![
        (
            "X-Next-Token: opaque-next\r\nX-Total-Running: 100000\r\n",
            json!([{"sandboxID":"s1","state":"running"},{"sandboxID":"s2","state":"paused"}]),
        ),
        ("", json!({"sandboxes":{"s1":{"cpuUsedPct":42}}})),
    ]);
    let data = execute(
        &client,
        Request::Sandboxes(SandboxPage {
            limit: 25,
            cursor: Some("prev".into()),
            state: None,
            oldest: true,
        }),
    )
    .unwrap();
    assert_eq!(data.rows.len(), 2);
    assert_eq!(data.rows[0]["metrics"]["cpuUsedPct"], 42);
    assert!(data.rows[1]["metrics"].is_null());
    assert_eq!(data.next_token.as_deref(), Some("opaque-next"));
    assert_eq!(data.total_running, Some(100000));
    let calls = task.join().unwrap();
    assert_eq!(calls.len(), 2);
    assert!(calls[0]
        .0
        .starts_with("GET /v2/sandboxes?limit=25&order=asc&nextToken=prev "));
    assert_eq!(
        header(&calls[0].2, "x-agentenv-allow-partial"),
        Some("true")
    );
    assert_eq!(metric_ids(&calls[1].0), ["s1"]);
}

#[test]
fn partial_page_preserves_cursor_and_omits_incomplete_total() {
    let (client, task) = fixture(vec![(
        "X-Next-Token: next\r\nX-Total-Running: 3\r\nX-Agentenv-Unreachable-Node-Count: 2\r\n",
        json!([]),
    )]);
    let data = execute(
        &client,
        Request::Sandboxes(SandboxPage {
            state: Some("paused".into()),
            ..Default::default()
        }),
    )
    .unwrap();
    assert!(data.notice.contains("2 unreachable"));
    assert_eq!(data.total_running, None);
    assert_eq!(data.next_token.as_deref(), Some("next"));
    assert!(task.join().unwrap()[0]
        .0
        .contains("order=desc&state=paused"));
}

#[test]
fn lookup_excludes_guest_credentials_and_maps_missing_to_empty() {
    let (client, task) = fixture_status(vec![
        (
            "",
            200,
            json!({"sandboxID":"s1","state":"paused","envdAccessToken":"private","trafficAccessToken":"private"}),
        ),
        ("", 404, json!({})),
    ]);
    let data = execute(&client, Request::Sandbox("s1".into())).unwrap();
    assert_eq!(data.rows, vec![json!({"sandboxID":"s1","state":"paused"})]);
    assert!(execute(&client, Request::Sandbox("missing".into()))
        .unwrap()
        .rows
        .is_empty());
    assert!(task.join().unwrap()[0].0.starts_with("GET /sandboxes/s1 "));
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
fn rejects_oversized_requests_before_contacting_the_node() {
    let client = Client::new("http://127.0.0.1:1", "fixture").unwrap();
    for limit in [0, 101] {
        assert!(execute(
            &client,
            Request::Sandboxes(SandboxPage {
                limit,
                ..Default::default()
            })
        )
        .unwrap_err()
        .to_string()
        .contains("page size"));
    }
    assert!(execute(&client, Request::Metrics(vec!["s".into(); 101]))
        .unwrap_err()
        .to_string()
        .contains("Too many"));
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
    let (client, task) = fixture(vec![("X-Next-Token: abc\r\n", json!([]))]);
    let result = execute(
        &client,
        Request::Sandboxes(SandboxPage {
            limit: 50,
            cursor: Some("abc".into()),
            ..Default::default()
        }),
    );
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
