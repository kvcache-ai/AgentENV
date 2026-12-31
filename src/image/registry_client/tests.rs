use std::time::Duration;

use super::test_support::client;
use super::*;
use crate::image::test_support::{FakeRegistry, FakeRegistryLogin};

const MANIFEST: &str = r#"{"schemaVersion":2,"config":{},"layers":[]}"#;

/// The text of the manifest that the client returns for `image_ref`.
async fn manifest(client: &RegistryClient, image_ref: &str) -> Option<String> {
    client.manifest(image_ref).await.map(|(text, _)| text)
}
const LONG: Duration = Duration::from_secs(300);

#[tokio::test]
async fn lookups_at_a_registry_without_login_share_one_connection() {
    let registry = FakeRegistry::start(FakeRegistryLogin::None).await;
    registry.put_manifest("team/app", "v1", MANIFEST.as_bytes());
    let client = client(None, LONG);
    let image_ref = format!("{}/team/app:v1", registry.host);

    let first = manifest(&client, &image_ref).await;
    let second = manifest(&client, &image_ref).await;

    assert_eq!(first.as_deref(), Some(MANIFEST));
    assert_eq!(second.as_deref(), Some(MANIFEST));
    assert_eq!(registry.requests(), 2);
    assert_eq!(registry.connections(), 1);
}

#[tokio::test]
async fn a_basic_registry_gets_the_login_of_the_node_after_it_asks() {
    let temp = tempfile::tempdir().unwrap();
    let registry = FakeRegistry::start(FakeRegistryLogin::Basic).await;
    registry.put_manifest("team/app", "v1", MANIFEST.as_bytes());
    let docker_config = registry.docker_config(temp.path(), FakeRegistry::PASSWORD);
    let client = client(Some(docker_config), LONG);
    let image_ref = format!("{}/team/app:v1", registry.host);

    let first = manifest(&client, &image_ref).await;
    let second = manifest(&client, &image_ref).await;

    assert_eq!(first.as_deref(), Some(MANIFEST));
    assert_eq!(second.as_deref(), Some(MANIFEST));
    // Only the first lookup has to learn that the registry asks for a login.
    assert_eq!(registry.requests(), 3);
    assert_eq!(registry.requests_with_login(), 2);
}

#[tokio::test]
async fn a_refused_login_leaves_the_registry_to_regctl_until_the_period_ends() {
    let temp = tempfile::tempdir().unwrap();
    let registry = FakeRegistry::start(FakeRegistryLogin::Basic).await;
    registry.put_manifest("team/app", "v1", MANIFEST.as_bytes());
    let expired = registry.docker_config(temp.path(), "expired");
    let client = client(Some(expired), Duration::from_millis(50));
    let image_ref = format!("{}/team/app:v1", registry.host);

    assert_eq!(manifest(&client, &image_ref).await, None);
    // Another process renews the login on the node.
    registry.docker_config(temp.path(), FakeRegistry::PASSWORD);
    assert_eq!(manifest(&client, &image_ref).await, None);
    assert_eq!(registry.requests(), 2);

    tokio::time::sleep(Duration::from_millis(80)).await;
    let renewed = manifest(&client, &image_ref).await;

    assert_eq!(renewed.as_deref(), Some(MANIFEST));
}

#[tokio::test]
async fn the_other_lookups_stay_with_regctl_while_one_asks_the_registry_again() {
    let temp = tempfile::tempdir().unwrap();
    let registry = FakeRegistry::start(FakeRegistryLogin::Basic).await;
    registry.put_manifest("team/app", "v1", MANIFEST.as_bytes());
    let expired = registry.docker_config(temp.path(), "expired");
    let client = client(Some(expired), Duration::from_millis(50));
    let image_ref = format!("{}/team/app:v1", registry.host);
    assert_eq!(manifest(&client, &image_ref).await, None);
    tokio::time::sleep(Duration::from_millis(80)).await;
    registry.answer_logins_after(Duration::from_millis(300));

    let asking = tokio::spawn({
        let (client, image_ref) = (Arc::clone(&client), image_ref.clone());
        async move { manifest(&client, &image_ref).await }
    });
    // The lookup that asks again has sent its login and waits for the answer.
    registry.received(4).await;
    let other = manifest(&client, &image_ref).await;

    assert_eq!(other, None);
    assert_eq!(asking.await.unwrap(), None);
    assert_eq!(registry.requests(), 4);
}

#[tokio::test]
async fn a_registry_that_regctl_has_settings_for_is_left_to_regctl() {
    let temp = tempfile::tempdir().unwrap();
    let registry = FakeRegistry::start(FakeRegistryLogin::None).await;
    registry.put_manifest("team/app", "v1", MANIFEST.as_bytes());
    let regctl_config = temp.path().join("regctl.json");
    let client = RegistryClient::new(Vec::new(), Some(regctl_config.clone()), LONG, true);
    let image_ref = format!("{}/team/app:v1", registry.host);

    let settings = serde_json::json!({"hosts": {registry.host.as_str(): {"tls": "disabled"}}});
    std::fs::write(&regctl_config, settings.to_string()).unwrap();
    let with_settings = manifest(&client, &image_ref).await;
    let other_registry = serde_json::json!({"hosts": {"registry.example": {"tls": "disabled"}}});
    std::fs::write(&regctl_config, other_registry.to_string()).unwrap();
    let without_settings = manifest(&client, &image_ref).await;

    assert_eq!(with_settings, None);
    assert_eq!(without_settings.as_deref(), Some(MANIFEST));
    assert_eq!(registry.requests(), 1);
}

#[tokio::test]
async fn an_unreadable_regctl_config_leaves_the_registry_to_regctl() {
    let temp = tempfile::tempdir().unwrap();
    let registry = FakeRegistry::start(FakeRegistryLogin::None).await;
    registry.put_manifest("team/app", "v1", MANIFEST.as_bytes());
    let regctl_config = temp.path().join("regctl-dir");
    std::fs::create_dir(&regctl_config).unwrap();
    let client = RegistryClient::new(Vec::new(), Some(regctl_config), LONG, true);
    let image_ref = format!("{}/team/app:v1", registry.host);

    assert_eq!(manifest(&client, &image_ref).await, None);
    assert_eq!(registry.requests(), 0);
}

#[tokio::test]
async fn a_regctl_config_disabling_docker_creds_leaves_the_registry_to_regctl() {
    let temp = tempfile::tempdir().unwrap();
    let registry = FakeRegistry::start(FakeRegistryLogin::Basic).await;
    registry.put_manifest("team/app", "v1", MANIFEST.as_bytes());
    let docker_config = registry.docker_config(temp.path(), FakeRegistry::PASSWORD);
    let regctl_config = temp.path().join("regctl.json");
    std::fs::write(&regctl_config, r#"{"dockerCreds":false}"#).unwrap();
    let client = RegistryClient::new(vec![docker_config], Some(regctl_config), LONG, true);
    let image_ref = format!("{}/team/app:v1", registry.host);

    assert_eq!(manifest(&client, &image_ref).await, None);
    assert_eq!(registry.requests(), 0);
    assert_eq!(registry.requests_with_login(), 0);
}

#[tokio::test]
async fn a_basic_registry_without_a_login_on_the_node_is_left_to_regctl() {
    let registry = FakeRegistry::start(FakeRegistryLogin::Basic).await;
    registry.put_manifest("team/app", "v1", MANIFEST.as_bytes());
    let client = client(None, LONG);
    let image_ref = format!("{}/team/app:v1", registry.host);

    assert_eq!(manifest(&client, &image_ref).await, None);
    assert_eq!(manifest(&client, &image_ref).await, None);

    assert_eq!(registry.requests(), 1);
}

#[tokio::test]
async fn a_token_registry_is_left_to_regctl_until_the_period_ends() {
    let registry = FakeRegistry::start(FakeRegistryLogin::Token).await;
    registry.put_manifest("team/app", "v1", MANIFEST.as_bytes());
    let client = client(None, Duration::from_millis(50));
    let image_ref = format!("{}/team/app:v1", registry.host);

    assert_eq!(manifest(&client, &image_ref).await, None);
    assert_eq!(manifest(&client, &image_ref).await, None);
    assert_eq!(registry.requests(), 1);

    tokio::time::sleep(Duration::from_millis(80)).await;
    assert_eq!(manifest(&client, &image_ref).await, None);
    assert_eq!(registry.requests(), 2);
}

#[tokio::test]
async fn an_image_that_the_registry_does_not_have_leaves_the_client_on() {
    let registry = FakeRegistry::start(FakeRegistryLogin::None).await;
    registry.put_manifest("team/app", "v1", MANIFEST.as_bytes());
    let client = client(None, LONG);

    let missing = manifest(&client, &format!("{}/team/app:missing", registry.host)).await;
    let present = manifest(&client, &format!("{}/team/app:v1", registry.host)).await;

    assert_eq!(missing, None);
    assert_eq!(present.as_deref(), Some(MANIFEST));
}

#[tokio::test]
async fn bytes_that_do_not_hash_to_the_digest_of_the_reference_are_no_answer() {
    let registry = FakeRegistry::start(FakeRegistryLogin::None).await;
    let digest = registry.put_manifest("team/app", "v1", MANIFEST.as_bytes());
    let other = crate::digest::sha256_digest(b"other bytes");
    registry.put_manifest("team/app", &other, MANIFEST.as_bytes());
    let client = client(None, LONG);

    let matching = manifest(&client, &format!("{}/team/app@{digest}", registry.host)).await;
    let wrong = manifest(&client, &format!("{}/team/app@{other}", registry.host)).await;

    assert_eq!(matching.as_deref(), Some(MANIFEST));
    assert_eq!(wrong, None);
}

#[tokio::test]
async fn a_manifest_over_the_size_limit_is_no_answer_and_leaves_the_client_on() {
    let registry = FakeRegistry::start(FakeRegistryLogin::None).await;
    let oversized = format!(r#"{{"padding":"{}"}}"#, "x".repeat(MAX_BODY_BYTES));
    registry.put_manifest("team/app", "big", oversized.as_bytes());
    registry.put_manifest("team/app", "v1", MANIFEST.as_bytes());
    let client = client(None, LONG);
    let image_ref = |tag: &str| format!("{}/team/app:{tag}", registry.host);

    let big = manifest(&client, &image_ref("big")).await;
    let small = manifest(&client, &image_ref("v1")).await;

    assert_eq!(big, None);
    assert_eq!(small.as_deref(), Some(MANIFEST));
}

#[tokio::test]
async fn a_registry_is_not_reached_without_tls_outside_tests() {
    let registry = FakeRegistry::start(FakeRegistryLogin::None).await;
    registry.put_manifest("team/app", "v1", MANIFEST.as_bytes());
    let production = RegistryClient::new(Vec::new(), None, LONG, false);

    let answer = manifest(&production, &format!("{}/team/app:v1", registry.host)).await;

    assert_eq!(answer, None);
    assert_eq!(registry.requests(), 0);
}

#[tokio::test]
async fn a_registry_that_answers_with_something_that_is_no_manifest_is_left_to_regctl() {
    let registry = FakeRegistry::start(FakeRegistryLogin::None).await;
    registry.put_manifest("team/app", "v1", b"<html>the page of a proxy</html>");
    let client = client(None, LONG);
    let image_ref = format!("{}/team/app:v1", registry.host);

    assert_eq!(manifest(&client, &image_ref).await, None);
    assert_eq!(manifest(&client, &image_ref).await, None);

    assert_eq!(registry.requests(), 1);
}

#[tokio::test]
async fn a_200_json_error_page_is_not_treated_as_a_manifest_and_is_left_to_regctl() {
    for body in [
        br#"{"errors":[{"code":"UNAUTHORIZED","message":"denied"}]}"#.as_slice(),
        b"null".as_slice(),
    ] {
        let registry = FakeRegistry::start(FakeRegistryLogin::None).await;
        registry.put_manifest("team/app", "v1", body);
        let client = client(None, LONG);
        let image_ref = format!("{}/team/app:v1", registry.host);

        assert_eq!(manifest(&client, &image_ref).await, None);
        assert_eq!(manifest(&client, &image_ref).await, None);
        assert_eq!(registry.requests(), 1);
    }
}

#[tokio::test]
async fn an_oci_index_is_accepted_as_a_manifest() {
    let index = r#"{"schemaVersion":2,"manifests":[]}"#;
    let registry = FakeRegistry::start(FakeRegistryLogin::None).await;
    registry.put_manifest("team/app", "v1", index.as_bytes());
    let client = client(None, LONG);
    let image_ref = format!("{}/team/app:v1", registry.host);

    assert_eq!(manifest(&client, &image_ref).await.as_deref(), Some(index));
}

#[tokio::test]
async fn a_missing_image_at_the_end_of_the_regctl_period_returns_the_registry_to_the_client() {
    let registry = FakeRegistry::start(FakeRegistryLogin::None).await;
    registry.put_manifest("team/app", "broken", b"no manifest");
    registry.put_manifest("team/app", "v1", MANIFEST.as_bytes());
    let client = client(None, Duration::from_millis(50));
    let image_ref = |tag: &str| format!("{}/team/app:{tag}", registry.host);
    assert_eq!(manifest(&client, &image_ref("broken")).await, None);
    tokio::time::sleep(Duration::from_millis(80)).await;

    let missing = manifest(&client, &image_ref("missing")).await;
    let present = manifest(&client, &image_ref("v1")).await;

    assert_eq!(missing, None);
    assert_eq!(present.as_deref(), Some(MANIFEST));
}

#[tokio::test]
async fn a_reference_with_a_name_outside_the_registry_grammar_is_left_to_regctl() {
    let registry = FakeRegistry::start(FakeRegistryLogin::None).await;
    registry.put_manifest("team/app", "v1", MANIFEST.as_bytes());
    let client = client(None, LONG);

    for reference in [
        "team/../team/app:v1",
        "team/app?x=/y:v1",
        "Team/app:v1",
        "team/app:v%31",
    ] {
        let image_ref = format!("{}/{reference}", registry.host);
        assert_eq!(manifest(&client, &image_ref).await, None, "{reference}");
    }

    assert_eq!(registry.requests(), 0);
}

#[tokio::test]
async fn a_blob_is_read_from_the_storage_that_the_registry_redirects_to() {
    let temp = tempfile::tempdir().unwrap();
    let registry = FakeRegistry::start(FakeRegistryLogin::Basic).await;
    let digest = crate::digest::sha256_digest(b"image config");
    registry.put_behind_redirect(&format!("team/app/blobs/{digest}"), b"image config");
    let docker_config = registry.docker_config(temp.path(), FakeRegistry::PASSWORD);
    let client = client(Some(docker_config), LONG);

    let blob = client
        .blob(&format!("{}/team/app:v1", registry.host), &digest)
        .await;

    assert_eq!(blob.as_deref(), Some(b"image config".as_slice()));
    // The login of the registry stays with the registry.
    assert_eq!(registry.requests_with_login(), 1);
    assert_eq!(registry.storage_requests(), (1, 0));
    // Three requests at most: the challenge, the login and the storage.
    assert_eq!(registry.requests(), 2);
}

#[tokio::test]
async fn a_blob_storage_that_fails_leaves_the_registry_with_the_client() {
    let registry = FakeRegistry::start(FakeRegistryLogin::None).await;
    registry.put_manifest("team/app", "v1", MANIFEST.as_bytes());
    let digest = crate::digest::sha256_digest(b"image config");
    registry.redirect(&format!("team/app/blobs/{digest}"));
    let client = client(None, LONG);
    let image_ref = format!("{}/team/app:v1", registry.host);

    let blob = client.blob(&image_ref, &digest).await;
    let manifest = manifest(&client, &image_ref).await;

    assert_eq!(blob, None);
    assert_eq!(registry.storage_requests(), (1, 0));
    assert_eq!(manifest.as_deref(), Some(MANIFEST));
}

#[tokio::test]
async fn a_blob_storage_that_does_not_answer_in_time_leaves_the_registry_with_the_client() {
    let registry = FakeRegistry::start(FakeRegistryLogin::None).await;
    registry.put_manifest("team/app", "v1", MANIFEST.as_bytes());
    let digest = crate::digest::sha256_digest(b"image config");
    registry.put_behind_redirect(&format!("team/app/blobs/{digest}"), b"image config");
    registry.answer_storage_after(Duration::from_secs(5));
    let client = RegistryClient {
        lookup_timeout: Duration::from_millis(200),
        ..RegistryClient::new(Vec::new(), None, LONG, true)
    };
    let image_ref = format!("{}/team/app:v1", registry.host);

    let blob = client.blob(&image_ref, &digest).await;
    let manifest = manifest(&client, &image_ref).await;

    assert_eq!(blob, None);
    assert_eq!(registry.storage_requests(), (1, 0));
    assert_eq!(manifest.as_deref(), Some(MANIFEST));
}

#[tokio::test]
async fn a_blob_is_not_followed_through_a_second_redirect() {
    let registry = FakeRegistry::start(FakeRegistryLogin::None).await;
    let digest = crate::digest::sha256_digest(b"image config");
    let path = format!("team/app/blobs/{digest}");
    registry.redirect(&path);
    registry.redirect(&format!("storage/{path}"));
    registry.put(&format!("storage/storage/{path}"), b"image config");
    let client = client(None, LONG);

    let blob = client
        .blob(&format!("{}/team/app:v1", registry.host), &digest)
        .await;

    assert_eq!(blob, None);
    assert_eq!(registry.storage_requests(), (1, 0));
}

#[tokio::test]
async fn a_blob_that_does_not_hash_to_its_digest_is_no_answer() {
    let registry = FakeRegistry::start(FakeRegistryLogin::None).await;
    let digest = registry.put_blob("team/app", b"image config");
    let other = crate::digest::sha256_digest(b"other bytes");
    registry.put(&format!("team/app/blobs/{other}"), b"image config");
    let client = client(None, LONG);
    let image_ref = format!("{}/team/app:v1", registry.host);

    let matching = client.blob(&image_ref, &digest).await;
    let wrong = client.blob(&image_ref, &other).await;

    assert_eq!(matching.as_deref(), Some(b"image config".as_slice()));
    assert_eq!(wrong, None);
}

#[tokio::test]
async fn a_manifest_request_follows_no_redirect() {
    let registry = FakeRegistry::start(FakeRegistryLogin::None).await;
    // The name of the repository must not decide what may be redirected.
    registry.put_behind_redirect("team/blobs/manifests/v1", MANIFEST.as_bytes());
    let client = client(None, LONG);
    let image_ref = format!("{}/team/blobs:v1", registry.host);

    assert_eq!(manifest(&client, &image_ref).await, None);
    assert_eq!(manifest(&client, &image_ref).await, None);

    assert_eq!(registry.storage_requests(), (0, 0));
    // A redirect is not the answer of a missing image: it sends the next
    // lookup of this registry to regctl without a request.
    assert_eq!(registry.requests(), 1);
}

#[test]
fn only_a_basic_challenge_asks_for_basic() {
    let headers = |challenge: &'static str| {
        let mut headers = HeaderMap::new();
        headers.insert(WWW_AUTHENTICATE, HeaderValue::from_static(challenge));
        headers
    };

    assert!(asks_for_basic(&headers("Basic realm=\"registry\"")));
    assert!(asks_for_basic(&headers("basic")));
    assert!(!asks_for_basic(&headers(
        "Bearer realm=\"https://basic.example/token\""
    )));
    assert!(!asks_for_basic(&HeaderMap::new()));
}

#[test]
fn a_redirect_stays_on_https_and_carries_no_login() {
    let storage = |address: &str| url::Url::parse(address).unwrap();

    assert!(may_redirect_to(
        &storage("https://storage.example/blob"),
        false
    ));
    assert!(!may_redirect_to(
        &storage("http://storage.example/blob"),
        false
    ));
    assert!(!may_redirect_to(
        &storage("https://user:secret@storage.example/blob"),
        false
    ));
    // Only the client of a test follows a redirect over plain HTTP.
    assert!(may_redirect_to(
        &storage("http://127.0.0.1:5000/storage/blob"),
        true
    ));
}

#[test]
fn only_a_registry_on_the_node_is_reached_without_tls() {
    assert!(is_loopback("127.0.0.1:5000"));
    assert!(is_loopback("localhost"));
    assert!(is_loopback("[::1]:5000"));
    assert!(!is_loopback("registry.example:5000"));
    assert!(!is_loopback("127.0.0.1.example"));
}
