use std::path::PathBuf;
use std::time::Duration;

use anyhow::{ensure, Context, Result};
use envd::reqwest::{header::HeaderValue, multipart, redirect, Client};

use super::EnvdInstance;
use crate::sandbox::{Executor, ProcessOpts};

const BUSYBOX: &str = "/agentenv/bin/busybox";
const PREPARE: &str = r#"
set -eu
trap '"$1" rm -f "$2"' EXIT
"$1" awk '/^MemAvailable:/ {ok = $2 > 780000} END {exit !ok}' /proc/meminfo
"$1" chmod 700 "$2"
"$2"
"#;

fn parse_receipt(stdout: &str) -> Result<(u64, u64, u64)> {
    let fields = stdout
        .split_whitespace()
        .map(str::parse::<u64>)
        .collect::<Result<Vec<_>, _>>()?;
    let [ns, rss_kib, faults] = fields.as_slice() else {
        anyhow::bail!("incomplete benchmark pre-touch receipt");
    };
    ensure!(
        *ns > 0 && *rss_kib >= 511 * 1024 && *faults >= 130000,
        "benchmark pre-touch below expected footprint"
    );
    Ok((*ns, *rss_kib, *faults))
}

impl EnvdInstance {
    // Like the CLI uploader, use the status code. envd can label successful
    // JSON responses as text/plain, which the generated files_post rejects.
    async fn upload_pretouch(&self, path: &str, binary: PathBuf) -> Result<()> {
        self.ensure_live()?;
        let part =
            multipart::Part::bytes(tokio::fs::read(binary).await?).file_name("benchmark-pretouch");
        let mut request = Client::builder()
            .redirect(redirect::Policy::none())
            .no_proxy()
            .build()?
            .post(format!("{}/files", self.config.base_path))
            .query(&[("path", path), ("username", "root")])
            .multipart(multipart::Form::new().part("file", part));
        if let Some(token) = &self.access_token {
            let mut value = HeaderValue::from_str(token.expose())?;
            value.set_sensitive(true);
            request = request.header("X-Access-Token", value);
        }
        let status = request.send().await?.status();
        ensure!(status.is_success(), "pre-touch upload returned {status}");
        Ok(())
    }

    /// Only upload the server-bundled static helper, before the proxy route opens.
    pub(crate) async fn benchmark_pretouch(&self, binary: PathBuf) -> Result<(u64, u64, u64)> {
        let path = format!("/tmp/.aenv-pretouch-{}", uuid::Uuid::new_v4());
        self.upload_pretouch(&path, binary)
            .await
            .context("upload benchmark pre-touch helper")?;
        let output = Executor::new(self.clone())
            .with_root_user()
            .run_command_with_opts(
                BUSYBOX,
                &["sh", "-c", PREPARE, "sh", BUSYBOX, &path],
                &ProcessOpts::default()
                    .with_cwd("/")
                    .with_timeout(Duration::from_secs(20)),
            )
            .await?;
        ensure!(
            output.exit_code == 0,
            "benchmark pre-touch failed (exit {}). Check guest memory and executable /tmp",
            output.exit_code
        );
        parse_receipt(&output.stdout)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn benchmark_upload_accepts_plain_text_success_and_rejects_http_errors() -> Result<()> {
        use axum::extract::Query;
        use axum::http::{HeaderMap, StatusCode};
        use axum::response::{IntoResponse, Redirect};
        use axum::{routing::post, Router};
        use std::collections::HashMap;

        let token = crate::sandbox::SandboxAccessTokenGenerator::new("benchmark-test")?
            .generate(crate::types::SandboxId::new());
        let expected = token.clone();
        let upload = move |headers: HeaderMap,
                           Query(q): Query<HashMap<String, String>>,
                           body: String| async move {
            assert_eq!(headers["x-access-token"], expected.expose());
            assert_eq!(q["username"], "root");
            assert!(body.contains("name=\"file\"") && body.contains("test-payload"));
            match q["path"].as_str() {
                "/tmp/helper" => (StatusCode::OK, "[]").into_response(),
                "/redirect" => {
                    Redirect::temporary("/files?path=/tmp/helper&username=root").into_response()
                }
                "/see-other" => Redirect::to("/success").into_response(),
                _ => (StatusCode::FORBIDDEN, "denied").into_response(),
            }
        };
        let app = Router::new()
            .route("/files", post(upload))
            .route("/success", axum::routing::get(|| async { StatusCode::OK }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let envd = EnvdInstance::new(format!("http://{}", listener.local_addr()?), Some(token));
        let server = tokio::spawn(async move { axum::serve(listener, app).await });
        let tmp = tempfile::tempdir()?;
        let binary = tmp.path().join("helper");
        tokio::fs::write(&binary, b"test-payload").await?;
        envd.upload_pretouch("/tmp/helper", binary.clone()).await?;
        let error = envd
            .upload_pretouch("/denied", binary.clone())
            .await
            .unwrap_err();
        assert!(error.to_string().contains("403"));
        let error = envd
            .upload_pretouch("/redirect", binary.clone())
            .await
            .unwrap_err();
        assert!(error.to_string().contains("307"));
        // A streaming multipart body may prevent a 307 replay by itself.
        // A 303 can always be followed as a GET without replaying that body.
        let error = envd
            .upload_pretouch("/see-other", binary.clone())
            .await
            .unwrap_err();
        assert!(error.to_string().contains("303"));
        envd.invalidate();
        assert!(envd.upload_pretouch("/tmp/helper", binary).await.is_err());
        server.abort();
        Ok(())
    }

    #[test]
    fn benchmark_receipt_rejects_short_or_unverified_warmups() -> Result<()> {
        assert_eq!(parse_receipt("990 524288 131072\n")?, (990, 524288, 131072));
        for bad in [
            "",
            "1 1 131072",
            "99 524288 402",
            "0 524288 131072",
            "1 524288 131072 more",
        ] {
            assert!(parse_receipt(bad).is_err());
        }
        Ok(())
    }
}
