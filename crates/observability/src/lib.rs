use std::future::Future;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use axum::http::{header::CONTENT_TYPE, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::{routing::get, Router};
use metrics_exporter_prometheus::{Matcher, PrometheusBuilder, PrometheusHandle};

const TEXT_CONTENT_TYPE: &str = "text/plain; version=0.0.4; charset=utf-8";

// Keep in sync with services/shared/observability/buckets.go.
const DURATION_BUCKETS: &[f64] = &[
    0.001, 0.002, 0.005, 0.010, 0.025, 0.050, 0.100, 0.250, 0.500, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0,
    120.0, 300.0, 600.0, 900.0, 1200.0, 1800.0,
];

/// Fine-grained buckets for the two sampled ZFile read-path duration
/// histograms: 1µs..500µs in 1/2/5 steps, then the standard
/// `DURATION_BUCKETS` ladder from 1ms to 30s. Values are seconds, strictly
/// increasing; the exporter appends the implicit `+Inf` bucket itself.
/// Attached only to the two exact metric names in
/// [`init_prometheus_recorder`] via [`Matcher::Full`], so every other (and
/// any future) histogram keeps `DURATION_BUCKETS`.
const ZFILE_FINE_DURATION_BUCKETS: &[f64] = &[
    0.000_001, 0.000_002, 0.000_005, 0.000_010, 0.000_025, 0.000_050, 0.000_100, 0.000_250,
    0.000_500, 0.001, 0.002, 0.005, 0.010, 0.025, 0.050, 0.100, 0.250, 0.500, 1.0, 2.5, 5.0, 10.0,
    30.0,
];

/// Byte-size buckets for `agentenv_snapshot_sealed_upper_size_bytes`, the
/// only non-duration histogram today: 128 KiB..64 GiB in 2x steps. The
/// global `DURATION_BUCKETS` default is seconds-based and would land every
/// size observation in `+Inf`.
const SIZE_BYTES_BUCKETS: &[f64] = &[
    131_072.0,        // 128 KiB
    262_144.0,        // 256 KiB
    524_288.0,        // 512 KiB
    1_048_576.0,      // 1 MiB
    2_097_152.0,      // 2 MiB
    4_194_304.0,      // 4 MiB
    8_388_608.0,      // 8 MiB
    16_777_216.0,     // 16 MiB
    33_554_432.0,     // 32 MiB
    67_108_864.0,     // 64 MiB
    134_217_728.0,    // 128 MiB
    268_435_456.0,    // 256 MiB
    536_870_912.0,    // 512 MiB
    1_073_741_824.0,  // 1 GiB
    2_147_483_648.0,  // 2 GiB
    4_294_967_296.0,  // 4 GiB
    8_589_934_592.0,  // 8 GiB
    17_179_869_184.0, // 16 GiB
    34_359_738_368.0, // 32 GiB
    68_719_476_736.0, // 64 GiB
];

/// Buckets for `agentenv_ublk_io_duration_seconds`: the standard
/// `DURATION_BUCKETS` ladder truncated at 30s, matching the slow-I/O
/// threshold in `storage/ublk/src/metrics.rs` (`SLOW_IO_THRESHOLD`). The
/// two signals are complementary: the histogram's `+Inf` bucket captures
/// I/Os that took longer than the threshold to *complete*, while the
/// `agentenv_ublk_io_in_flight{slow_io="true"}` gauge captures I/Os that
/// have been *pending* past the threshold — including ones that never
/// complete and therefore never enter the histogram.
const UBLK_IO_DURATION_BUCKETS: &[f64] = &[
    0.001, 0.002, 0.005, 0.010, 0.025, 0.050, 0.100, 0.250, 0.500, 1.0, 2.5, 5.0, 10.0, 30.0,
];

static PROMETHEUS_HANDLE: OnceLock<PrometheusHandle> = OnceLock::new();

pub fn init_prometheus_recorder() -> anyhow::Result<()> {
    // Startup code can call init more than once in tests; only a true
    // concurrent first initialization is treated as an error.
    if PROMETHEUS_HANDLE.get().is_some() {
        return Ok(());
    }

    let handle = PrometheusBuilder::new()
        .set_buckets(DURATION_BUCKETS)?
        // Per-metric overrides take precedence over the global buckets
        // above (full match beats the default); both ZFile histograms share
        // the same microsecond-resolution bucket set.
        .set_buckets_for_metric(
            Matcher::Full("agentenv_overlaybd_zfile_pread_duration_seconds".to_owned()),
            ZFILE_FINE_DURATION_BUCKETS,
        )?
        .set_buckets_for_metric(
            Matcher::Full("agentenv_overlaybd_zfile_decompress_duration_seconds".to_owned()),
            ZFILE_FINE_DURATION_BUCKETS,
        )?
        .set_buckets_for_metric(
            Matcher::Full("agentenv_snapshot_sealed_upper_size_bytes".to_owned()),
            SIZE_BYTES_BUCKETS,
        )?
        .set_buckets_for_metric(
            Matcher::Full("agentenv_ublk_io_duration_seconds".to_owned()),
            UBLK_IO_DURATION_BUCKETS,
        )?
        .install_recorder()?;
    if let Ok(runtime) = tokio::runtime::Handle::try_current() {
        let upkeep = handle.clone();
        runtime.spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(5));
            loop {
                interval.tick().await;
                upkeep.run_upkeep();
            }
        });
    }
    PROMETHEUS_HANDLE
        .set(handle)
        .map_err(|_| anyhow::anyhow!("prometheus recorder was initialized concurrently"))?;
    Ok(())
}

/// Render the shared recorder without collecting additional metrics.
pub fn render_metrics() -> Option<String> {
    PROMETHEUS_HANDLE.get().map(PrometheusHandle::render)
}

pub async fn metrics_handler() -> Response {
    match render_metrics() {
        Some(body) => ([(CONTENT_TYPE, TEXT_CONTENT_TYPE)], body).into_response(),
        None => (
            StatusCode::SERVICE_UNAVAILABLE,
            "prometheus recorder is not initialized",
        )
            .into_response(),
    }
}

pub async fn serve_metrics(
    listener: tokio::net::TcpListener,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> std::io::Result<()> {
    serve_metrics_with_extra(listener, shutdown, None).await
}

/// Serve `/metrics`, prepending the text `extra` produces on every scrape.
///
/// `extra` renders state the recorder cannot see by itself, such as per-device
/// gauges owned by a device manager. Rendering at scrape time keeps the output
/// limited to live objects instead of leaving stale series behind.
///
/// The callback runs inline on the request future, so it must be nonblocking
/// and bounded: walk in-memory maps, never wait on I/O, and do not hold locks
/// or guards across awaits. Keep it to one line per live object; a scrape must
/// not take longer as historical (dead) objects accumulate. Its output must be
/// Prometheus exposition text, one complete line per sample. A missing final
/// newline is added before the recorder output so the two documents cannot
/// merge into an unparsable line.
pub async fn serve_metrics_with_extra(
    listener: tokio::net::TcpListener,
    shutdown: impl Future<Output = ()> + Send + 'static,
    extra: Option<Arc<dyn Fn() -> String + Send + Sync>>,
) -> std::io::Result<()> {
    axum::serve(
        listener,
        Router::new().route(
            "/metrics",
            get(move || {
                let extra = extra.clone();
                async move {
                    match render_metrics() {
                        Some(body) => {
                            let extra = extra.as_ref().map(|extra| extra()).unwrap_or_default();
                            (
                                [(CONTENT_TYPE, TEXT_CONTENT_TYPE)],
                                prepend_extra(extra, body),
                            )
                                .into_response()
                        }
                        None => (
                            StatusCode::SERVICE_UNAVAILABLE,
                            "prometheus recorder is not initialized",
                        )
                            .into_response(),
                    }
                }
            }),
        ),
    )
    .with_graceful_shutdown(shutdown)
    .await
}

/// Join the extra producer's output with the recorder body, keeping them on
/// separate lines even when the producer omits its final newline.
fn prepend_extra(mut extra: String, body: String) -> String {
    if !extra.is_empty() && !extra.ends_with('\n') {
        extra.push('\n');
    }
    extra.push_str(&body);
    extra
}

#[cfg(test)]
mod tests {
    use super::prepend_extra;

    #[test]
    fn extra_without_trailing_newline_does_not_merge_with_recorder_output() {
        assert_eq!(
            prepend_extra("agentenv_x 1".to_string(), "other 2\n".to_string()),
            "agentenv_x 1\nother 2\n"
        );
    }

    #[test]
    fn empty_extra_leaves_the_recorder_output_unchanged() {
        assert_eq!(
            prepend_extra(String::new(), "other 2\n".to_string()),
            "other 2\n"
        );
    }

    #[test]
    fn extra_with_trailing_newline_is_kept_verbatim() {
        assert_eq!(
            prepend_extra("agentenv_x 1\n".to_string(), "other 2\n".to_string()),
            "agentenv_x 1\nother 2\n"
        );
    }
}
