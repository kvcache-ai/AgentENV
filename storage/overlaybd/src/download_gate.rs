//! Node-level adaptive QoS and admission control for background downloads.
//!
//! Three traffic tiers share the remote network / object-store path inside the
//! ublk daemon process:
//! - **Foreground** (demand cache misses and uncached remote reads): never
//!   gated; every real remote read reports in-flight count, RTT, and error
//!   status into its [`QosDomain`]. Local hits and decompression bypass this.
//! - **Startup** (`startup_pack` prefetch): priority wakeup ahead of
//!   background downloads; backs off only under hard `429`/timeout congestion.
//! - **Background** (`bk_download`): governed by a per-[`QosDomain`] closed-loop
//!   AIMD latency/error controller plus a high-watermark burst cap.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

#[cfg(feature = "full")]
use anyhow::Result;
#[cfg(feature = "full")]
use async_trait::async_trait;
#[cfg(feature = "full")]
use bytes::Bytes;
use parking_lot::Mutex;
use tokio::sync::Notify;

use crate::io::virtual_file::VirtualFile;
use crate::metrics::RemoteReadStatus;

/// AIMD evaluation window and fallback wake interval for idle ramp-up / cooldown expiry.
pub(crate) const EVAL_INTERVAL: Duration = Duration::from_millis(200);

/// Fallback for the envd-ready wait when no readiness notification arrives.
pub const SANDBOX_READY_FALLBACK: Duration = Duration::from_secs(20);

const BASELINE_WINDOW: Duration = Duration::from_secs(30);
const BASELINE_FLOOR: Duration = Duration::from_millis(5);
const HEALTHY_RATIO: f64 = 1.4;
const HEALTHY_SLACK: Duration = Duration::from_millis(10);
const CONGEST_RATIO: f64 = 2.0;
const CONGEST_SLACK: Duration = Duration::from_millis(25);
const MIN_CONGESTION_SAMPLES: usize = 3;
const MAX_WINDOW_SAMPLES: usize = 256;
const HARD_COOLDOWN: Duration = Duration::from_millis(1500);
const IDLE_RAMP_STEP: usize = 2;
const HEALTHY_RAMP_STEP: usize = 1;
const BK_CONGESTED_FLOOR: usize = 2;
const STARTUP_HARD_FLOOR: usize = 2;
const FG_BURST_SOFT_THRESHOLD: usize = 32;
const FG_BURST_SPAN: usize = 64;

/// Remote origin class for QoS accounting; separate origins keep independent
/// RTT baselines so a slow public registry cannot poison an intranet OSS domain.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum QosDomain {
    Oss,
    RegistryP2p,
    RegistryDirect(String),
    Default,
}

impl QosDomain {
    pub(crate) fn metrics_label(&self) -> &'static str {
        match self {
            Self::Oss => "oss_object",
            Self::RegistryP2p => "registry_p2p",
            Self::RegistryDirect(_) => "registry_direct",
            Self::Default => "default",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum QosTier {
    Startup,
    Background,
}

impl QosTier {
    fn metrics_label(self) -> &'static str {
        match self {
            Self::Startup => "startup",
            Self::Background => "background",
        }
    }
}

pub(crate) fn is_hard_congestion(status: RemoteReadStatus) -> bool {
    matches!(
        status,
        RemoteReadStatus::RateLimited | RemoteReadStatus::Timeout
    )
}

// ── Sandbox readiness registry ──────────────────────────────────────────────

struct ReadyRegistry {
    ready: Mutex<HashSet<String>>,
    notify: Notify,
}

fn ready_registry() -> &'static ReadyRegistry {
    static READY_REGISTRY: OnceLock<ReadyRegistry> = OnceLock::new();
    READY_REGISTRY.get_or_init(|| ReadyRegistry {
        ready: Mutex::new(HashSet::new()),
        notify: Notify::new(),
    })
}

/// Mark a sandbox-bound device as envd-ready, releasing its held background
/// downloads. Invoked by the ublk daemon through its RPC handler.
pub fn notify_sandbox_ready(device_key: &str) {
    let registry = ready_registry();
    registry.ready.lock().insert(device_key.to_string());
    registry.notify.notify_waiters();
}

/// Wait until `device_key` is reported envd-ready, the fallback elapses, or
/// the download is canceled — whichever comes first.
pub(crate) async fn wait_sandbox_ready(device_key: &str, fallback: Duration, running: &AtomicBool) {
    let registry = ready_registry();
    let deadline = tokio::time::Instant::now() + fallback;
    loop {
        let notified = registry.notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if registry.ready.lock().contains(device_key) || !running.load(Ordering::Acquire) {
            return;
        }
        let now = tokio::time::Instant::now();
        if now >= deadline {
            return;
        }
        let slice = EVAL_INTERVAL.min(deadline - now);
        tokio::select! {
            _ = &mut notified => {}
            _ = tokio::time::sleep(slice) => {}
        }
    }
}

// ── Per-domain closed-loop QoS controller ───────────────────────────────────

struct DomainState {
    fg_inflight: usize,
    startup_inflight: usize,
    bk_inflight: usize,
    max_cap: usize,
    bk_limit: usize,
    baseline_current: Option<Duration>,
    baseline_prev: Option<Duration>,
    baseline_epoch_start: Instant,
    window_start: Instant,
    window_samples: Vec<Duration>,
    cooldown_until: Option<Instant>,
    last_hard_backoff: Option<Instant>,
}

impl DomainState {
    fn new(now: Instant) -> Self {
        Self {
            fg_inflight: 0,
            startup_inflight: 0,
            bk_inflight: 0,
            max_cap: 0,
            bk_limit: 0,
            baseline_current: None,
            baseline_prev: None,
            baseline_epoch_start: now,
            window_start: now,
            window_samples: Vec::new(),
            cooldown_until: None,
            last_hard_backoff: None,
        }
    }

    fn ensure_cap(&mut self, caller_cap: usize, now: Instant) {
        let cap = caller_cap.max(1);
        if self.max_cap == 0 {
            self.max_cap = cap;
            self.bk_limit = if self.in_cooldown(now) {
                (cap / 2).max(1)
            } else {
                cap
            };
        } else if cap > self.max_cap {
            if self.bk_limit == self.max_cap {
                self.bk_limit = cap;
            }
            self.max_cap = cap;
        }
    }

    fn in_cooldown(&self, now: Instant) -> bool {
        self.cooldown_until.is_some_and(|until| now < until)
    }

    fn baseline_rtt(&self) -> Option<Duration> {
        match (self.baseline_current, self.baseline_prev) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        }
    }

    fn tier_inflight_mut(&mut self, tier: QosTier) -> &mut usize {
        match tier {
            QosTier::Startup => &mut self.startup_inflight,
            QosTier::Background => &mut self.bk_inflight,
        }
    }

    fn effective_limit(&self, tier: QosTier, caller_cap: usize, now: Instant) -> usize {
        let cap = caller_cap.max(1);
        let in_cooldown = self.in_cooldown(now);
        match tier {
            QosTier::Startup => {
                if in_cooldown {
                    STARTUP_HARD_FLOOR.min(cap).max(1)
                } else {
                    cap
                }
            }
            QosTier::Background => {
                let floor = if in_cooldown {
                    1
                } else {
                    BK_CONGESTED_FLOOR.min(cap).max(1)
                };
                let burst_cap = burst_soft_cap(self.fg_inflight, cap, floor);
                self.bk_limit.min(cap).min(burst_cap).max(floor)
            }
        }
    }

    fn rotate_baseline(&mut self, now: Instant) {
        let elapsed = now.saturating_duration_since(self.baseline_epoch_start);
        if elapsed >= BASELINE_WINDOW * 2 {
            self.baseline_prev = None;
            self.baseline_current = None;
            self.baseline_epoch_start = now;
        } else if elapsed >= BASELINE_WINDOW {
            self.baseline_prev = self.baseline_current.take();
            self.baseline_epoch_start = now;
        }
    }

    fn apply_hard_congestion(
        &mut self,
        source: &'static str,
        status: RemoteReadStatus,
        now: Instant,
    ) {
        let debounced = self
            .last_hard_backoff
            .is_some_and(|prev| now.saturating_duration_since(prev) < EVAL_INTERVAL);
        self.cooldown_until = Some(now + HARD_COOLDOWN);
        if debounced {
            return;
        }
        self.last_hard_backoff = Some(now);
        self.window_start = now;
        self.window_samples.clear();
        if self.max_cap == 0 {
            return;
        }
        let old_bk = self.bk_limit;
        self.bk_limit = (self.bk_limit / 2).max(1);
        if self.bk_limit < old_bk {
            record_limit_change(source, "decrease", status.as_label(), self.bk_limit);
            tracing::debug!(
                source,
                reason = status.as_label(),
                old_bk_limit = old_bk,
                new_bk_limit = self.bk_limit,
                fg_inflight = self.fg_inflight,
                "download QoS hard backoff"
            );
        }
    }

    /// Advance the 200 ms evaluation window if due. Returns `(wake_startup, wake_bg)`.
    fn maybe_evaluate(&mut self, source: &'static str, now: Instant) -> (bool, bool) {
        self.rotate_baseline(now);
        let cooldown_expired = self.cooldown_until.is_some_and(|until| now >= until);
        if cooldown_expired {
            self.cooldown_until = None;
        }
        if now.saturating_duration_since(self.window_start) < EVAL_INTERVAL {
            return (cooldown_expired, cooldown_expired);
        }

        let mut samples = std::mem::take(&mut self.window_samples);
        self.window_start = now;
        if self.max_cap == 0 {
            return (cooldown_expired, cooldown_expired);
        }

        let in_cooldown = self.in_cooldown(now);
        let old_bk = self.bk_limit;
        let mut change: Option<(&'static str, &'static str)> = None;

        if samples.is_empty() {
            if self.fg_inflight == 0 && !in_cooldown {
                self.bk_limit = (self.bk_limit + IDLE_RAMP_STEP).min(self.max_cap);
                if self.bk_limit > old_bk {
                    change = Some(("increase", "idle"));
                }
            }
        } else {
            let count = samples.len();
            let window_rtt = percentile_p75(&mut samples);
            let eff_base = self
                .baseline_rtt()
                .unwrap_or(window_rtt)
                .max(BASELINE_FLOOR);
            let healthy = eff_base
                .mul_f64(HEALTHY_RATIO)
                .max(eff_base + HEALTHY_SLACK);
            let congest = eff_base
                .mul_f64(CONGEST_RATIO)
                .max(eff_base + CONGEST_SLACK);

            if count >= MIN_CONGESTION_SAMPLES && window_rtt > congest {
                let floor = BK_CONGESTED_FLOOR.min(self.max_cap).max(1);
                self.bk_limit = if window_rtt > congest * 2 {
                    (self.bk_limit / 2).max(floor)
                } else {
                    (self.bk_limit * 3 / 4)
                        .min(self.bk_limit.saturating_sub(1))
                        .max(floor)
                };
                if self.bk_limit < old_bk {
                    change = Some(("decrease", "latency"));
                }
            } else if !in_cooldown && window_rtt <= healthy {
                self.bk_limit = (self.bk_limit + HEALTHY_RAMP_STEP).min(self.max_cap);
                if self.bk_limit > old_bk {
                    change = Some(("increase", "healthy"));
                }
            }
        }

        if let Some((direction, reason)) = change {
            record_limit_change(source, direction, reason, self.bk_limit);
            tracing::debug!(
                source,
                direction,
                reason,
                old_bk_limit = old_bk,
                new_bk_limit = self.bk_limit,
                fg_inflight = self.fg_inflight,
                baseline_ms = self.baseline_rtt().map(|d| d.as_millis() as u64),
                "download QoS limit updated"
            );
        }
        (cooldown_expired, cooldown_expired || self.bk_limit > old_bk)
    }
}

struct Domain {
    source_label: &'static str,
    state: Mutex<DomainState>,
    startup_notify: Arc<Notify>,
    bg_notify: Arc<Notify>,
}

impl Domain {
    fn wake(&self, startup: bool, bg: bool) {
        if startup {
            self.startup_notify.notify_waiters();
        }
        if bg {
            self.bg_notify.notify_waiters();
        }
    }

    fn on_fg_end(&self, sample: Option<(Duration, u64, RemoteReadStatus)>, now: Instant) {
        let (fg, ws, wb) = {
            let mut state = self.state.lock();
            let prev_fg = state.fg_inflight;
            state.fg_inflight = state.fg_inflight.saturating_sub(1);
            if let Some((rtt, bytes, status)) = sample {
                state.rotate_baseline(now);
                if status == RemoteReadStatus::Ok && bytes > 0 {
                    state.baseline_current =
                        Some(state.baseline_current.map_or(rtt, |cur| cur.min(rtt)));
                    if state.window_samples.len() < MAX_WINDOW_SAMPLES {
                        state.window_samples.push(rtt);
                    }
                } else if is_hard_congestion(status) {
                    state.apply_hard_congestion(self.source_label, status, now);
                }
            }
            let (ws, wb) = state.maybe_evaluate(self.source_label, now);
            (
                state.fg_inflight,
                ws,
                wb || prev_fg > FG_BURST_SOFT_THRESHOLD,
            )
        };
        ::metrics::gauge!(
            "agentenv_overlaybd_download_qos_fg_inflight",
            "source" => self.source_label,
        )
        .set(fg as f64);
        self.wake(ws, wb);
    }

    fn try_admit_at(
        self: &Arc<Self>,
        tier: QosTier,
        cap: usize,
        now: Instant,
    ) -> Option<QosPermit> {
        let (admitted, after, ws, wb) = {
            let mut state = self.state.lock();
            state.ensure_cap(cap, now);
            let (ws, wb) = state.maybe_evaluate(self.source_label, now);
            let limit = state.effective_limit(tier, cap, now);
            let counter = state.tier_inflight_mut(tier);
            if *counter < limit {
                *counter += 1;
                (true, *counter, ws, wb)
            } else {
                (false, *counter, ws, wb)
            }
        };
        self.wake(ws, wb);
        if !admitted {
            return None;
        }
        record_tier_inflight(self.source_label, tier, after);
        Some(QosPermit {
            domain: Arc::clone(self),
            tier,
        })
    }
}

pub(crate) struct QosController {
    domains: Mutex<HashMap<QosDomain, Arc<Domain>>>,
}

impl QosController {
    pub(crate) fn new() -> Self {
        Self {
            domains: Mutex::new(HashMap::new()),
        }
    }

    fn domain(&self, key: &QosDomain, now: Instant) -> Arc<Domain> {
        let mut map = self.domains.lock();
        Arc::clone(map.entry(key.clone()).or_insert_with(|| {
            Arc::new(Domain {
                source_label: key.metrics_label(),
                state: Mutex::new(DomainState::new(now)),
                startup_notify: Arc::new(Notify::new()),
                bg_notify: Arc::new(Notify::new()),
            })
        }))
    }

    pub(crate) fn tier_notify(&self, domain: &QosDomain, tier: QosTier) -> Arc<Notify> {
        let d = self.domain(domain, Instant::now());
        match tier {
            QosTier::Startup => Arc::clone(&d.startup_notify),
            QosTier::Background => Arc::clone(&d.bg_notify),
        }
    }

    pub(crate) fn try_admit(
        &self,
        domain: &QosDomain,
        tier: QosTier,
        cap: usize,
    ) -> Option<QosPermit> {
        let now = Instant::now();
        self.domain(domain, now).try_admit_at(tier, cap, now)
    }

    pub(crate) fn report_remote_status(&self, domain: &QosDomain, status: RemoteReadStatus) {
        if !is_hard_congestion(status) {
            return;
        }
        let now = Instant::now();
        let d = self.domain(domain, now);
        d.state
            .lock()
            .apply_hard_congestion(d.source_label, status, now);
    }

    pub(crate) fn record_gate_wait(&self, domain: &QosDomain, tier: QosTier, elapsed: Duration) {
        ::metrics::histogram!(
            "agentenv_overlaybd_download_qos_gate_wait_seconds",
            "source" => domain.metrics_label(),
            "tier" => tier.metrics_label(),
        )
        .record(elapsed.as_secs_f64());
    }

    #[cfg(test)]
    pub(crate) fn fg_inflight(&self, domain: &QosDomain) -> usize {
        self.domains
            .lock()
            .get(domain)
            .map(|d| d.state.lock().fg_inflight)
            .unwrap_or(0)
    }

    #[cfg(test)]
    pub(crate) fn begin_fg_for_test(&self, domain: QosDomain) -> FgRemoteGuard {
        FgRemoteGuard::begin_on(self, domain, Instant::now())
    }
}

pub(crate) fn global_qos() -> Arc<QosController> {
    static GLOBAL_QOS: OnceLock<Arc<QosController>> = OnceLock::new();
    Arc::clone(GLOBAL_QOS.get_or_init(|| Arc::new(QosController::new())))
}

pub(crate) struct QosPermit {
    domain: Arc<Domain>,
    tier: QosTier,
}

impl Drop for QosPermit {
    fn drop(&mut self) {
        let now = Instant::now();
        let (after, ws, wb) = {
            let mut state = self.domain.state.lock();
            let counter = state.tier_inflight_mut(self.tier);
            *counter = counter.saturating_sub(1);
            let after = *counter;
            let (ws, wb) = state.maybe_evaluate(self.domain.source_label, now);
            (
                after,
                ws || self.tier == QosTier::Startup,
                wb || self.tier == QosTier::Background,
            )
        };
        record_tier_inflight(self.domain.source_label, self.tier, after);
        self.domain.wake(ws, wb);
    }
}

pub(crate) struct FgRemoteGuard {
    domain: Arc<Domain>,
    started: Instant,
    finished: bool,
}

impl FgRemoteGuard {
    fn begin_on(controller: &QosController, domain: QosDomain, now: Instant) -> Self {
        let d = controller.domain(&domain, now);
        let fg = {
            let mut state = d.state.lock();
            state.fg_inflight += 1;
            state.fg_inflight
        };
        ::metrics::gauge!(
            "agentenv_overlaybd_download_qos_fg_inflight",
            "source" => d.source_label,
        )
        .set(fg as f64);
        Self {
            domain: d,
            started: now,
            finished: false,
        }
    }

    fn finish(mut self, bytes: u64, status: RemoteReadStatus) {
        self.finished = true;
        let now = Instant::now();
        let rtt = now.saturating_duration_since(self.started);
        self.domain.on_fg_end(Some((rtt, bytes, status)), now);
    }
}

impl Drop for FgRemoteGuard {
    fn drop(&mut self) {
        if !self.finished {
            self.domain.on_fg_end(None, Instant::now());
        }
    }
}

/// Observe one actual foreground remote read against `source`; local sources
/// (`remote_qos_domain() == None`) run `fut` directly with zero QoS overhead.
pub(crate) async fn observe_fg_read<T, Fut>(
    source: &dyn VirtualFile,
    bytes_of: impl FnOnce(&T) -> u64,
    fut: Fut,
) -> anyhow::Result<T>
where
    Fut: std::future::Future<Output = anyhow::Result<T>>,
{
    let guard = source
        .remote_qos_domain()
        .map(|d| FgRemoteGuard::begin_on(&global_qos(), d, Instant::now()));
    let result = fut.await;
    if let Some(guard) = guard {
        let bytes = result.as_ref().map(bytes_of).unwrap_or(0);
        guard.finish(bytes, RemoteReadStatus::from_result(&result));
    }
    result
}

/// [`VirtualFile`] wrapper for uncached foreground remote reads (e.g. P2P
/// direct mode or cache-less remote opens).
#[cfg(feature = "full")]
pub(crate) struct FgObservedFile {
    inner: Arc<dyn VirtualFile>,
}

#[cfg(feature = "full")]
impl FgObservedFile {
    pub(crate) fn new(inner: Arc<dyn VirtualFile>) -> Arc<Self> {
        Arc::new(Self { inner })
    }
}

#[cfg(feature = "full")]
#[async_trait]
impl VirtualFile for FgObservedFile {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        observe_fg_read(
            self.inner.as_ref(),
            |b| b.len() as u64,
            self.inner.read_at(offset, len),
        )
        .await
    }

    async fn read_at_into(&self, offset: u64, dst: &mut [u8]) -> Result<usize> {
        observe_fg_read(
            self.inner.as_ref(),
            |n| *n as u64,
            self.inner.read_at_into(offset, dst),
        )
        .await
    }

    async fn write_at(&self, offset: u64, data: &[u8]) -> Result<usize> {
        self.inner.write_at(offset, data).await
    }

    async fn size(&self) -> Result<u64> {
        self.inner.size().await
    }

    fn remote_qos_domain(&self) -> Option<QosDomain> {
        self.inner.remote_qos_domain()
    }
}

// ── Helpers & metrics ───────────────────────────────────────────────────────

fn percentile_p75(samples: &mut [Duration]) -> Duration {
    samples.sort_unstable();
    samples[((samples.len() - 1) * 3) / 4]
}

fn burst_soft_cap(fg_inflight: usize, cap: usize, floor: usize) -> usize {
    let cap = cap.max(1);
    let floor = floor.min(cap).max(1);
    if fg_inflight <= FG_BURST_SOFT_THRESHOLD {
        return cap;
    }
    let excess = (fg_inflight - FG_BURST_SOFT_THRESHOLD).min(FG_BURST_SPAN);
    let reduction = (cap.saturating_sub(floor) * excess).div_ceil(FG_BURST_SPAN);
    cap.saturating_sub(reduction).max(floor)
}

fn record_tier_inflight(source: &'static str, tier: QosTier, inflight: usize) {
    ::metrics::gauge!(
        "agentenv_overlaybd_download_qos_inflight",
        "source" => source,
        "tier" => tier.metrics_label(),
    )
    .set(inflight as f64);
}

fn record_limit_change(
    source: &'static str,
    direction: &'static str,
    reason: &'static str,
    limit: usize,
) {
    ::metrics::counter!(
        "agentenv_overlaybd_download_qos_adjustments_total",
        "source" => source,
        "direction" => direction,
        "reason" => reason,
    )
    .increment(1);
    ::metrics::gauge!(
        "agentenv_overlaybd_download_qos_limit",
        "source" => source,
        "tier" => QosTier::Background.metrics_label(),
    )
    .set(limit as f64);
}

#[cfg(test)]
mod tests {
    use super::*;

    const CAP: usize = 16;

    fn fg_ok(qos: &QosController, domain: &QosDomain, rtt_ms: u64, now: Instant) {
        let mut g = FgRemoteGuard::begin_on(qos, domain.clone(), now);
        g.finished = true;
        g.domain.on_fg_end(
            Some((
                Duration::from_millis(rtt_ms),
                256 * 1024,
                RemoteReadStatus::Ok,
            )),
            now,
        );
    }

    fn eval(qos: &QosController, domain: &QosDomain, now: Instant) -> usize {
        let d = qos.domain(domain, now);
        let (ws, wb, limit) = {
            let mut s = d.state.lock();
            s.ensure_cap(CAP, now);
            let (ws, wb) = s.maybe_evaluate(d.source_label, now);
            (ws, wb, s.bk_limit)
        };
        d.wake(ws, wb);
        limit
    }

    #[test]
    fn aimd_healthy_congestion_deadband_and_recovery() {
        let qos = QosController::new();
        let (t0, dom) = (Instant::now(), QosDomain::Oss);
        let d = qos.domain(&dom, t0);

        // High-concurrency healthy foreground (20 inflight, ~10ms RTT) keeps full CAP.
        let _fg: Vec<_> = (0..20)
            .map(|_| FgRemoteGuard::begin_on(&qos, dom.clone(), t0))
            .collect();
        for ms in [10, 10, 11, 500] {
            fg_ok(&qos, &dom, ms, t0); // single outlier absorbed by P75
        }
        let t1 = t0 + EVAL_INTERVAL;
        assert_eq!(eval(&qos, &dom, t1), CAP);
        let permits: Vec<_> = (0..CAP)
            .filter_map(|_| d.try_admit_at(QosTier::Background, CAP, t1))
            .collect();
        assert_eq!(permits.len(), CAP);
        assert!(d.try_admit_at(QosTier::Background, CAP, t1).is_none());
        drop((permits, _fg));

        // Too few samples (< MIN_CONGESTION_SAMPLES) do not false-trigger backoff.
        for _ in 0..2 {
            fg_ok(&qos, &dom, 200, t1);
        }
        let t2 = t1 + EVAL_INTERVAL;
        assert_eq!(eval(&qos, &dom, t2), CAP);

        // Moderate congestion (45ms): 16 -> 12; severe (100ms): 12 -> 6.
        for _ in 0..4 {
            fg_ok(&qos, &dom, 45, t2);
        }
        let t3 = t2 + EVAL_INTERVAL;
        assert_eq!(eval(&qos, &dom, t3), 12);
        for _ in 0..4 {
            fg_ok(&qos, &dom, 100, t3);
        }
        let t4 = t3 + EVAL_INTERVAL;
        assert_eq!(eval(&qos, &dom, t4), 6);

        // Deadband (28ms): hold 6; healthy (12ms): 6 -> 7; idle: 7 -> 9.
        for _ in 0..4 {
            fg_ok(&qos, &dom, 28, t4);
        }
        let t5 = t4 + EVAL_INTERVAL;
        assert_eq!(eval(&qos, &dom, t5), 6);
        for _ in 0..4 {
            fg_ok(&qos, &dom, 12, t5);
        }
        let t6 = t5 + EVAL_INTERVAL;
        assert_eq!(eval(&qos, &dom, t6), 7);
        assert_eq!(eval(&qos, &dom, t6 + EVAL_INTERVAL), 9);
    }

    #[test]
    fn hard_congestion_debounces_holds_cooldown_and_isolates_domains() {
        let qos = QosController::new();
        let t0 = Instant::now();
        let (oss, reg) = (
            QosDomain::Oss,
            QosDomain::RegistryDirect("reg.example".into()),
        );
        eval(&qos, &oss, t0);
        eval(&qos, &reg, t0);
        let reg_d = qos.domain(&reg, t0);

        // Burst of 429s debounces to one halving (16 -> 8) and does not affect OSS.
        for _ in 0..5 {
            reg_d.state.lock().apply_hard_congestion(
                reg_d.source_label,
                RemoteReadStatus::RateLimited,
                t0,
            );
        }
        assert_eq!(reg_d.state.lock().bk_limit, 8);
        assert_eq!(qos.domain(&oss, t0).state.lock().bk_limit, CAP);

        // Cooldown holds; later timeout halves again (8 -> 4).
        let t_mid = t0 + Duration::from_millis(600);
        assert_eq!(eval(&qos, &reg, t_mid), 8);
        let t_to = t_mid + EVAL_INTERVAL;
        reg_d.state.lock().apply_hard_congestion(
            reg_d.source_label,
            RemoteReadStatus::Timeout,
            t_to,
        );
        assert_eq!(reg_d.state.lock().bk_limit, 4);

        // After cooldown, pending FG with 0 completions holds; once idle, ramps 4 -> 6.
        let fg = FgRemoteGuard::begin_on(&qos, reg.clone(), t_to);
        let t_pend = t_to + HARD_COOLDOWN + EVAL_INTERVAL;
        assert_eq!(eval(&qos, &reg, t_pend), 4);
        drop(fg);
        assert_eq!(eval(&qos, &reg, t_pend + EVAL_INTERVAL), 6);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn permit_drop_wakes_waiter_immediately() {
        let qos = QosController::new();
        let dom = QosDomain::Oss;
        let first = qos.try_admit(&dom, QosTier::Background, 1).expect("first");
        let notify = qos.tier_notify(&dom, QosTier::Background);
        let notified = notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        drop(first);
        tokio::time::timeout(Duration::from_millis(50), notified)
            .await
            .expect("permit drop must wake waiter immediately");
        assert!(qos.try_admit(&dom, QosTier::Background, 1).is_some());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn ready_wait_releases_on_notification() {
        let running = AtomicBool::new(true);
        let key = format!("test-ready-notify-{}", std::process::id());
        let waiter = wait_sandbox_ready(&key, Duration::from_secs(30), &running);
        tokio::pin!(waiter);
        tokio::time::sleep(Duration::from_millis(50)).await;
        notify_sandbox_ready(&key);
        tokio::time::timeout(Duration::from_secs(2), waiter)
            .await
            .expect("notified");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn ready_wait_falls_back_after_timeout() {
        let running = AtomicBool::new(true);
        let key = format!("test-ready-fallback-{}", std::process::id());
        let started = Instant::now();
        wait_sandbox_ready(&key, Duration::from_millis(250), &running).await;
        assert!(started.elapsed() >= Duration::from_millis(250));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn ready_wait_returns_early_when_canceled() {
        let running = AtomicBool::new(true);
        let key = format!("test-ready-cancel-{}", std::process::id());
        running.store(false, Ordering::SeqCst);
        tokio::time::timeout(
            Duration::from_millis(500),
            wait_sandbox_ready(&key, Duration::from_secs(30), &running),
        )
        .await
        .expect("canceled");
    }
}
