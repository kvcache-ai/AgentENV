//! Node-side team limit caching, RPS rate-limit enforcement, and sandbox
//! concurrency quota coordination (local + Scheduler gRPC).

use std::collections::{HashMap, HashSet};
use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc, Mutex as StdMutex,
};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use agentenv_domain::{TeamId, TeamLimits};
use agentenv_http_server::models;
use agentenv_metadata::{MetaClient, MetaResult};
use axum::{
    body::Body,
    http::{HeaderMap, HeaderName, HeaderValue, Method, Response, StatusCode},
    response::IntoResponse,
    Json,
};
use hmac::{Hmac, Mac};
use sha2::Sha256;
use subtle::ConstantTimeEq;
use tokio::sync::Mutex;
use tonic::transport::{Channel, Endpoint};
use tonic::Request;
use tracing::{debug, warn};

use crate::api::impls::ApiError;
use crate::cfg::ConfigManager;
use crate::orchestrator::Orchestrator;
use crate::proto::scheduler::{
    scheduler_client::SchedulerClient, AcquireTeamSandboxQuotaRequest, CheckRateLimitRequest,
    GetTeamSandboxCountsRequest, ReleaseTeamSandboxQuotaRequest, TeamSandboxQuotaStatus,
};
use crate::types::SandboxId;

const LIMITS_CACHE_TTL: Duration = Duration::from_secs(5);
const LIMITS_CACHE_MAX_ENTRIES: usize = 10_000;
const MICROS_PER_SEC: u128 = 1_000_000;
const RATE_LIMIT_DEDUP_TTL_US: u128 = 60 * MICROS_PER_SEC;
const RATE_LIMIT_SWEEP_PERIOD_US: u128 = 30 * MICROS_PER_SEC;
const MAX_RATE_PER_SEC: u64 = 1_000_000_000;
const FANOUT_TOKEN_HEADER: &str = "x-agentenv-fanout-token";
const FANOUT_DOMAIN_TAG: &str = "aenv-fanout-v1";
const ADMISSION_DOMAIN_TAG: &str = "aenv-fanout-v2";
const FANOUT_MAX_SKEW_SECS: u64 = 60;
const SCHEDULER_QUOTA_LEASE_TTL_MS: u64 = 5 * 60 * 1000;
const SCHEDULER_RPC_TIMEOUT: Duration = Duration::from_secs(3);
const SCHEDULER_CONNECT_TIMEOUT: Duration = Duration::from_secs(3);

type HmacSha256 = Hmac<Sha256>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ApiRateGroup {
    List,
    Delete,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct RateLimitDecision {
    pub allowed: bool,
    pub limit: u64,
    pub remaining: u64,
    pub reset_after_secs: u64,
    pub retry_after_secs: u64,
}

impl RateLimitDecision {
    pub(crate) fn apply_headers(&self, headers: &mut HeaderMap) {
        if let Ok(val) = HeaderValue::from_str(&self.limit.to_string()) {
            headers.insert(HeaderName::from_static("ratelimit-limit"), val);
        }
        if let Ok(val) = HeaderValue::from_str(&self.remaining.to_string()) {
            headers.insert(HeaderName::from_static("ratelimit-remaining"), val);
        }
        if let Ok(val) = HeaderValue::from_str(&self.reset_after_secs.to_string()) {
            headers.insert(HeaderName::from_static("ratelimit-reset"), val);
        }
        if !self.allowed {
            let retry = self.retry_after_secs.max(1);
            if let Ok(val) = HeaderValue::from_str(&retry.to_string()) {
                headers.insert(HeaderName::from_static("retry-after"), val);
            }
        }
    }

    pub(crate) fn into_too_many_requests_response(self) -> Response<Body> {
        let retry = self.retry_after_secs.max(1);
        let err = models::Error::new(429, format!("Rate limit exceeded, retry after {retry}s"));
        let mut response = (StatusCode::TOO_MANY_REQUESTS, Json(err)).into_response();
        self.apply_headers(response.headers_mut());
        response
    }
}

/// Classifies control-plane endpoints subject to `apiTeamRpsList` or
/// `apiTeamRpsDelete` into their group and canonical OpenAPI route pattern.
pub(crate) fn classify_rate_limited_route(
    method: &Method,
    path: &str,
) -> Option<(ApiRateGroup, &'static str)> {
    match *method {
        Method::GET => match path {
            "/sandboxes" => Some((ApiRateGroup::List, "/sandboxes")),
            "/v2/sandboxes" => Some((ApiRateGroup::List, "/v2/sandboxes")),
            "/sandboxes/metrics" => Some((ApiRateGroup::List, "/sandboxes/metrics")),
            "/snapshots" => Some((ApiRateGroup::List, "/snapshots")),
            "/templates" => Some((ApiRateGroup::List, "/templates")),
            "/v2/templates" => Some((ApiRateGroup::List, "/v2/templates")),
            "/volumes" => Some((ApiRateGroup::List, "/volumes")),
            _ => match single_child_segment(path, "/templates/") {
                Some(_) => Some((ApiRateGroup::List, "/templates/{templateID}")),
                None => None,
            },
        },
        Method::DELETE => {
            if single_child_segment(path, "/sandboxes/").is_some() {
                Some((ApiRateGroup::Delete, "/sandboxes/{sandboxID}"))
            } else if single_child_segment(path, "/snapshots/").is_some() {
                Some((ApiRateGroup::Delete, "/snapshots/{snapshotID}"))
            } else if single_child_segment(path, "/templates/").is_some() {
                Some((ApiRateGroup::Delete, "/templates/{templateID}"))
            } else if single_child_segment(path, "/volumes/").is_some() {
                Some((ApiRateGroup::Delete, "/volumes/{volumeID}"))
            } else {
                None
            }
        }
        _ => None,
    }
}

fn single_child_segment<'a>(path: &'a str, prefix: &str) -> Option<&'a str> {
    let rest = path.strip_prefix(prefix)?;
    if rest.is_empty() || rest.contains('/') {
        return None;
    }
    Some(rest)
}

/// Only a v2 receipt attests to admission. Verify against the team resolved
/// by node authentication, even when the caller is acting for another team.
fn has_fanout_admission(
    headers: &HeaderMap,
    api_key: &str,
    team_id: TeamId,
    method: &Method,
    path: &str,
    now: u64,
) -> bool {
    if api_key.is_empty()
        || method != Method::GET
        || !matches!(path, "/sandboxes" | "/v2/sandboxes" | "/sandboxes/metrics")
    {
        return false;
    }
    let mut values = headers.get_all(FANOUT_TOKEN_HEADER).iter();
    let Some(raw) = values.next().and_then(|v| v.to_str().ok()) else {
        return false;
    };
    if values.next().is_some() || !raw.starts_with("v2.") || raw.len() > 160 {
        return false;
    }
    let parts: Vec<_> = raw.split('.').collect();
    let ["v2", team, nonce, issued, expires, sig] = parts.as_slice() else {
        return false;
    };
    let (Ok(start), Ok(end)) = (issued.parse::<u64>(), expires.parse::<u64>()) else {
        return false;
    };
    if *team != team_id.to_string()
        || nonce.len() != 32
        || !nonce.bytes().all(|b| b.is_ascii_hexdigit())
        || end <= start
        || end - start > FANOUT_MAX_SKEW_SECS
        || start > now.saturating_add(FANOUT_MAX_SKEW_SECS)
        || now >= end
    {
        return false;
    }
    let (Ok(mut mac), Ok(signature)) = (
        HmacSha256::new_from_slice(api_key.as_bytes()),
        hex::decode(sig),
    ) else {
        return false;
    };
    mac.update(
        format!("{ADMISSION_DOMAIN_TAG}\n{team}\n{method}\n{path}\n{nonce}\n{issued}\n{expires}")
            .as_bytes(),
    );
    mac.verify_slice(&signature).is_ok()
}

/// Verifies a legacy Gateway fan-out token (`<nonce_hex>.<ts>.<hmac_hex>`)
/// signed with the deployment's `AENV_API_KEY`. Returns the verified `nonce_hex`
/// deduplication key when valid, or `None` when absent/invalid/expired.
pub(crate) fn verify_fanout_token(
    headers: &HeaderMap,
    api_key: &str,
    method: &str,
    path: &str,
    now_unix_secs: i64,
) -> Option<String> {
    if api_key.is_empty() {
        return None;
    }
    let raw = headers.get(FANOUT_TOKEN_HEADER)?.to_str().ok()?.trim();
    let mut parts = raw.split('.');
    let nonce_hex = parts.next()?;
    let ts_str = parts.next()?;
    let sig_hex = parts.next()?;
    if parts.next().is_some() {
        return None;
    }
    if nonce_hex.len() != 32 || !nonce_hex.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    let ts: i64 = ts_str.parse().ok()?;
    if now_unix_secs.abs_diff(ts) > FANOUT_MAX_SKEW_SECS {
        return None;
    }
    let presented_sig = hex::decode(sig_hex).ok()?;
    let mut mac = HmacSha256::new_from_slice(api_key.as_bytes()).ok()?;
    mac.update(FANOUT_DOMAIN_TAG.as_bytes());
    mac.update(b"\n");
    mac.update(method.as_bytes());
    mac.update(b"\n");
    mac.update(path.as_bytes());
    mac.update(b"\n");
    mac.update(nonce_hex.as_bytes());
    mac.update(b"\n");
    mac.update(ts_str.as_bytes());
    let expected = mac.finalize().into_bytes();
    if presented_sig.len() != expected.len()
        || !bool::from(presented_sig.as_slice().ct_eq(expected.as_slice()))
    {
        return None;
    }
    Some(nonce_hex.to_ascii_lowercase())
}

// Keep the same time units as the scheduler and Redis. One microsecond
// contains `rate` ticks, so each admission costs exactly MICROS_PER_SEC
// ticks even when the interval is a fraction of a microsecond.
#[derive(Default)]
struct Deadline {
    us: u128,
    rate: u64,
    // Excess ticks from rounding the deadline up to a whole microsecond.
    credit: u128,
}

impl Deadline {
    fn try_advance(&mut self, now_us: u128, rate: u64) -> RateLimitDecision {
        let rate = rate.min(MAX_RATE_PER_SEC);
        if rate == 0 {
            return RateLimitDecision {
                allowed: false,
                limit: 0,
                remaining: 0,
                reset_after_secs: 1,
                retry_after_secs: 1,
            };
        }

        let scale = u128::from(rate);
        let ceiling = scale * MICROS_PER_SEC;
        let mut debt = self.us.saturating_sub(now_us) * scale;
        if debt > 0 && self.rate == rate {
            debt -= self.credit;
        }
        let next = debt + MICROS_PER_SEC;
        if next > ceiling {
            return RateLimitDecision {
                allowed: false,
                limit: rate,
                remaining: 0,
                reset_after_secs: debt.div_ceil(ceiling) as u64,
                retry_after_secs: (next - ceiling).div_ceil(ceiling) as u64,
            };
        }
        let delay = next.div_ceil(scale);
        self.us = now_us + delay;
        self.rate = rate;
        self.credit = delay * scale - next;
        RateLimitDecision {
            allowed: true,
            limit: rate,
            remaining: ((ceiling - next) / MICROS_PER_SEC) as u64,
            reset_after_secs: 1,
            retry_after_secs: 0,
        }
    }
}

struct DedupEntry {
    decision: RateLimitDecision,
    expires_at_us: u128,
}

#[derive(Default)]
struct LocalGcraState {
    tats: HashMap<String, Deadline>,
    dedup: HashMap<String, DedupEntry>,
    last_sweep_us: u128,
}

impl LocalGcraState {
    fn check_at(
        &mut self,
        bucket: String,
        rate: u64,
        dedup_key: Option<&str>,
        now_us: u128,
    ) -> RateLimitDecision {
        if now_us.saturating_sub(self.last_sweep_us) >= RATE_LIMIT_SWEEP_PERIOD_US {
            self.tats.retain(|_, tat| tat.us > now_us);
            self.dedup.retain(|_, entry| entry.expires_at_us > now_us);
            self.last_sweep_us = now_us;
        }
        let dedup = dedup_key
            .filter(|key| !key.is_empty())
            .map(|key| format!("{bucket}:{key}"));
        if let Some(cached) = dedup.as_ref().and_then(|key| self.dedup.get(key)) {
            if cached.expires_at_us > now_us {
                return cached.decision;
            }
        }
        let decision = self
            .tats
            .entry(bucket)
            .or_default()
            .try_advance(now_us, rate);
        if let Some(key) = dedup {
            self.dedup.insert(
                key,
                DedupEntry {
                    decision,
                    expires_at_us: now_us + RATE_LIMIT_DEDUP_TTL_US,
                },
            );
        }
        decision
    }
}

struct LocalGcraLimiter {
    epoch: Instant,
    state: StdMutex<LocalGcraState>,
}

impl Default for LocalGcraLimiter {
    fn default() -> Self {
        Self {
            epoch: Instant::now(),
            state: StdMutex::default(),
        }
    }
}

impl LocalGcraLimiter {
    fn check(
        &self,
        team_id: TeamId,
        method: &str,
        route: &str,
        rate: u64,
        dedup_key: Option<&str>,
    ) -> RateLimitDecision {
        let bucket = format!("{}:{method}:{route}", team_id.get());
        let mut state = self.state.lock().unwrap();
        state.check_at(bucket, rate, dedup_key, self.epoch.elapsed().as_micros())
    }
}

#[derive(Clone)]
struct CachedLimits {
    limits: TeamLimits,
    fetched: Instant,
}

#[derive(Clone)]
struct LocalReservation {
    team_id: TeamId,
    sandbox_ids: Vec<SandboxId>,
}

#[derive(Clone)]
struct SchedulerQuotaClient {
    channel: Channel,
    node_id: String,
}

impl SchedulerQuotaClient {
    fn from_global_config(node_id: String) -> Option<Self> {
        let endpoint = ConfigManager::global_config()
            .cluster
            .scheduler_endpoint
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())?;
        let channel = Endpoint::from_shared(endpoint.to_owned())
            .ok()?
            .connect_timeout(SCHEDULER_CONNECT_TIMEOUT)
            .connect_lazy();
        let node_id = if node_id.trim().is_empty() {
            ConfigManager::global_config()
                .node_identity
                .node_id
                .clone()
                .unwrap_or_default()
        } else {
            node_id
        };
        Some(Self { channel, node_id })
    }
}

pub(crate) struct TeamQuotaCoordinator {
    meta: MetaClient,
    cache: StdMutex<HashMap<TeamId, CachedLimits>>,
    local_rate_limiter: LocalGcraLimiter,
    quota_gate: Mutex<()>,
    local_reservations: Arc<StdMutex<HashMap<u64, LocalReservation>>>,
    next_reservation_id: AtomicU64,
    scheduler: Option<SchedulerQuotaClient>,
}

impl TeamQuotaCoordinator {
    pub(crate) fn new(meta: MetaClient, node_id: String) -> Self {
        let scheduler = SchedulerQuotaClient::from_global_config(node_id);
        Self {
            meta,
            cache: StdMutex::new(HashMap::new()),
            local_rate_limiter: LocalGcraLimiter::default(),
            quota_gate: Mutex::new(()),
            local_reservations: Arc::new(StdMutex::new(HashMap::new())),
            next_reservation_id: AtomicU64::new(1),
            scheduler,
        }
    }

    #[cfg(test)]
    pub(crate) fn with_scheduler_endpoint_for_test(
        meta: MetaClient,
        node_id: String,
        endpoint: &str,
    ) -> Self {
        let channel = Endpoint::from_shared(endpoint.to_owned())
            .expect("valid test scheduler endpoint")
            .connect_timeout(SCHEDULER_CONNECT_TIMEOUT)
            .connect_lazy();
        Self {
            meta,
            cache: StdMutex::new(HashMap::new()),
            local_rate_limiter: LocalGcraLimiter::default(),
            quota_gate: Mutex::new(()),
            local_reservations: Arc::new(StdMutex::new(HashMap::new())),
            next_reservation_id: AtomicU64::new(1),
            scheduler: Some(SchedulerQuotaClient { channel, node_id }),
        }
    }

    pub(crate) fn invalidate(&self, team_id: TeamId) {
        self.cache.lock().unwrap().remove(&team_id);
    }

    pub(crate) async fn get_limits(&self, team_id: TeamId) -> MetaResult<TeamLimits> {
        Ok(self.cached_limits(team_id, Duration::ZERO).await?.limits)
    }

    pub(super) async fn fanout_policy(
        &self,
        team_id: TeamId,
    ) -> MetaResult<(Option<u64>, Duration)> {
        // Refresh nearly stale entries before sending a policy across two RPCs.
        let entry = self.cached_limits(team_id, Duration::from_secs(1)).await?;
        Ok((
            entry.limits.api_team_rps_list,
            LIMITS_CACHE_TTL.saturating_sub(entry.fetched.elapsed()),
        ))
    }

    async fn cached_limits(
        &self,
        team_id: TeamId,
        min_remaining: Duration,
    ) -> MetaResult<CachedLimits> {
        let now = Instant::now();
        if let Some(entry) = self.cache.lock().unwrap().get(&team_id) {
            if now.saturating_duration_since(entry.fetched) < LIMITS_CACHE_TTL - min_remaining {
                return Ok(entry.clone());
            }
        }
        let limits = self.meta.get_team_limits(team_id).await?;
        let mut cache = self.cache.lock().unwrap();
        if cache.len() >= LIMITS_CACHE_MAX_ENTRIES {
            cache
                .retain(|_, entry| now.saturating_duration_since(entry.fetched) < LIMITS_CACHE_TTL);
            if cache.len() >= LIMITS_CACHE_MAX_ENTRIES {
                cache.clear();
            }
        }
        let entry = CachedLimits {
            limits,
            fetched: now,
        };
        cache.insert(team_id, entry.clone());
        Ok(entry)
    }

    pub(crate) async fn check_rate_limit(
        &self,
        team_id: TeamId,
        method: &Method,
        path: &str,
        headers: &HeaderMap,
        api_key: &str,
    ) -> MetaResult<Option<RateLimitDecision>> {
        let Some((group, route_pattern)) = classify_rate_limited_route(method, path) else {
            return Ok(None);
        };
        let now_secs = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_secs());
        if has_fanout_admission(headers, api_key, team_id, method, path, now_secs) {
            // The gateway owns the response headers and has already charged
            // this request. Do not query metadata or the scheduler again.
            return Ok(None);
        }
        let limits = self.get_limits(team_id).await?;
        let rate = match group {
            ApiRateGroup::List => limits.api_team_rps_list,
            ApiRateGroup::Delete => limits.api_team_rps_delete,
        };
        let Some(rate) = rate else {
            return Ok(None);
        };

        let dedup_key =
            verify_fanout_token(headers, api_key, method.as_str(), path, now_secs as i64);

        if let Some(scheduler) = &self.scheduler {
            let mut req = Request::new(CheckRateLimitRequest {
                team_id: team_id.get(),
                method: method.as_str().to_owned(),
                route: route_pattern.to_owned(),
                rate_per_sec: rate,
                dedup_key: dedup_key.clone().unwrap_or_default(),
            });
            req.set_timeout(SCHEDULER_RPC_TIMEOUT);
            match SchedulerClient::new(scheduler.channel.clone())
                .check_rate_limit(req)
                .await
            {
                Ok(resp) => {
                    let inner = resp.into_inner();
                    return Ok(Some(RateLimitDecision {
                        allowed: inner.allowed,
                        limit: inner.limit,
                        remaining: inner.remaining,
                        reset_after_secs: inner.reset_after_secs,
                        retry_after_secs: inner.retry_after_secs,
                    }));
                }
                Err(error) => {
                    warn!(
                        %team_id,
                        method = %method,
                        route = route_pattern,
                        %error,
                        "scheduler CheckRateLimit RPC failed; falling back to node-local rate limiter"
                    );
                }
            }
        }

        Ok(Some(self.local_rate_limiter.check(
            team_id,
            method.as_str(),
            route_pattern,
            rate,
            dedup_key.as_deref(),
        )))
    }

    pub(in crate::api) async fn acquire_sandbox_quota(
        self: &Arc<Self>,
        orchestrator: &Orchestrator,
        team_id: TeamId,
        limits: &TeamLimits,
        sandbox_ids: &[SandboxId],
        is_fork: bool,
    ) -> Result<SandboxQuotaGuard, ApiError> {
        let requested_unique: Vec<SandboxId> = {
            let mut seen = HashSet::with_capacity(sandbox_ids.len());
            sandbox_ids
                .iter()
                .copied()
                .filter(|id| seen.insert(*id))
                .collect()
        };
        let requested_count = requested_unique.len() as u64;

        let local_id = {
            let _gate = self.quota_gate.lock().await;
            if let Some(limit) = limits.concurrent_sandboxes {
                if limit == 0 {
                    return Err(ApiError::TooManyRequests(
                        "team concurrent sandbox limit is 0 (all sandbox launches are paused)"
                            .to_owned(),
                    ));
                }
                if is_fork && requested_count >= limit {
                    return Err(ApiError::bad_request(format!(
                        "fork count {requested_count} cannot satisfy team concurrentSandboxes limit of {limit} while the source sandbox is running"
                    )));
                }
            }

            let active_list = orchestrator
                .active_team_sandboxes()
                .await
                .map_err(ApiError::from)?;
            let mut active_set: HashSet<SandboxId> = active_list
                .into_iter()
                .filter_map(|(id, owner)| (owner == team_id).then_some(id))
                .collect();

            let mut reservations = self.local_reservations.lock().unwrap();
            for res in reservations.values() {
                if res.team_id == team_id {
                    active_set.extend(res.sandbox_ids.iter().copied());
                }
            }

            if let Some(limit) = limits.concurrent_sandboxes {
                let additional = requested_unique
                    .iter()
                    .filter(|id| !active_set.contains(id))
                    .count() as u64;
                if active_set.len() as u64 + additional > limit {
                    return Err(ApiError::TooManyRequests(format!(
                        "team has reached the maximum number of concurrent sandboxes ({limit})"
                    )));
                }
            }

            let id = self.next_reservation_id.fetch_add(1, Ordering::Relaxed);
            reservations.insert(
                id,
                LocalReservation {
                    team_id,
                    sandbox_ids: requested_unique.clone(),
                },
            );
            id
        };

        let mut guard = SandboxQuotaGuard {
            coordinator: Arc::clone(self),
            team_id,
            local_id: Some(local_id),
            scheduler_reservation_id: None,
            reserved_ids: requested_unique.clone(),
        };

        if let Some(scheduler) = &self.scheduler {
            let mut req = Request::new(AcquireTeamSandboxQuotaRequest {
                node_id: scheduler.node_id.clone(),
                team_id: team_id.get(),
                has_limit: limits.concurrent_sandboxes.is_some(),
                limit: limits.concurrent_sandboxes.unwrap_or(0),
                sandbox_ids: requested_unique.iter().map(ToString::to_string).collect(),
                is_fork,
                lease_ttl_ms: SCHEDULER_QUOTA_LEASE_TTL_MS,
            });
            req.set_timeout(SCHEDULER_RPC_TIMEOUT);
            match SchedulerClient::new(scheduler.channel.clone())
                .acquire_team_sandbox_quota(req)
                .await
            {
                Ok(resp) => {
                    let inner = resp.into_inner();
                    match TeamSandboxQuotaStatus::try_from(inner.status)
                        .unwrap_or(TeamSandboxQuotaStatus::Unspecified)
                    {
                        TeamSandboxQuotaStatus::Allowed => {
                            if !inner.reservation_id.is_empty() {
                                guard.scheduler_reservation_id = Some(inner.reservation_id);
                            }
                        }
                        TeamSandboxQuotaStatus::LimitExceeded => {
                            return Err(ApiError::TooManyRequests(inner.message));
                        }
                        TeamSandboxQuotaStatus::InvalidRequest => {
                            return Err(ApiError::bad_request(inner.message));
                        }
                        TeamSandboxQuotaStatus::Unspecified => {
                            warn!(%team_id, "scheduler returned unspecified quota status; proceeding with local reservation");
                        }
                    }
                }
                Err(error) => {
                    warn!(
                        %team_id,
                        %error,
                        "scheduler AcquireTeamSandboxQuota RPC failed; proceeding with node-local quota reservation"
                    );
                }
            }
        }

        Ok(guard)
    }

    pub(crate) async fn notify_sandboxes_inactive(
        &self,
        team_id: TeamId,
        sandbox_ids: &[SandboxId],
    ) {
        let Some(scheduler) = &self.scheduler else {
            return;
        };
        if sandbox_ids.is_empty() {
            return;
        }
        let mut req = Request::new(ReleaseTeamSandboxQuotaRequest {
            node_id: scheduler.node_id.clone(),
            reservation_id: String::new(),
            committed: false,
            team_id: team_id.get(),
            sandbox_ids: sandbox_ids.iter().map(ToString::to_string).collect(),
        });
        req.set_timeout(SCHEDULER_RPC_TIMEOUT);
        if let Err(error) = SchedulerClient::new(scheduler.channel.clone())
            .release_team_sandbox_quota(req)
            .await
        {
            debug!(%team_id, %error, "best-effort scheduler sandbox slot release failed");
        }
    }

    pub(crate) async fn running_sandbox_counts(
        &self,
        orchestrator: &Orchestrator,
    ) -> HashMap<TeamId, u64> {
        if let Some(scheduler) = &self.scheduler {
            let mut req = Request::new(GetTeamSandboxCountsRequest {});
            req.set_timeout(SCHEDULER_RPC_TIMEOUT);
            match SchedulerClient::new(scheduler.channel.clone())
                .get_team_sandbox_counts(req)
                .await
            {
                Ok(resp) => {
                    let mut out = HashMap::new();
                    for (raw_team, count) in resp.into_inner().counts {
                        if let Ok(team_id) = TeamId::new(raw_team) {
                            out.insert(team_id, count);
                        }
                    }
                    return out;
                }
                Err(error) => {
                    warn!(%error, "scheduler GetTeamSandboxCounts RPC failed; falling back to local node counts");
                }
            }
        }

        let mut per_team: HashMap<TeamId, HashSet<SandboxId>> = HashMap::new();
        if let Ok(active) = orchestrator.active_team_sandboxes().await {
            for (id, team_id) in active {
                per_team.entry(team_id).or_default().insert(id);
            }
        }
        for res in self.local_reservations.lock().unwrap().values() {
            per_team
                .entry(res.team_id)
                .or_default()
                .extend(res.sandbox_ids.iter().copied());
        }
        per_team
            .into_iter()
            .map(|(team_id, set)| (team_id, set.len() as u64))
            .collect()
    }
}

pub(crate) struct SandboxQuotaGuard {
    coordinator: Arc<TeamQuotaCoordinator>,
    team_id: TeamId,
    local_id: Option<u64>,
    scheduler_reservation_id: Option<String>,
    reserved_ids: Vec<SandboxId>,
}

impl SandboxQuotaGuard {
    /// Commits `committed_ids` into active tracking and releases the reservation
    /// (plus any reserved IDs that failed to start, such as failed fork children).
    pub(crate) async fn commit(mut self, committed_ids: &[SandboxId]) {
        if let Some(local_id) = self.local_id.take() {
            self.coordinator
                .local_reservations
                .lock()
                .unwrap()
                .remove(&local_id);
        }
        let scheduler_res_id = self.scheduler_reservation_id.take();
        let Some(scheduler) = &self.coordinator.scheduler else {
            return;
        };

        let committed_set: HashSet<SandboxId> = committed_ids.iter().copied().collect();
        let failed_ids: Vec<String> = self
            .reserved_ids
            .iter()
            .filter(|id| !committed_set.contains(id))
            .map(ToString::to_string)
            .collect();

        if !committed_set.is_empty() {
            let mut req = Request::new(ReleaseTeamSandboxQuotaRequest {
                node_id: scheduler.node_id.clone(),
                reservation_id: scheduler_res_id.clone().unwrap_or_default(),
                committed: true,
                team_id: self.team_id.get(),
                sandbox_ids: committed_set.iter().map(ToString::to_string).collect(),
            });
            req.set_timeout(SCHEDULER_RPC_TIMEOUT);
            if let Err(error) = SchedulerClient::new(scheduler.channel.clone())
                .release_team_sandbox_quota(req)
                .await
            {
                debug!(team_id = %self.team_id, %error, "scheduler quota commit RPC failed");
            }
        } else if let Some(res_id) = scheduler_res_id.clone() {
            let mut req = Request::new(ReleaseTeamSandboxQuotaRequest {
                node_id: scheduler.node_id.clone(),
                reservation_id: res_id,
                committed: false,
                team_id: self.team_id.get(),
                sandbox_ids: self.reserved_ids.iter().map(ToString::to_string).collect(),
            });
            req.set_timeout(SCHEDULER_RPC_TIMEOUT);
            let _ = SchedulerClient::new(scheduler.channel.clone())
                .release_team_sandbox_quota(req)
                .await;
            return;
        }

        if !failed_ids.is_empty() {
            let mut req = Request::new(ReleaseTeamSandboxQuotaRequest {
                node_id: scheduler.node_id.clone(),
                reservation_id: String::new(),
                committed: false,
                team_id: self.team_id.get(),
                sandbox_ids: failed_ids,
            });
            req.set_timeout(SCHEDULER_RPC_TIMEOUT);
            let _ = SchedulerClient::new(scheduler.channel.clone())
                .release_team_sandbox_quota(req)
                .await;
        }
    }
}

impl Drop for SandboxQuotaGuard {
    fn drop(&mut self) {
        if let Some(local_id) = self.local_id.take() {
            self.coordinator
                .local_reservations
                .lock()
                .unwrap()
                .remove(&local_id);
        }
        let Some(res_id) = self.scheduler_reservation_id.take() else {
            return;
        };
        let Some(scheduler) = self.coordinator.scheduler.clone() else {
            return;
        };
        let team_id = self.team_id.get();
        let sandbox_ids: Vec<String> = self.reserved_ids.iter().map(ToString::to_string).collect();
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                let mut req = Request::new(ReleaseTeamSandboxQuotaRequest {
                    node_id: scheduler.node_id,
                    reservation_id: res_id,
                    committed: false,
                    team_id,
                    sandbox_ids,
                });
                req.set_timeout(SCHEDULER_RPC_TIMEOUT);
                let _ = SchedulerClient::new(scheduler.channel)
                    .release_team_sandbox_quota(req)
                    .await;
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sign_test_fanout(key: &str, method: &str, path: &str, nonce: &str, ts: i64) -> String {
        let ts_str = ts.to_string();
        let mut mac = HmacSha256::new_from_slice(key.as_bytes()).unwrap();
        mac.update(format!("{FANOUT_DOMAIN_TAG}\n{method}\n{path}\n{nonce}\n{ts_str}").as_bytes());
        let sig = hex::encode(mac.finalize().into_bytes());
        format!("{nonce}.{ts_str}.{sig}")
    }

    #[test]
    fn route_classification_matches_all_list_and_delete_endpoints() {
        for (method, path, want) in [
            (
                Method::GET,
                "/sandboxes",
                Some((ApiRateGroup::List, "/sandboxes")),
            ),
            (
                Method::GET,
                "/v2/sandboxes",
                Some((ApiRateGroup::List, "/v2/sandboxes")),
            ),
            (
                Method::GET,
                "/sandboxes/metrics",
                Some((ApiRateGroup::List, "/sandboxes/metrics")),
            ),
            (
                Method::GET,
                "/snapshots",
                Some((ApiRateGroup::List, "/snapshots")),
            ),
            (
                Method::GET,
                "/templates",
                Some((ApiRateGroup::List, "/templates")),
            ),
            (
                Method::GET,
                "/v2/templates",
                Some((ApiRateGroup::List, "/v2/templates")),
            ),
            (
                Method::GET,
                "/templates/tmpl-1",
                Some((ApiRateGroup::List, "/templates/{templateID}")),
            ),
            (
                Method::GET,
                "/volumes",
                Some((ApiRateGroup::List, "/volumes")),
            ),
            (Method::GET, "/templates/aliases/base", None),
            (Method::GET, "/sandboxes/sbx-1", None),
            (
                Method::DELETE,
                "/sandboxes/sbx-1",
                Some((ApiRateGroup::Delete, "/sandboxes/{sandboxID}")),
            ),
            (
                Method::DELETE,
                "/snapshots/snap-1",
                Some((ApiRateGroup::Delete, "/snapshots/{snapshotID}")),
            ),
            (
                Method::DELETE,
                "/templates/tmpl-1",
                Some((ApiRateGroup::Delete, "/templates/{templateID}")),
            ),
            (
                Method::DELETE,
                "/volumes/vol-1",
                Some((ApiRateGroup::Delete, "/volumes/{volumeID}")),
            ),
            (Method::DELETE, "/templates/t1/builds/b1/builder", None),
        ] {
            assert_eq!(
                classify_rate_limited_route(&method, path),
                want,
                "{method} {path}"
            );
        }
    }

    #[test]
    fn fanout_token_hmac_accepts_valid_and_rejects_tampered_or_expired() {
        let key = "e2b_0123456789abcdef0123456789abcdef";
        let nonce = "0123456789abcdef0123456789abcdef";
        let token = sign_test_fanout(key, "GET", "/sandboxes", nonce, 1000);
        let mut headers = HeaderMap::new();
        headers.insert(FANOUT_TOKEN_HEADER, HeaderValue::from_str(&token).unwrap());

        assert_eq!(
            verify_fanout_token(&headers, key, "GET", "/sandboxes", 1010).as_deref(),
            Some(nonce)
        );
        // Wrong path, wrong key, or expired timestamp are rejected.
        assert!(verify_fanout_token(&headers, key, "GET", "/v2/sandboxes", 1010).is_none());
        assert!(verify_fanout_token(&headers, "wrong-key", "GET", "/sandboxes", 1010).is_none());
        assert!(verify_fanout_token(&headers, key, "GET", "/sandboxes", 1200).is_none());
    }

    #[test]
    fn fanout_receipt_matches_gateway_fixture_and_effective_team() {
        // The same wire fixture is asserted by TestFanoutReceiptMatchesRustFixture.
        let mut headers = HeaderMap::new();
        let token = HeaderValue::from_static("v2.2.0123456789abcdef0123456789abcdef.1800000000.1800000060.6eecfe1fac526ba0a593a3acef50463af123ababf11ad39774aaf484cce6b5ff");
        headers.insert(FANOUT_TOKEN_HEADER, token.clone());
        let valid = |h: &HeaderMap, team, method, path: &str, now| {
            has_fanout_admission(
                h,
                "test-api-key",
                TeamId::new(team).unwrap(),
                &method,
                path,
                now,
            )
        };
        let now = 1_800_000_000;
        assert!(valid(&headers, 2, Method::GET, "/sandboxes", now));
        assert!(!valid(&headers, 3, Method::GET, "/sandboxes", now));
        assert!(!valid(&headers, 2, Method::GET, "/v2/sandboxes", now));
        assert!(!valid(&headers, 2, Method::DELETE, "/sandboxes", now));
        assert!(!valid(&headers, 2, Method::GET, "/sandboxes", now + 60));
        assert!(!valid(&headers, 2, Method::GET, "/sandboxes", now - 61));
        headers.append(FANOUT_TOKEN_HEADER, token);
        assert!(!valid(&headers, 2, Method::GET, "/sandboxes", now));
    }

    #[test]
    fn local_gcra_matches_shared_vectors() {
        #[derive(serde::Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Vectors {
            epoch_us: u64,
            cases: Vec<Case>,
        }
        #[derive(serde::Deserialize)]
        struct Case {
            name: String,
            steps: Vec<Step>,
        }
        #[derive(serde::Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Step {
            at_us: u64,
            rate: u64,
            dedup: Option<String>,
            allowed: bool,
            limit: u64,
            remaining: u64,
            reset: u64,
            retry: u64,
        }

        let vectors: Vectors = serde_json::from_str(include_str!("testdata/gcra.json")).unwrap();
        for case in vectors.cases {
            let mut state = LocalGcraState::default();
            for (index, step) in case.steps.iter().enumerate() {
                let actual = state.check_at(
                    "bucket".to_owned(),
                    step.rate,
                    step.dedup.as_deref(),
                    u128::from(vectors.epoch_us + step.at_us),
                );
                let expected = RateLimitDecision {
                    allowed: step.allowed,
                    limit: step.limit,
                    remaining: step.remaining,
                    reset_after_secs: step.reset,
                    retry_after_secs: step.retry,
                };
                assert_eq!(actual, expected, "{} step {index}", case.name);
            }
        }
    }

    #[test]
    fn local_gcra_enforces_burst_and_deduplicates_fanout() {
        let limiter = LocalGcraLimiter::default();
        let team = TeamId::new(2).unwrap();
        // Rate = 2 req/s: first 2 succeed, 3rd rejects, fan-out with same dedup key reuses 1st decision.
        let d1 = limiter.check(team, "GET", "/sandboxes", 2, Some("fanout-1"));
        assert!(d1.allowed);
        assert_eq!(d1.remaining, 1);
        let d1_dup = limiter.check(team, "GET", "/sandboxes", 2, Some("fanout-1"));
        assert_eq!(d1_dup, d1);

        let d2 = limiter.check(team, "GET", "/sandboxes", 2, None);
        assert!(d2.allowed);
        assert_eq!(d2.remaining, 0);

        let d3 = limiter.check(team, "GET", "/sandboxes", 2, None);
        assert!(!d3.allowed);
        assert_eq!(d3.retry_after_secs, 1);
    }
}
